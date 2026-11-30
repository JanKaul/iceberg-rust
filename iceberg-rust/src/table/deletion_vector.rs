//! Eager loading of Iceberg v3 deletion vectors from Puffin files.
//!
//! Given a set of manifest entries that point at deletion-vector blobs, this
//! module fetches each blob's byte range from object storage in parallel and
//! returns an index keyed by the data file the bitmap applies to.
//!
//! The byte range is taken from the manifest entry's `content_offset` and
//! `content_size_in_bytes` so the Puffin footer never has to be parsed —
//! this matches Apache Iceberg Java's `BaseDeleteLoader`.

use std::{collections::HashMap, ops::Range, sync::Arc};

use futures::{stream::FuturesUnordered, StreamExt};
use iceberg_rust_spec::{
    spec::{
        deletion_vector::{
            DeletionVector, DELETION_VECTOR_PROPERTY_CARDINALITY,
            DELETION_VECTOR_PROPERTY_REFERENCED_DATA_FILE,
        },
        manifest::{Content, DataFile, FileFormat, ManifestEntry},
        puffin::{FileMetadata, STANDARD_BLOB_TYPE_DELETION_VECTOR_V1},
        values::Struct,
    },
    util,
};
use object_store::{ObjectStore, ObjectStoreExt};

use crate::{
    error::Error,
    object_store::{legacy_object_store_path_from_metadata, object_store_path_from_metadata},
};

use super::MAX_CONCURRENT_DELETE_FILE_READS;

/// The manifest entries (data files with content `PositionDeletes`) that add the deletion vectors of the Puffin
/// file at `puffin_location`: one per blob, which must be an uncompressed `deletion-vector-v1` blob with the
/// properties `referenced-data-file` and `cardinality`.
///
/// Only the metadata of the Puffin file is needed, not its blobs: `metadata` is its parsed metadata and `puffin_size`
/// the size of the whole file. `partition` is the partition of the entries: the deletion vector of a data file
/// applies to the partition of the data file.
///
/// # Errors
/// * The Puffin file has no blobs, or a blob is not a valid deletion vector (see above).
pub fn deletion_vector_data_files(
    puffin_location: &str,
    puffin_size: u64,
    metadata: &FileMetadata,
    partition: &Struct,
) -> Result<Vec<DataFile>, Error> {
    if metadata.blobs.is_empty() {
        return Err(Error::InvalidFormat(format!(
            "the Puffin file {puffin_location} has no deletion vectors"
        )));
    }
    metadata
        .blobs
        .iter()
        .enumerate()
        .map(|(index, blob)| {
            let invalid = |reason: String| {
                Error::InvalidFormat(format!("blob {index} of {puffin_location} {reason}"))
            };
            if blob.blob_type != STANDARD_BLOB_TYPE_DELETION_VECTOR_V1 {
                return Err(invalid(format!(
                    "has type {}, not {STANDARD_BLOB_TYPE_DELETION_VECTOR_V1}",
                    blob.blob_type
                )));
            }
            if blob.compression_codec.is_some() {
                return Err(invalid(
                    "is compressed, but deletion vectors are not".into(),
                ));
            }
            let property = |name: &str| {
                blob.properties
                    .get(name)
                    .ok_or_else(|| invalid(format!("has no {name} property")))
            };
            let referenced_data_file = property(DELETION_VECTOR_PROPERTY_REFERENCED_DATA_FILE)?;
            let cardinality = property(DELETION_VECTOR_PROPERTY_CARDINALITY)?
                .parse::<i64>()
                .map_err(|e| {
                    invalid(format!(
                        "has an invalid {DELETION_VECTOR_PROPERTY_CARDINALITY} property: {e}"
                    ))
                })?;
            Ok(DataFile::builder()
                .with_content(Content::PositionDeletes)
                .with_file_path(puffin_location.to_owned())
                .with_file_format(FileFormat::Puffin)
                .with_partition(partition.clone())
                .with_record_count(cardinality)
                .with_file_size_in_bytes(puffin_size as i64)
                .with_column_sizes(None)
                .with_value_counts(None)
                .with_null_value_counts(None)
                .with_nan_value_counts(None)
                .with_distinct_counts(None)
                .with_lower_bounds(None)
                .with_upper_bounds(None)
                .with_referenced_data_file(Some(referenced_data_file.clone()))
                .with_content_offset(Some(blob.offset))
                .with_content_size_in_bytes(Some(blob.length))
                .build()?)
        })
        .collect()
}

/// Fetch every deletion vector referenced by `entries` and return them keyed
/// by the absolute path of the data file each vector applies to.
///
/// Entries that are missing any of `referenced_data_file`, `content_offset`,
/// or `content_size_in_bytes` are rejected with [`Error::InvalidFormat`].
/// Two entries pointing at the same data file are also rejected: the Iceberg
/// spec allows at most one DV per data file per snapshot.
///
/// # Arguments
/// * `entries` — manifest entries whose `data_file().content()` is
///   `PositionDeletes` and whose `file_format()` is `Puffin`.
/// * `object_store` — store used to fetch the Puffin byte ranges.
///
/// # Errors
/// * Object-store fetch fails.
/// * Range bytes returned are not a valid `deletion-vector-v1` blob.
/// * Two entries claim the same `referenced_data_file`.
pub async fn load_deletion_vectors(
    entries: &[ManifestEntry],
    object_store: Arc<dyn ObjectStore>,
) -> Result<HashMap<String, DeletionVector>, Error> {
    let mut remaining = entries.iter();
    let mut fetches = FuturesUnordered::new();
    for entry in remaining.by_ref().take(MAX_CONCURRENT_DELETE_FILE_READS) {
        fetches.push(fetch_one(entry, object_store.clone()));
    }

    let mut index = HashMap::with_capacity(entries.len());
    while let Some(result) = fetches.next().await {
        let (path, vector) = result?;
        if index.insert(path.clone(), vector).is_some() {
            return Err(Error::InvalidFormat(format!(
                "more than one deletion vector references data file {path}"
            )));
        }
        if let Some(entry) = remaining.next() {
            fetches.push(fetch_one(entry, object_store.clone()));
        }
    }
    Ok(index)
}

async fn fetch_one(
    entry: &ManifestEntry,
    object_store: Arc<dyn ObjectStore>,
) -> Result<(String, DeletionVector), Error> {
    let data_file = entry.data_file();
    let referenced = data_file.referenced_data_file().clone().ok_or_else(|| {
        Error::InvalidFormat(
            "deletion vector manifest entry is missing referenced_data_file".into(),
        )
    })?;
    let offset = data_file.content_offset().ok_or_else(|| {
        Error::InvalidFormat(format!(
            "deletion vector for {referenced} is missing content_offset"
        ))
    })?;
    let size = data_file.content_size_in_bytes().ok_or_else(|| {
        Error::InvalidFormat(format!(
            "deletion vector for {referenced} is missing content_size_in_bytes"
        ))
    })?;
    if offset < 0 || size <= 0 {
        return Err(Error::InvalidFormat(format!(
            "deletion vector for {referenced} has invalid range offset={offset} size={size}"
        )));
    }

    let range = Range {
        start: offset as u64,
        end: (offset as u64) + (size as u64),
    };
    // Fetch bytes from the Puffin file (`data_file.file_path()`). The returned
    // tuple keys the bitmap by the normalized parquet path
    // (`referenced_data_file`), so the lookup in `table_scan` —
    // `dv_index.get(strip_prefix(data_file.file_path()))` — finds this entry
    // even when writer normalization differs from reader normalization
    // (e.g. scheme variations or trailing slashes).
    let location = data_file.file_path();
    let puffin_path = object_store_path_from_metadata(location)
        .map_err(|error| Error::InvalidFormat(error.to_string()))?;
    let bytes = match object_store.get_range(&puffin_path, range.clone()).await {
        Ok(bytes) => bytes,
        Err(error @ object_store::Error::NotFound { .. }) => {
            let Some(legacy) = legacy_object_store_path_from_metadata(location, &puffin_path)
            else {
                return Err(error.into());
            };
            object_store.get_range(&legacy, range).await?
        }
        Err(error) => return Err(error.into()),
    };
    let vector = DeletionVector::try_from(bytes.as_ref())?;
    Ok((util::strip_prefix(&referenced), vector))
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap,
        fmt,
        sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        },
    };

    use async_trait::async_trait;
    use futures::stream::BoxStream;
    use iceberg_rust_spec::spec::{
        deletion_vector::DeletionVector,
        manifest::{
            Content, DataFileBuilder, FileFormat, ManifestEntry, ManifestEntryBuilder, Status,
        },
        puffin::{Blob, FileMetadata, PuffinWriter, STANDARD_BLOB_TYPE_DELETION_VECTOR_V1},
        table_metadata::FormatVersion,
        values::Struct,
    };
    use object_store::{
        memory::InMemory, path::Path, CopyOptions, GetOptions, GetResult, ListResult,
        MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions,
        PutPayload, PutResult,
    };
    use roaring::RoaringTreemap;

    use super::{
        deletion_vector_data_files, load_deletion_vectors, MAX_CONCURRENT_DELETE_FILE_READS,
    };
    use iceberg_rust_spec::spec::puffin::BlobMetadata;

    #[derive(Debug, Default)]
    struct CountingStore {
        inner: InMemory,
        active: AtomicUsize,
        peak: AtomicUsize,
    }

    impl fmt::Display for CountingStore {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "CountingStore")
        }
    }

    #[async_trait]
    impl ObjectStore for CountingStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            opts: GetOptions,
        ) -> object_store::Result<GetResult> {
            let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
            self.peak.fetch_max(active, Ordering::SeqCst);
            tokio::task::yield_now().await;
            let result = self.inner.get_opts(location, opts).await;
            self.active.fetch_sub(1, Ordering::SeqCst);
            result
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            opts: CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, opts).await
        }
    }

    fn make_entry(puffin_path: &str, referenced: &str, offset: i64, size: i64) -> ManifestEntry {
        let data_file = DataFileBuilder::default()
            .with_content(Content::PositionDeletes)
            .with_file_path(puffin_path.to_string())
            .with_file_format(FileFormat::Puffin)
            .with_partition(Struct {
                fields: Vec::new(),
                lookup: BTreeMap::new(),
            })
            .with_record_count(1)
            .with_file_size_in_bytes(size)
            .with_column_sizes(None)
            .with_value_counts(None)
            .with_null_value_counts(None)
            .with_nan_value_counts(None)
            .with_distinct_counts(None)
            .with_lower_bounds(None)
            .with_upper_bounds(None)
            .with_referenced_data_file(Some(referenced.to_string()))
            .with_content_offset(Some(offset))
            .with_content_size_in_bytes(Some(size))
            .build()
            .unwrap();
        ManifestEntryBuilder::default()
            .with_format_version(FormatVersion::V3)
            .with_status(Status::Added)
            .with_data_file(data_file)
            .build()
            .unwrap()
    }

    fn dv_from(positions: &[u64]) -> DeletionVector {
        let mut tm = RoaringTreemap::new();
        for p in positions {
            tm.insert(*p);
        }
        DeletionVector::from(tm)
    }

    async fn write_puffin(
        store: &dyn ObjectStore,
        path: &str,
        blobs: &[&DeletionVector],
    ) -> Vec<(i64, i64)> {
        let mut writer = PuffinWriter::new();
        for dv in blobs {
            let payload = dv.to_bytes().unwrap();
            writer
                .write_blob(Blob {
                    blob_type: STANDARD_BLOB_TYPE_DELETION_VECTOR_V1.to_string(),
                    fields: vec![],
                    snapshot_id: -1,
                    sequence_number: -1,
                    compression_codec: None,
                    properties: Default::default(),
                    payload: &payload,
                })
                .unwrap();
        }
        let bytes = writer.finish().unwrap();
        store
            .put(&Path::from(path), PutPayload::from(bytes.clone()))
            .await
            .unwrap();
        // Re-read the footer to get the authoritative (offset, length) tuples.
        let meta = FileMetadata::read_footer(&bytes).unwrap();
        meta.blobs.iter().map(|b| (b.offset, b.length)).collect()
    }

    fn dv_blob(properties: &[(&str, &str)]) -> BlobMetadata {
        BlobMetadata {
            blob_type: "deletion-vector-v1".to_string(),
            fields: vec![],
            snapshot_id: -1,
            sequence_number: -1,
            offset: 4,
            length: 30,
            compression_codec: None,
            properties: properties
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        }
    }

    fn file_metadata(blobs: Vec<BlobMetadata>) -> FileMetadata {
        FileMetadata {
            blobs,
            properties: Default::default(),
        }
    }

    fn empty_partition() -> Struct {
        Struct {
            fields: Vec::new(),
            lookup: BTreeMap::new(),
        }
    }

    #[test]
    fn data_files_of_deletion_vectors() {
        let blobs = vec![
            dv_blob(&[("referenced-data-file", "a"), ("cardinality", "2")]),
            dv_blob(&[("referenced-data-file", "b"), ("cardinality", "5")]),
        ];
        let files = deletion_vector_data_files(
            "s3://x/dv.puffin",
            100,
            &file_metadata(blobs),
            &empty_partition(),
        )
        .unwrap();
        assert_eq!(files.len(), 2);
        let file = &files[1];
        assert_eq!(file.file_format(), &FileFormat::Puffin);
        assert_eq!(file.content(), &Content::PositionDeletes);
        assert_eq!(file.file_path(), "s3://x/dv.puffin");
        assert_eq!(file.referenced_data_file().as_deref(), Some("b"));
        assert_eq!(*file.record_count(), 5);
        assert_eq!(*file.file_size_in_bytes(), 100);
        assert_eq!(file.content_offset(), &Some(4));
        assert_eq!(file.content_size_in_bytes(), &Some(30));
    }

    #[test]
    fn rejects_invalid_deletion_vector_blobs() {
        let valid = [("referenced-data-file", "a"), ("cardinality", "2")];
        let mut wrong_type = dv_blob(&valid);
        wrong_type.blob_type = "apache-datasketches-theta-v1".to_string();
        for (blobs, expected) in [
            (vec![], "has no deletion vectors"),
            (vec![wrong_type], "not deletion-vector-v1"),
            (
                vec![dv_blob(&[("cardinality", "2")])],
                "no referenced-data-file property",
            ),
            (
                vec![dv_blob(&[("referenced-data-file", "a")])],
                "no cardinality property",
            ),
            (
                vec![dv_blob(&[
                    ("referenced-data-file", "a"),
                    ("cardinality", "x"),
                ])],
                "invalid cardinality property",
            ),
        ] {
            let error =
                deletion_vector_data_files("p", 1, &file_metadata(blobs), &empty_partition())
                    .unwrap_err();
            assert!(error.to_string().contains(expected), "{error}");
        }
    }

    #[tokio::test]
    async fn round_trip_single_vector() {
        let store = Arc::new(InMemory::new());
        let dv = dv_from(&[1, 5, 100]);
        let blobs = write_puffin(&*store, "/dvs/a.puffin", &[&dv]).await;
        let (offset, size) = blobs[0];
        let entry = make_entry("/dvs/a.puffin", "/data/f1.parquet", offset, size);

        let index = load_deletion_vectors(&[entry], store).await.unwrap();
        assert_eq!(index.len(), 1);
        let loaded = index.get("/data/f1.parquet").unwrap();
        assert_eq!(*loaded, dv);
    }

    #[tokio::test]
    async fn loads_encoded_and_legacy_puffin_paths() {
        let store = Arc::new(InMemory::new());
        let encoded_dv = dv_from(&[1, 5]);
        let legacy_dv = dv_from(&[2, 6]);
        let (encoded_offset, encoded_size) =
            write_puffin(store.as_ref(), "/dvs/name=日😀/new.puffin", &[&encoded_dv]).await[0];
        let (legacy_offset, legacy_size) =
            write_puffin(store.as_ref(), "/dvs/name=a%2Fb/old.puffin", &[&legacy_dv]).await[0];
        let entries = vec![
            make_entry(
                "s3://bucket/dvs/name=%E6%97%A5%F0%9F%98%80/new.puffin",
                "/data/a.parquet",
                encoded_offset,
                encoded_size,
            ),
            make_entry(
                "s3://bucket/dvs/name=a%2Fb/old.puffin",
                "/data/b.parquet",
                legacy_offset,
                legacy_size,
            ),
        ];

        let index = load_deletion_vectors(&entries, store).await.unwrap();
        assert_eq!(index["/data/a.parquet"], encoded_dv);
        assert_eq!(index["/data/b.parquet"], legacy_dv);
    }

    #[tokio::test]
    async fn loads_multiple_blobs_from_one_file() {
        let store = Arc::new(InMemory::new());
        let dv_a = dv_from(&[1, 2, 3]);
        let dv_b = dv_from(&[1_000_000, 1_000_001]);
        let blobs = write_puffin(&*store, "/dvs/multi.puffin", &[&dv_a, &dv_b]).await;
        let entries = vec![
            make_entry(
                "/dvs/multi.puffin",
                "/data/a.parquet",
                blobs[0].0,
                blobs[0].1,
            ),
            make_entry(
                "/dvs/multi.puffin",
                "/data/b.parquet",
                blobs[1].0,
                blobs[1].1,
            ),
        ];

        let index = load_deletion_vectors(&entries, store).await.unwrap();
        assert_eq!(*index.get("/data/a.parquet").unwrap(), dv_a);
        assert_eq!(*index.get("/data/b.parquet").unwrap(), dv_b);
    }

    #[tokio::test]
    async fn bounds_concurrent_vector_reads() {
        let store = Arc::new(CountingStore::default());
        let vectors = (0..32).map(|i| dv_from(&[i])).collect::<Vec<_>>();
        let vector_refs = vectors.iter().collect::<Vec<_>>();
        let blobs = write_puffin(&store.inner, "/dvs/many.puffin", &vector_refs).await;
        let entries = blobs
            .iter()
            .enumerate()
            .map(|(i, (offset, size))| {
                make_entry(
                    "/dvs/many.puffin",
                    &format!("/data/{i}.parquet"),
                    *offset,
                    *size,
                )
            })
            .collect::<Vec<_>>();

        let index = load_deletion_vectors(&entries, store.clone())
            .await
            .unwrap();
        assert_eq!(index.len(), entries.len());
        assert_eq!(store.active.load(Ordering::SeqCst), 0);
        let peak = store.peak.load(Ordering::SeqCst);
        assert!(peak > 1, "test did not exercise concurrent reads");
        assert!(
            peak <= MAX_CONCURRENT_DELETE_FILE_READS,
            "peak reads: {peak}"
        );
    }

    #[tokio::test]
    async fn rejects_duplicate_referenced_data_file() {
        let store = Arc::new(InMemory::new());
        let dv = dv_from(&[1]);
        let blobs = write_puffin(&*store, "/dvs/dup.puffin", &[&dv, &dv]).await;
        let entries = vec![
            make_entry(
                "/dvs/dup.puffin",
                "/data/same.parquet",
                blobs[0].0,
                blobs[0].1,
            ),
            make_entry(
                "/dvs/dup.puffin",
                "/data/same.parquet",
                blobs[1].0,
                blobs[1].1,
            ),
        ];
        let err = load_deletion_vectors(&entries, store).await.unwrap_err();
        match err {
            crate::error::Error::InvalidFormat(msg) => {
                assert!(msg.contains("more than one"), "got: {msg}");
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }
}
