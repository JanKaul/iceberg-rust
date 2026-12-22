//! Provides functionality for reading and writing Iceberg manifest files.
//!
//! This module implements the core manifest handling capabilities:
//! - Reading manifest files via [`ManifestReader`]
//! - Writing new manifest files via [`ManifestWriter`]
//! - Converting between manifest formats (V1/V2)
//! - Managing manifest entries and their metadata
//! - Tracking partition statistics and file counts
//!
//! Manifest files are a key part of Iceberg tables, containing:
//! - Data file locations and metadata
//! - Partition information
//! - File statistics and metrics
//! - Schema and partition spec references
//!
//! The module handles both V1 and V2 manifest formats transparently.

use std::{
    collections::HashSet,
    future::Future,
    io::Read,
    iter::{repeat, Map, Repeat, Zip},
    sync::Arc,
};

use apache_avro::{
    types::Value as AvroValue, Reader as AvroReader, Schema as AvroSchema, Writer as AvroWriter,
};
use futures::TryFutureExt;
use iceberg_rust_spec::{
    manifest::{
        Content, FirstRowIdInheritance, ManifestEntry, ManifestEntryV1, ManifestEntryV2,
        ManifestEntryV3, Status,
    },
    manifest_list::{self, FieldSummary, ManifestListEntry},
    partition::{PartitionField, PartitionSpec},
    schema::{Schema, SchemaV1, SchemaV2},
    table_metadata::{FormatVersion, TableMetadata},
    util::strip_prefix,
    values::{Struct, Value},
};
use object_store::{ObjectStore, ObjectStoreExt};

use crate::error::Error;

// Append an entry to a manifest. A data file carries `distinct_counts` only if the schema of the
// manifest has the field (see `ManifestEntry::schema_with_distinct_counts`), so drop it otherwise.
fn append_entry(writer: &mut AvroWriter<'_, Vec<u8>>, entry: ManifestEntry) -> Result<(), Error> {
    let mut value = apache_avro::to_value(entry)?;
    if !writer
        .schema()
        .canonical_form()
        .contains("\"distinct_counts\"")
    {
        if let AvroValue::Record(fields) = &mut value {
            for (name, field) in fields.iter_mut() {
                if name == "data_file" {
                    if let AvroValue::Record(data_file) = field {
                        data_file.retain(|(name, _)| name != "distinct_counts");
                    }
                }
            }
        }
    }
    writer.append(value)?;
    Ok(())
}

type ReaderZip<'a, R> = Zip<AvroReader<'a, R>, Repeat<Arc<(Schema, PartitionSpec, FormatVersion)>>>;
type ReaderMap<'a, R> = Map<
    ReaderZip<'a, R>,
    fn(
        (
            Result<AvroValue, apache_avro::Error>,
            Arc<(Schema, PartitionSpec, FormatVersion)>,
        ),
    ) -> Result<ManifestEntry, Error>,
>;

/// A reader for Iceberg manifest files that provides an iterator over manifest entries.
///
/// The reader handles both V1 and V2 manifest formats and automatically converts entries
/// to the appropriate version based on the manifest metadata.
///
/// # Type Parameters
/// * `'a` - The lifetime of the underlying reader
/// * `R` - The type implementing `Read` that provides the manifest data
pub(crate) struct ManifestReader<'a, R: Read> {
    reader: ReaderMap<'a, R>,
}

impl<R: Read> Iterator for ManifestReader<'_, R> {
    type Item = Result<ManifestEntry, Error>;
    fn next(&mut self) -> Option<Self::Item> {
        self.reader.next()
    }
}

impl<R: Read> ManifestReader<'_, R> {
    /// Creates a new ManifestReader from a reader implementing the Read trait.
    ///
    /// This method initializes a reader that can parse both V1 and V2 manifest formats.
    /// It extracts metadata from the Avro file including format version, schema, and partition spec information.
    ///
    /// # Arguments
    /// * `reader` - A type implementing the `Read` trait that provides access to the manifest file data
    ///
    /// # Returns
    /// * `Result<Self, Error>` - A new ManifestReader instance or an error if initialization fails
    ///
    /// # Errors
    /// Returns an error if:
    /// * The Avro reader cannot be created
    /// * Required metadata fields are missing
    /// * Format version is invalid
    /// * Schema or partition spec information cannot be parsed
    pub(crate) fn new(reader: R) -> Result<Self, Error> {
        let reader = AvroReader::new(reader)?;
        let metadata = reader.user_metadata();

        let format_version: FormatVersion = match metadata
            .get("format-version")
            .map(|bytes| String::from_utf8(bytes.clone()))
            .transpose()?
            .unwrap_or("1".to_string())
            .as_str()
        {
            "1" => Ok(FormatVersion::V1),
            "2" => Ok(FormatVersion::V2),
            "3" => Ok(FormatVersion::V3),
            _ => Err(Error::InvalidFormat("format version".to_string())),
        }?;

        let schema: Schema = match format_version {
            FormatVersion::V1 => TryFrom::<SchemaV1>::try_from(serde_json::from_slice(
                metadata
                    .get("schema")
                    .ok_or(Error::InvalidFormat("manifest metadata".to_string()))?,
            )?)?,
            FormatVersion::V2 | FormatVersion::V3 => {
                TryFrom::<SchemaV2>::try_from(serde_json::from_slice(
                    metadata
                        .get("schema")
                        .ok_or(Error::InvalidFormat("manifest metadata".to_string()))?,
                )?)?
            }
        };

        let partition_fields: Vec<PartitionField> = serde_json::from_slice(
            metadata
                .get("partition-spec")
                .ok_or(Error::InvalidFormat("manifest metadata".to_string()))?,
        )?;
        let spec_id: i32 = metadata
            .get("partition-spec-id")
            .map(|x| String::from_utf8(x.clone()))
            .transpose()?
            .unwrap_or("0".to_string())
            .parse()?;
        let partition_spec = PartitionSpec::builder()
            .with_spec_id(spec_id)
            .with_fields(partition_fields)
            .build()?;
        Ok(Self {
            reader: reader
                .zip(repeat(Arc::new((schema, partition_spec, format_version))))
                .map(avro_value_to_manifest_entry),
        })
    }
}

/// A writer for Iceberg manifest files that handles creating and updating manifest entries.
///
/// ManifestWriter manages both creating new manifests and updating existing ones, handling
/// the complexities of manifest metadata, entry tracking, and partition summaries.
///
/// # Type Parameters
/// * `'schema` - The lifetime of the Avro schema used for writing entries
/// * `'metadata` - The lifetime of the table metadata reference
///
/// # Fields
/// * `table_metadata` - Reference to the table's metadata containing schema and partition information
/// * `manifest` - The manifest list entry being built or modified
/// * `writer` - The underlying Avro writer for serializing manifest entries
pub(crate) struct ManifestWriter<'schema, 'metadata> {
    table_metadata: &'metadata TableMetadata,
    manifest: ManifestListEntry,
    writer: AvroWriter<'schema, Vec<u8>>,
}

#[derive(Default, Debug, Clone, Copy)]
pub(crate) struct FilteredManifestStats {
    pub removed_data_files: i32,
    pub removed_records: i64,
    pub removed_file_size_bytes: i64,
}

impl FilteredManifestStats {
    pub(crate) fn append(&mut self, stats: FilteredManifestStats) {
        self.removed_file_size_bytes += stats.removed_file_size_bytes;
        self.removed_records += stats.removed_records;
        self.removed_data_files += stats.removed_data_files;
    }
}

impl<'schema, 'metadata> ManifestWriter<'schema, 'metadata> {
    /// Creates a new ManifestWriter for writing manifest entries to a new manifest file.
    ///
    /// # Arguments
    /// * `manifest_location` - The location where the manifest file will be written
    /// * `snapshot_id` - The ID of the snapshot this manifest belongs to
    /// * `schema` - The Avro schema used for serializing manifest entries
    /// * `table_metadata` - The table metadata containing schema and partition information
    /// * `branch` - Optional branch name to get the current schema from
    ///
    /// # Returns
    /// * `Result<Self, Error>` - A new ManifestWriter instance or an error if initialization fails
    ///
    /// # Errors
    /// Returns an error if:
    /// * The Avro writer cannot be created
    /// * Required metadata fields cannot be serialized
    /// * The partition spec ID is not found in table metadata
    pub(crate) fn new(
        manifest_location: &str,
        snapshot_id: i64,
        schema: &'schema AvroSchema,
        table_metadata: &'metadata TableMetadata,
        content: manifest_list::Content,
    ) -> Result<Self, Error> {
        let mut writer = AvroWriter::new(schema, Vec::new());

        writer.add_user_metadata(
            "format-version".to_string(),
            match table_metadata.format_version {
                FormatVersion::V1 => "1".as_bytes(),
                FormatVersion::V2 => "2".as_bytes(),
                FormatVersion::V3 => "3".as_bytes(),
            },
        )?;

        writer.add_user_metadata(
            "schema".to_string(),
            match table_metadata.format_version {
                FormatVersion::V1 => serde_json::to_string(&Into::<SchemaV1>::into(
                    table_metadata.current_schema()?.clone(),
                ))?,
                FormatVersion::V2 | FormatVersion::V3 => serde_json::to_string(
                    &Into::<SchemaV2>::into(table_metadata.current_schema()?.clone()),
                )?,
            },
        )?;

        writer.add_user_metadata(
            "schema-id".to_string(),
            serde_json::to_string(&table_metadata.current_schema()?.schema_id())?,
        )?;

        let spec_id = table_metadata.default_spec_id;

        writer.add_user_metadata(
            "partition-spec".to_string(),
            serde_json::to_string(
                &table_metadata
                    .partition_specs
                    .get(&spec_id)
                    .ok_or(Error::NotFound(format!("Partition spec with id {spec_id}")))?
                    .fields(),
            )?,
        )?;

        writer.add_user_metadata(
            "partition-spec-id".to_string(),
            serde_json::to_string(&spec_id)?,
        )?;

        writer.add_user_metadata(
            "content".to_string(),
            match content {
                manifest_list::Content::Data => "data",
                manifest_list::Content::Deletes => "deletes",
            },
        )?;

        let manifest = ManifestListEntry {
            format_version: table_metadata.format_version,
            manifest_path: manifest_location.to_owned(),
            manifest_length: 0,
            partition_spec_id: table_metadata.default_spec_id,
            content,
            sequence_number: table_metadata.last_sequence_number + 1,
            min_sequence_number: table_metadata.last_sequence_number + 1,
            added_snapshot_id: snapshot_id,
            added_files_count: Some(0),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            added_rows_count: Some(0),
            existing_rows_count: Some(0),
            deleted_rows_count: Some(0),
            partitions: None,
            key_metadata: None,
            first_row_id: None,
        };

        Ok(ManifestWriter {
            manifest,
            writer,
            table_metadata,
        })
    }

    /// Creates a ManifestWriter from an existing manifest file, preserving its entries.
    ///
    /// This method reads an existing manifest file and creates a new writer that includes
    /// all the existing entries with their status updated to "Existing". It also updates
    /// sequence numbers and snapshot IDs as needed.
    ///
    /// # Arguments
    /// * `bytes` - The raw bytes of the existing manifest file
    /// * `manifest` - The manifest list entry describing the existing manifest
    /// * `snapshot_id` - ID of the snapshot that adds the rewritten manifest
    /// * `schema` - The Avro schema used for serializing manifest entries
    /// * `table_metadata` - The table metadata containing schema and partition information
    /// * `branch` - Optional branch name to get the current schema from
    ///
    /// # Returns
    /// * `Result<Self, Error>` - A new ManifestWriter instance or an error if initialization fails
    ///
    /// # Errors
    /// Returns an error if:
    /// * The existing manifest cannot be read
    /// * The Avro writer cannot be created
    /// * Required metadata fields cannot be serialized
    /// * The partition spec ID is not found in table metadata
    pub(crate) fn from_existing(
        manifest_reader: impl Iterator<Item = Result<ManifestEntry, Error>>,
        mut manifest: ManifestListEntry,
        snapshot_id: i64,
        schema: &'schema AvroSchema,
        table_metadata: &'metadata TableMetadata,
    ) -> Result<Self, Error> {
        let manifest_schema = table_metadata.schema_for_partition_spec(
            manifest.partition_spec_id,
            Some(manifest.added_snapshot_id),
        )?;
        let mut writer = AvroWriter::new(schema, Vec::new());
        writer.add_user_metadata(
            "format-version".to_string(),
            match table_metadata.format_version {
                FormatVersion::V1 => "1".as_bytes(),
                FormatVersion::V2 => "2".as_bytes(),
                FormatVersion::V3 => "3".as_bytes(),
            },
        )?;

        writer.add_user_metadata(
            "schema".to_string(),
            match table_metadata.format_version {
                FormatVersion::V1 => {
                    serde_json::to_string(&Into::<SchemaV1>::into(manifest_schema.clone()))?
                }
                FormatVersion::V2 | FormatVersion::V3 => {
                    serde_json::to_string(&Into::<SchemaV2>::into(manifest_schema.clone()))?
                }
            },
        )?;

        writer.add_user_metadata(
            "schema-id".to_string(),
            serde_json::to_string(&manifest_schema.schema_id())?,
        )?;

        let spec_id = manifest.partition_spec_id;

        writer.add_user_metadata(
            "partition-spec".to_string(),
            serde_json::to_string(
                &table_metadata
                    .partition_specs
                    .get(&spec_id)
                    .ok_or(Error::NotFound(format!("Partition spec with id {spec_id}")))?
                    .fields(),
            )?,
        )?;

        writer.add_user_metadata(
            "partition-spec-id".to_string(),
            serde_json::to_string(&spec_id)?,
        )?;

        writer.add_user_metadata(
            "content".to_string(),
            match manifest.content {
                manifest_list::Content::Data => "data",
                manifest_list::Content::Deletes => "deletes",
            },
        )?;

        for entry in manifest_reader {
            let mut entry = entry?;
            if *entry.status() != Status::Deleted {
                *entry.status_mut() = Status::Existing;
            }
            if entry.sequence_number().is_none() {
                *entry.sequence_number_mut() = Some(manifest.sequence_number);
            }
            if entry.snapshot_id().is_none() {
                *entry.snapshot_id_mut() = Some(manifest.added_snapshot_id);
            }
            append_entry(&mut writer, entry)?;
        }

        manifest.sequence_number = table_metadata.last_sequence_number + 1;
        manifest.added_snapshot_id = snapshot_id;

        manifest.existing_files_count = Some(
            manifest.existing_files_count.unwrap_or(0) + manifest.added_files_count.unwrap_or(0),
        );
        manifest.existing_rows_count = Some(
            manifest.existing_rows_count.unwrap_or(0) + manifest.added_rows_count.unwrap_or(0),
        );

        // Zero, not absent: `added_files_count` / `added_rows_count` are
        // REQUIRED fields in the v2/v3 manifest-list schema, and
        // `ManifestListEntryV2::from` unwraps them. A manifest whose entries
        // were all rewritten as Existing adds nothing, but it must still say
        // so explicitly — leaving these `None` panics as soon as the entry is
        // serialized back into the manifest list without an intervening
        // `add_file` call to repopulate them.
        manifest.added_files_count = Some(0);
        manifest.added_rows_count = Some(0);

        Ok(ManifestWriter {
            manifest,
            writer,
            table_metadata,
        })
    }

    /// Creates a ManifestWriter from an existing manifest file with selective filtering of entries.
    ///
    /// This method reads an existing manifest file and creates a new writer that includes
    /// the live entries from an existing manifest. Matching entries are marked as deleted by
    /// the new snapshot; all other live entries are carried forward as existing.
    ///
    /// This is particularly useful for overwrite operations where specific files need to be
    /// excluded from the new manifest while preserving other existing entries.
    ///
    /// # Arguments
    /// * `bytes` - The raw bytes of the existing manifest file
    /// * `manifest` - The manifest list entry describing the existing manifest
    /// * `filter` - A set of file paths to exclude from the new manifest
    /// * `schema` - The Avro schema used for serializing manifest entries
    /// * `table_metadata` - The table metadata containing schema and partition information
    /// * `branch` - Optional branch name to get the current schema from
    ///
    /// # Returns
    /// * `Result<Self, Error>` - A new ManifestWriter instance or an error if initialization fails
    ///
    /// # Errors
    /// Returns an error if:
    /// * The existing manifest cannot be read
    /// * The Avro writer cannot be created
    /// * Required metadata fields cannot be serialized
    /// * The partition spec ID is not found in table metadata
    ///
    /// # Behavior
    /// - Entries whose file paths are in the `filter` set are marked as deleted
    /// - Remaining entries have their status set to `Status::Existing`
    /// - Sequence numbers are updated for entries that don't have them
    /// - Snapshot IDs are updated for entries that don't have them
    /// - The manifest's sequence number is incremented
    /// - File counts are updated to reflect the filtered entries
    pub(crate) fn from_existing_with_filter(
        bytes: &[u8],
        mut manifest: ManifestListEntry,
        filter: &HashSet<String>,
        snapshot_id: i64,
        schema: &'schema AvroSchema,
        table_metadata: &'metadata TableMetadata,
    ) -> Result<(Self, FilteredManifestStats), Error> {
        let inherited_snapshot_id = manifest.added_snapshot_id;
        let source_snapshot_id = (manifest.partition_spec_id != table_metadata.default_spec_id)
            .then_some(inherited_snapshot_id);
        let manifest_schema = table_metadata
            .schema_for_partition_spec(manifest.partition_spec_id, source_snapshot_id)?;
        let partition_spec = table_metadata
            .partition_specs
            .get(&manifest.partition_spec_id)
            .ok_or_else(|| {
                Error::NotFound(format!(
                    "Partition spec with id {}",
                    manifest.partition_spec_id
                ))
            })?;
        let manifest_reader = ManifestReader::new(bytes)?;
        let mut row_id_inheritance =
            FirstRowIdInheritance::for_committed_manifest(manifest.first_row_id);

        let mut writer = AvroWriter::new(schema, Vec::new());
        let mut filtered_stats = FilteredManifestStats::default();
        let mut unmatched_files = filter.clone();
        let mut existing_files = 0;
        let mut existing_rows = 0;
        let mut min_existing_sequence_number: Option<i64> = None;

        writer.add_user_metadata(
            "format-version".to_string(),
            match table_metadata.format_version {
                FormatVersion::V1 => "1".as_bytes(),
                FormatVersion::V2 => "2".as_bytes(),
                FormatVersion::V3 => "3".as_bytes(),
            },
        )?;

        writer.add_user_metadata(
            "schema".to_string(),
            match table_metadata.format_version {
                FormatVersion::V1 => {
                    serde_json::to_string(&Into::<SchemaV1>::into(manifest_schema.clone()))?
                }
                FormatVersion::V2 | FormatVersion::V3 => {
                    serde_json::to_string(&Into::<SchemaV2>::into(manifest_schema.clone()))?
                }
            },
        )?;

        writer.add_user_metadata(
            "schema-id".to_string(),
            serde_json::to_string(&manifest_schema.schema_id())?,
        )?;

        let spec_id = manifest.partition_spec_id;

        writer.add_user_metadata(
            "partition-spec".to_string(),
            serde_json::to_string(
                &table_metadata
                    .partition_specs
                    .get(&spec_id)
                    .ok_or(Error::NotFound(format!("Partition spec with id {spec_id}")))?
                    .fields(),
            )?,
        )?;

        writer.add_user_metadata(
            "partition-spec-id".to_string(),
            serde_json::to_string(&spec_id)?,
        )?;

        writer.add_user_metadata(
            "content".to_string(),
            match manifest.content {
                manifest_list::Content::Data => "data",
                manifest_list::Content::Deletes => "deletes",
            },
        )?;

        for entry in manifest_reader {
            let mut entry = entry?;
            if *entry.status() == Status::Deleted {
                continue;
            }
            row_id_inheritance.apply(&mut entry)?;
            let mut entry = entry.cast_partition(manifest_schema, partition_spec)?;
            if entry.sequence_number().is_none() {
                *entry.sequence_number_mut() = Some(manifest.sequence_number);
            }
            if entry.snapshot_id().is_none() {
                *entry.snapshot_id_mut() = Some(inherited_snapshot_id);
            }

            if filter.contains(entry.data_file().file_path()) {
                if *entry.data_file().content() != Content::Data {
                    return Err(Error::InvalidFormat(
                        "overwrite can only remove data files".to_string(),
                    ));
                }
                unmatched_files.remove(entry.data_file().file_path());
                filtered_stats.removed_records += entry.data_file().record_count();
                filtered_stats.removed_file_size_bytes += entry.data_file().file_size_in_bytes();
                filtered_stats.removed_data_files += 1;
                *entry.status_mut() = Status::Deleted;
                *entry.snapshot_id_mut() = Some(snapshot_id);
                append_entry(&mut writer, entry)?;
            } else {
                existing_files += 1;
                existing_rows += entry.data_file().record_count();
                if let Some(sequence_number) = *entry.sequence_number() {
                    min_existing_sequence_number = Some(
                        min_existing_sequence_number
                            .map_or(sequence_number, |current| current.min(sequence_number)),
                    );
                }
                *entry.status_mut() = Status::Existing;
                append_entry(&mut writer, entry)?;
            }
        }

        if !unmatched_files.is_empty() {
            let mut unmatched_files = unmatched_files.into_iter().collect::<Vec<_>>();
            unmatched_files.sort_unstable();
            return Err(Error::NotFound(format!(
                "Live data files to overwrite were not found in manifest: {unmatched_files:?}"
            )));
        }

        manifest.sequence_number = table_metadata.last_sequence_number + 1;
        manifest.added_snapshot_id = snapshot_id;
        manifest.min_sequence_number =
            min_existing_sequence_number.unwrap_or(manifest.sequence_number);
        manifest.existing_files_count = Some(existing_files);
        manifest.existing_rows_count = Some(existing_rows);

        // Zero, not absent: `added_files_count` / `added_rows_count` are
        // REQUIRED fields in the v2/v3 manifest-list schema, and
        // `ManifestListEntryV2::from` unwraps them. A manifest whose entries
        // were all rewritten as Existing adds nothing, but it must still say
        // so explicitly — leaving these `None` panics as soon as the entry is
        // serialized back into the manifest list without an intervening
        // `append` call to repopulate them.
        manifest.added_files_count = Some(0);
        manifest.added_rows_count = Some(0);
        manifest.deleted_files_count = Some(filtered_stats.removed_data_files);
        manifest.deleted_rows_count = Some(filtered_stats.removed_records);

        Ok((
            ManifestWriter {
                manifest,
                writer,
                table_metadata,
            },
            filtered_stats,
        ))
    }

    /// Appends a manifest entry to the manifest file and updates summary statistics.
    ///
    /// This method adds a new manifest entry while maintaining:
    /// - Partition statistics (null values, bounds)
    /// - File counts by status (added, existing, deleted)
    /// - Row counts (added, deleted)
    /// - Sequence number tracking
    ///
    /// # Arguments
    /// * `manifest_entry` - The manifest entry to append
    ///
    /// # Returns
    /// * `Result<(), Error>` - Ok if the entry was successfully appended, Error otherwise
    ///
    /// # Errors
    /// Returns an error if:
    /// * The entry cannot be serialized
    /// * Partition statistics cannot be updated
    /// * The default partition spec is not found
    pub(crate) fn append(&mut self, manifest_entry: ManifestEntry) -> Result<(), Error> {
        let mut added_rows_count = 0;
        let mut existing_rows_count = 0;
        let mut deleted_rows_count = 0;
        let entry_content = match manifest_entry.data_file().content() {
            Content::Data => manifest_list::Content::Data,
            Content::PositionDeletes | Content::EqualityDeletes => manifest_list::Content::Deletes,
        };
        if entry_content != self.manifest.content {
            return Err(Error::InvalidFormat(format!(
                "manifest content {:?} does not match file content {:?}",
                self.manifest.content,
                manifest_entry.data_file().content()
            )));
        }

        if self.manifest.partitions.is_none() {
            let partition_spec = self
                .table_metadata
                .partition_specs
                .get(&self.manifest.partition_spec_id)
                .ok_or_else(|| {
                    Error::NotFound(format!(
                        "Partition spec with id {}",
                        self.manifest.partition_spec_id
                    ))
                })?;
            self.manifest.partitions = Some(
                partition_spec
                    .fields()
                    .iter()
                    .map(|_| FieldSummary {
                        contains_null: false,
                        contains_nan: None,
                        lower_bound: None,
                        upper_bound: None,
                    })
                    .collect::<Vec<FieldSummary>>(),
            );
        }

        let status = *manifest_entry.status();
        match manifest_entry.data_file().content() {
            Content::Data => match status {
                Status::Added => added_rows_count += manifest_entry.data_file().record_count(),
                Status::Existing => {
                    existing_rows_count += manifest_entry.data_file().record_count()
                }
                Status::Deleted => deleted_rows_count += manifest_entry.data_file().record_count(),
            },
            Content::EqualityDeletes => {
                deleted_rows_count += manifest_entry.data_file().record_count();
            }
            _ => (),
        }

        update_partitions(
            self.manifest.partitions.as_mut().unwrap(),
            manifest_entry.data_file().partition(),
            self.table_metadata
                .partition_specs
                .get(&self.manifest.partition_spec_id)
                .ok_or_else(|| {
                    Error::NotFound(format!(
                        "Partition spec with id {}",
                        self.manifest.partition_spec_id
                    ))
                })?
                .fields(),
        )?;

        if status != Status::Deleted {
            if let Some(sequence_number) = manifest_entry.sequence_number() {
                if self.manifest.min_sequence_number > *sequence_number {
                    self.manifest.min_sequence_number = *sequence_number;
                }
            }
        }

        append_entry(&mut self.writer, manifest_entry)?;

        match status {
            Status::Added => {
                self.manifest.added_files_count = match self.manifest.added_files_count {
                    Some(count) => Some(count + 1),
                    None => Some(1),
                };
            }
            Status::Existing => {
                self.manifest.existing_files_count = match self.manifest.existing_files_count {
                    Some(count) => Some(count + 1),
                    None => Some(1),
                };
            }
            Status::Deleted => {
                self.manifest.deleted_files_count = match self.manifest.deleted_files_count {
                    Some(count) => Some(count + 1),
                    None => Some(1),
                };
            }
        }

        self.manifest.added_rows_count = match self.manifest.added_rows_count {
            Some(count) => Some(count + added_rows_count),
            None => Some(added_rows_count),
        };

        self.manifest.existing_rows_count = match self.manifest.existing_rows_count {
            Some(count) => Some(count + existing_rows_count),
            None => Some(existing_rows_count),
        };

        self.manifest.deleted_rows_count = match self.manifest.deleted_rows_count {
            Some(count) => Some(count + deleted_rows_count),
            None => Some(deleted_rows_count),
        };

        Ok(())
    }

    /// Finalizes the manifest writer and writes the manifest file to storage.
    ///
    /// This method:
    /// 1. Completes writing all entries
    /// 2. Updates the manifest length
    /// 3. Writes the manifest file to the object store
    ///
    /// # Arguments
    /// * `object_store` - The object store to write the manifest file to
    ///
    /// # Returns
    /// * `Result<ManifestListEntry, Error>` - The completed manifest list entry or an error
    ///
    /// # Errors
    /// Returns an error if:
    /// * The writer cannot be finalized
    /// * The manifest file cannot be written to storage
    pub(crate) async fn finish(
        mut self,
        object_store: Arc<dyn ObjectStore>,
    ) -> Result<ManifestListEntry, Error> {
        let manifest_bytes = self.writer.into_inner()?;

        // Assign, don't add: a writer created by `from_existing*` starts from the
        // old manifest's list entry, whose length is that of the file being replaced.
        self.manifest.manifest_length = manifest_bytes.len() as i64;

        object_store
            .put(
                &strip_prefix(&self.manifest.manifest_path).as_str().into(),
                manifest_bytes.into(),
            )
            .await?;
        Ok(self.manifest)
    }

    /// Finishes writing the manifest file concurrently.
    ///
    /// This method completes the manifest writing process by finalizing the writer
    /// and returning both the manifest list entry and a future for the actual file upload.
    /// The upload operation can be awaited separately, allowing for concurrent processing
    /// of multiple manifest writes.
    ///
    /// # Arguments
    ///
    /// * `object_store` - The object store implementation used to persist the manifest file
    ///
    /// # Returns
    ///
    /// Returns a tuple containing:
    /// - `ManifestListEntry`: The completed manifest entry with updated metadata
    /// - `impl Future<Output = Result<PutResult, Error>>`: A future that performs the actual file upload
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The writer cannot be finalized
    /// - There are issues preparing the upload operation
    pub(crate) fn finish_concurrently(
        mut self,
        object_store: Arc<dyn ObjectStore>,
    ) -> Result<(ManifestListEntry, impl Future<Output = Result<(), Error>>), Error> {
        let manifest_bytes = self.writer.into_inner()?;

        // Assign, don't add: a writer created by `from_existing*` starts from the
        // old manifest's list entry, whose length is that of the file being replaced.
        self.manifest.manifest_length = manifest_bytes.len() as i64;

        let path = strip_prefix(&self.manifest.manifest_path).as_str().into();
        let future = async move {
            object_store
                .put(&path, manifest_bytes.into())
                .map_ok(|_| ())
                .map_err(Error::from)
                .await
        };
        Ok((self.manifest, future))
    }
}

#[allow(clippy::type_complexity)]
/// Convert avro value to ManifestEntry based on the format version of the table.
fn avro_value_to_manifest_entry(
    value: (
        Result<AvroValue, apache_avro::Error>,
        Arc<(Schema, PartitionSpec, FormatVersion)>,
    ),
) -> Result<ManifestEntry, Error> {
    let entry = value.0?;
    let schema = &value.1 .0;
    let partition_spec = &value.1 .1;
    let format_version = &value.1 .2;
    match format_version {
        FormatVersion::V3 => ManifestEntry::try_from_v3(
            apache_avro::from_value::<ManifestEntryV3>(&entry)?,
            schema,
            partition_spec,
        )
        .map_err(Error::from),
        FormatVersion::V2 => ManifestEntry::try_from_v2(
            apache_avro::from_value::<ManifestEntryV2>(&entry)?,
            schema,
            partition_spec,
        )
        .map_err(Error::from),
        FormatVersion::V1 => ManifestEntry::try_from_v1(
            apache_avro::from_value::<ManifestEntryV1>(&entry)?,
            schema,
            partition_spec,
        )
        .map_err(Error::from),
    }
}

fn update_partitions(
    partitions: &mut [FieldSummary],
    partition_values: &Struct,
    partition_columns: &[PartitionField],
) -> Result<(), Error> {
    for (field, summary) in partition_columns.iter().zip(partitions.iter_mut()) {
        let value = partition_values.get(field.name()).and_then(|x| x.as_ref());
        if let Some(value) = value {
            if summary.lower_bound.is_none() {
                summary.lower_bound = Some(value.clone());
            } else if let Some(lower_bound) = &mut summary.lower_bound {
                match (value, lower_bound) {
                    (Value::Boolean(val), Value::Boolean(current)) if *current & !*val => {
                        *current = *val
                    }
                    (Value::Int(val), Value::Int(current)) if *current > *val => *current = *val,
                    (Value::LongInt(val), Value::LongInt(current)) if *current > *val => {
                        *current = *val
                    }
                    (Value::Float(val), Value::Float(current)) if *current > *val => {
                        *current = *val
                    }
                    (Value::Double(val), Value::Double(current)) if *current > *val => {
                        *current = *val
                    }
                    (Value::Date(val), Value::Date(current)) if *current > *val => *current = *val,
                    (Value::Time(val), Value::Time(current)) if *current > *val => *current = *val,
                    (Value::Timestamp(val), Value::Timestamp(current)) if *current > *val => {
                        *current = *val
                    }
                    (Value::TimestampTZ(val), Value::TimestampTZ(current)) if *current > *val => {
                        *current = *val
                    }
                    (Value::String(val), Value::String(current)) if *current > *val => {
                        *current = val.clone()
                    }
                    (Value::UUID(val), Value::UUID(current)) if *current > *val => *current = *val,
                    (Value::Fixed(_, val), Value::Fixed(_, current)) if *current > *val => {
                        *current = val.clone()
                    }
                    (Value::Binary(val), Value::Binary(current)) if *current > *val => {
                        *current = val.clone()
                    }
                    (Value::Decimal(val), Value::Decimal(current)) if *current > *val => {
                        *current = *val
                    }
                    _ => {}
                }
            }
            if summary.upper_bound.is_none() {
                summary.upper_bound = Some(value.clone());
            } else if let Some(upper_bound) = &mut summary.upper_bound {
                match (value, upper_bound) {
                    (Value::Boolean(val), Value::Boolean(current)) if !*current & *val => {
                        *current = *val
                    }
                    (Value::Int(val), Value::Int(current)) if *current < *val => *current = *val,
                    (Value::LongInt(val), Value::LongInt(current)) if *current < *val => {
                        *current = *val
                    }
                    (Value::Float(val), Value::Float(current)) if *current < *val => {
                        *current = *val
                    }
                    (Value::Double(val), Value::Double(current)) if *current < *val => {
                        *current = *val
                    }
                    (Value::Date(val), Value::Date(current)) if *current < *val => *current = *val,
                    (Value::Time(val), Value::Time(current)) if *current < *val => *current = *val,
                    (Value::Timestamp(val), Value::Timestamp(current)) if *current < *val => {
                        *current = *val
                    }
                    (Value::TimestampTZ(val), Value::TimestampTZ(current)) if *current < *val => {
                        *current = *val
                    }
                    (Value::String(val), Value::String(current)) if *current < *val => {
                        *current = val.clone()
                    }
                    (Value::UUID(val), Value::UUID(current)) if *current < *val => *current = *val,
                    (Value::Fixed(_, val), Value::Fixed(_, current)) if *current < *val => {
                        *current = val.clone()
                    }
                    (Value::Binary(val), Value::Binary(current)) if *current < *val => {
                        *current = val.clone()
                    }
                    (Value::Decimal(val), Value::Decimal(current)) if *current < *val => {
                        *current = *val
                    }
                    _ => {}
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    #[rstest]
    #[case(true)]
    #[case(false)]
    fn an_entry_is_written_with_or_without_distinct_counts(#[case] distinct_counts: bool) {
        use super::*;
        use iceberg_rust_spec::spec::manifest::partition_value_schema;
        use iceberg_rust_spec::spec::manifest::{
            AvroMap, Content, DataFile, FileFormat, ManifestEntry, Status,
        };

        let counts = AvroMap(std::collections::HashMap::from([(1, 3_i64)]));
        let entry = ManifestEntry::builder()
            .with_format_version(FormatVersion::V2)
            .with_status(Status::Added)
            .with_snapshot_id(1)
            .with_sequence_number(1)
            .with_data_file(
                DataFile::builder()
                    .with_content(Content::Data)
                    .with_file_path("s3://bucket/f.parquet".to_string())
                    .with_file_format(FileFormat::Parquet)
                    .with_partition(Struct::from_iter(vec![]))
                    .with_record_count(3)
                    .with_file_size_in_bytes(10)
                    .with_column_sizes(None)
                    .with_value_counts(None)
                    .with_null_value_counts(None)
                    .with_nan_value_counts(None)
                    .with_distinct_counts(Some(counts))
                    .with_lower_bounds(None)
                    .with_upper_bounds(None)
                    .build()
                    .unwrap(),
            )
            .build()
            .unwrap();
        let schema = ManifestEntry::schema_with_distinct_counts(
            &partition_value_schema(&[]).unwrap(),
            &FormatVersion::V2,
            distinct_counts,
        )
        .unwrap();
        let mut writer = AvroWriter::new(&schema, Vec::new());
        append_entry(&mut writer, entry).unwrap();
        let bytes = writer.into_inner().unwrap();

        let record = AvroReader::new(&bytes[..])
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let AvroValue::Record(fields) = record else {
            panic!("not a record")
        };
        let (_, AvroValue::Record(data_file)) =
            fields.iter().find(|(n, _)| n == "data_file").unwrap()
        else {
            panic!("no data file")
        };
        assert_eq!(
            data_file.iter().any(|(n, _)| n == "distinct_counts"),
            distinct_counts
        );
    }

    // -- TestManifestReader (15) --
    #[rstest]
    #[case(1)]
    #[case(2)]
    #[case(3)]
    #[case(4)]
    #[case(5)]
    #[case(6)]
    #[case(7)]
    #[case(8)]
    #[case(9)]
    #[case(10)]
    #[case(11)]
    #[case(12)]
    #[case(13)]
    #[case(14)]
    #[case(15)]
    #[ignore = "ManifestReader: V1/V2/V3 spec round-trip, filter without select, inheritable metadata, invalid usage"]
    fn test_manifest_reader_scenarios(#[case] _scenario: usize) {
        unimplemented!("ManifestReader");
    }

    // -- TestManifestReaderStats (10) --
    #[rstest]
    #[case(1)]
    #[case(2)]
    #[case(3)]
    #[case(4)]
    #[case(5)]
    #[case(6)]
    #[case(7)]
    #[case(8)]
    #[case(9)]
    #[case(10)]
    #[ignore = "no ManifestReader filter / select / selectStats / project projection API"]
    fn test_manifest_reader_stats_scenarios(#[case] _scenario: usize) {
        unimplemented!("ManifestReaderStats");
    }

    // -- TestManifestWriter (9) --
    #[rstest]
    #[case(1)]
    #[case(2)]
    #[case(3)]
    #[case(4)]
    #[case(5)]
    #[case(6)]
    #[case(7)]
    #[case(8)]
    #[case(9)]
    #[ignore = "ManifestWriter direct-API scenarios (without-row-stats, fast-append entry status, partition summary, manifest cleanup)"]
    fn test_manifest_writer_scenarios(#[case] _scenario: usize) {
        unimplemented!("ManifestWriter");
    }

    // -- TestManifestWriterVersions (20) --
    #[rstest]
    #[case(1)]
    #[case(2)]
    #[case(3)]
    #[case(4)]
    #[case(5)]
    #[case(6)]
    #[case(7)]
    #[case(8)]
    #[case(9)]
    #[case(10)]
    #[case(11)]
    #[case(12)]
    #[case(13)]
    #[case(14)]
    #[case(15)]
    #[case(16)]
    #[case(17)]
    #[case(18)]
    #[case(19)]
    #[case(20)]
    #[ignore = "no CreateTableBuilder::with_format_version setter; V1, V3, V4 + compression configuration paths"]
    fn test_manifest_writer_versions_scenarios(#[case] _scenario: usize) {
        unimplemented!("ManifestWriterVersions");
    }

    // -- TestManifestListVersions (10) --
    #[rstest]
    #[case(1)]
    #[case(2)]
    #[case(3)]
    #[case(4)]
    #[case(5)]
    #[case(6)]
    #[case(7)]
    #[case(8)]
    #[case(9)]
    #[case(10)]
    #[ignore = "manifest list V1 / V3 round-trips unreachable without with_format_version setter; V3 first_row_id gap"]
    fn test_manifest_list_versions_scenarios(#[case] _scenario: usize) {
        unimplemented!("ManifestListVersions");
    }

    // -- TestManifestFileParser (3) --
    #[rstest]
    #[case(1)]
    #[case(2)]
    #[case(3)]
    #[ignore = "no ManifestFile JSON parser for REST scan-planning responses"]
    fn test_manifest_file_parser_scenarios(#[case] _scenario: usize) {
        unimplemented!("ManifestFileParser");
    }

    // -- TestManifestFileUtil (4) --
    #[rstest]
    #[case(1)]
    #[case(2)]
    #[case(3)]
    #[case(4)]
    #[ignore = "no ManifestFileUtil helpers for filtering manifest entries by status / spec id"]
    fn test_manifest_file_util_scenarios(#[case] _scenario: usize) {
        unimplemented!("ManifestFileUtil");
    }

    // -- TestManifestInfoStruct (8) --
    #[rstest]
    #[case(1)]
    #[case(2)]
    #[case(3)]
    #[case(4)]
    #[case(5)]
    #[case(6)]
    #[case(7)]
    #[case(8)]
    #[ignore = "no ManifestInfo struct projection of manifest entries"]
    fn test_manifest_info_struct_scenarios(#[case] _scenario: usize) {
        unimplemented!("ManifestInfoStruct");
    }

    // -- TestManifestListEncryption (2) --
    #[rstest]
    #[case(1)]
    #[case(2)]
    #[ignore = "no encrypted manifest list read/write"]
    fn test_manifest_list_encryption_scenarios(#[case] _scenario: usize) {
        unimplemented!("ManifestListEncryption");
    }

    // -- TestManifestCaching (5) --
    #[rstest]
    #[case(1)]
    #[case(2)]
    #[case(3)]
    #[case(4)]
    #[case(5)]
    #[ignore = "no LRU cache for manifest reads"]
    fn test_manifest_caching_scenarios(#[case] _scenario: usize) {
        unimplemented!("ManifestCaching");
    }

    // -- Avro features suite (66 cases) covering: TestAvroDataWriter (1),
    //    TestAvroDeleteWriters (3), TestAvroEnums (1),
    //    TestAvroOptionsWithNonNullDefaults (2), TestAvroFileSplit (4),
    //    TestEncryptedAvroFileSplit (4), TestAvroIterable (1),
    //    TestAvroNameMapping (8), TestBuildAvroProjection (6),
    //    TestAvroReadProjection (1), TestAvroSchemaProjection (3),
    //    TestInternalData (2), TestSingleMessageEncoding (12),
    //    TestDecoderResolver (2), TestReadProjection (14),
    //    TestReadDefaultValues (2).
    #[rstest]
    #[case(1)]
    #[case(2)]
    #[case(3)]
    #[case(4)]
    #[case(5)]
    #[case(6)]
    #[case(7)]
    #[case(8)]
    #[case(9)]
    #[case(10)]
    #[case(11)]
    #[case(12)]
    #[case(13)]
    #[case(14)]
    #[case(15)]
    #[case(16)]
    #[case(17)]
    #[case(18)]
    #[case(19)]
    #[case(20)]
    #[case(21)]
    #[case(22)]
    #[case(23)]
    #[case(24)]
    #[case(25)]
    #[case(26)]
    #[case(27)]
    #[case(28)]
    #[case(29)]
    #[case(30)]
    #[case(31)]
    #[case(32)]
    #[case(33)]
    #[case(34)]
    #[case(35)]
    #[case(36)]
    #[case(37)]
    #[case(38)]
    #[case(39)]
    #[case(40)]
    #[case(41)]
    #[case(42)]
    #[case(43)]
    #[case(44)]
    #[case(45)]
    #[case(46)]
    #[case(47)]
    #[case(48)]
    #[case(49)]
    #[case(50)]
    #[case(51)]
    #[case(52)]
    #[case(53)]
    #[case(54)]
    #[case(55)]
    #[case(56)]
    #[case(57)]
    #[case(58)]
    #[case(59)]
    #[case(60)]
    #[case(61)]
    #[case(62)]
    #[case(63)]
    #[case(64)]
    #[case(65)]
    #[case(66)]
    #[ignore = "Avro features beyond manifest read/write: data + delete writers, enums, options-with-non-null-defaults, file split, name mapping, build/read projection, schema projection, single-message encoding, decoder resolver, read projection, read default values"]
    fn test_avro_features_suite_scenarios(#[case] _scenario: usize) {
        unimplemented!("Avro features suite");
    }
}
