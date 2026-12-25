/*!
 * Defines the different [Operation]s on a [Table].
 */

use std::collections::HashSet;
use std::future::Future;
use std::pin::Pin;
use std::{collections::HashMap, sync::Arc};

use bytes::Bytes;
use futures::future;
use iceberg_rust_spec::manifest_list::{
    manifest_list_schema_v1, manifest_list_schema_v2, manifest_list_schema_v3,
    Content as ManifestListContent, ManifestListEntry,
};
use iceberg_rust_spec::snapshot::{Operation as SnapshotOperation, Snapshot};
use iceberg_rust_spec::spec::manifest::Content;
use iceberg_rust_spec::spec::table_metadata::TableMetadata;
use iceberg_rust_spec::spec::{
    manifest::{partition_value_schema, DataFile, ManifestEntry, Status},
    schema::Schema,
    snapshot::{
        generate_snapshot_id, SnapshotBuilder, SnapshotReference, SnapshotRetention, Summary,
    },
    sort::{SortOrder, DEFAULT_SORT_ORDER_ID},
};
use iceberg_rust_spec::table_metadata::FormatVersion;
use iceberg_rust_spec::util::strip_prefix;
use itertools::Either;
use object_store::{ObjectStore, ObjectStoreExt};
use smallvec::SmallVec;
use tokio::task::JoinHandle;
use tracing::{debug, instrument};

use crate::table::manifest::{FilteredManifestStats, ManifestWriter};
use crate::table::manifest_list::{ManifestListReader, ManifestListWriter};
use crate::table::transaction::append::append_summary;
use crate::{
    catalog::commit::{TableRequirement, TableUpdate},
    error::Error,
    util::{partition_struct_to_vec, Rectangle},
};

use super::append::split_datafiles;

/// The target number of datafiles per manifest is dynamic, but we don't want to go below this number.
static MIN_DATAFILES_PER_MANIFEST: usize = 4;

/// Spec snapshot summary keys for file sizes.
const ADDED_FILES_SIZE: &str = "added-files-size";
const REMOVED_FILES_SIZE: &str = "removed-files-size";
const TOTAL_FILES_SIZE: &str = "total-files-size";
/// Non-spec name for the total older versions wrote; only read as a fallback.
const LEGACY_TOTAL_FILES_SIZE: &str = "total-file-size-bytes";

#[derive(Debug, Clone)]
/// Group of writes sharing a Data Sequence Number
pub struct SequenceGroup {
    /// Delete files. These apply to insert files from previous Sequence Groups
    pub delete_files: Vec<DataFile>,
    /// Insert files
    pub data_files: Vec<DataFile>,
}

#[derive(Debug)]
///Table operations
pub enum Operation {
    /// Add a schema to the table
    AddSchema(Schema),
    /// Make an existing schema (possibly added earlier in the same transaction) the current one
    SetCurrentSchema(i32),
    /// Update spec
    SetDefaultSpec(i32),
    /// Update table properties
    UpdateProperties(Vec<(String, String)>),
    /// Set Ref
    SetSnapshotRef((String, SnapshotReference)),
    /// Remove a branch or tag; a no-op if it doesn't exist
    RemoveSnapshotRef(String),
    /// Declare a sort order and make it the default
    ReplaceSortOrder(SortOrder),
    // /// Update the table location
    // UpdateLocation,
    /// Append new files to the table
    Append {
        branch: Option<String>,
        data_files: Vec<DataFile>,
        delete_files: Vec<DataFile>,
        additional_summary: Option<HashMap<String, String>>,
    },
    /// Append new change groups to the table
    AppendSequenceGroups {
        branch: Option<String>,
        sequence_groups: Vec<SequenceGroup>,
    },
    // /// Quickly append new files to the table
    // NewFastAppend {
    //     paths: Vec<String>,
    //     partition_values: Vec<Struct>,
    // },
    // /// Replace files in the table and commit
    Replace {
        branch: Option<String>,
        files: Vec<DataFile>,
        additional_summary: Option<HashMap<String, String>>,
    },
    // /// Replace manifests files and commit
    // RewriteManifests,
    Overwrite {
        branch: Option<String>,
        data_files: Vec<DataFile>,
        files_to_overwrite: HashMap<String, Vec<String>>,
        additional_summary: Option<HashMap<String, String>>,
    }, // /// Remove or replace rows in existing data files
    // NewRowDelta,
    // /// Delete files in the table and commit
    // NewDelete,
    /// Expire snapshots in the table
    ExpireSnapshots {
        older_than: Option<i64>,
        retain_last: Option<usize>,
        _clean_orphan_files: bool,
        retain_ref_snapshots: bool,
        dry_run: bool,
    },
    // /// Manage snapshots in the table
    // ManageSnapshots,
    // /// Read and write table data and metadata files
    // IO,
}

impl Operation {
    #[instrument(
        name = "iceberg_rust::table::transaction::operation::execute",
        level = "debug",
        skip(object_store)
    )]
    pub async fn execute(
        self,
        table_metadata: &TableMetadata,
        object_store: Arc<dyn ObjectStore>,
    ) -> Result<(Option<TableRequirement>, Vec<TableUpdate>), Error> {
        if table_metadata.format_version == FormatVersion::V3
            && matches!(&self, Operation::Replace { .. })
        {
            return Err(Error::NotSupported(
                "Iceberg v3 manifest rewrites with row lineage".to_string(),
            ));
        }

        match self {
            Operation::AppendSequenceGroups {
                branch,
                sequence_groups,
            } => {
                let old_snapshot = table_metadata.current_snapshot(branch.as_deref())?;

                let manifest_list_schema = match table_metadata.format_version {
                    FormatVersion::V1 => manifest_list_schema_v1(),
                    FormatVersion::V2 => manifest_list_schema_v2(),
                    FormatVersion::V3 => manifest_list_schema_v3(),
                };

                let n_data_files = sequence_groups.iter().map(|d| d.data_files.len()).sum();
                let n_delete_files = sequence_groups.iter().map(|d| d.delete_files.len()).sum();
                if n_data_files + n_delete_files == 0 {
                    return Ok((None, vec![]));
                };

                let all_files: Vec<DataFile> = sequence_groups
                    .iter()
                    .flat_map(|d| d.delete_files.iter().chain(d.data_files.iter()))
                    .cloned()
                    .collect();
                let additional_summary = append_summary(&all_files);

                let mut manifest_list_writer = if let Some(manifest_list_bytes) =
                    prefetch_manifest_list(old_snapshot, &object_store)
                {
                    let bytes = manifest_list_bytes.await??;
                    ManifestListWriter::from_existing(
                        &bytes,
                        all_files.iter(),
                        manifest_list_schema,
                        table_metadata,
                    )?
                } else {
                    ManifestListWriter::new(all_files.iter(), manifest_list_schema, table_metadata)?
                };

                let snapshot_id = generate_snapshot_id();

                let mut dsn_offset: i64 = 0;
                for SequenceGroup {
                    data_files,
                    delete_files,
                } in sequence_groups.into_iter()
                {
                    dsn_offset += 1;
                    let n_data_files_in_group = data_files.len();
                    let n_delete_files_in_group = delete_files.len();

                    let new_datafile_iter = data_files.into_iter().map(|data_file| {
                        ManifestEntry::builder()
                            .with_format_version(table_metadata.format_version)
                            .with_status(Status::Added)
                            .with_data_file(data_file)
                            .with_sequence_number(table_metadata.last_sequence_number + dsn_offset)
                            .build()
                            .map_err(Error::from)
                    });

                    let new_deletefile_iter = delete_files.into_iter().map(|data_file| {
                        ManifestEntry::builder()
                            .with_format_version(table_metadata.format_version)
                            .with_status(Status::Added)
                            .with_data_file(data_file)
                            .with_sequence_number(table_metadata.last_sequence_number + dsn_offset)
                            .build()
                            .map_err(Error::from)
                    });

                    // Write manifest files
                    // Split manifest file if limit is exceeded
                    for (content, files, n_files) in [
                        (
                            ManifestListContent::Data,
                            Either::Left(new_datafile_iter),
                            n_data_files_in_group,
                        ),
                        (
                            ManifestListContent::Deletes,
                            Either::Right(new_deletefile_iter),
                            n_delete_files_in_group,
                        ),
                    ] {
                        if n_files != 0 {
                            manifest_list_writer
                                .append(files, snapshot_id, object_store.clone(), content)
                                .await?;
                        }
                    }
                }

                let (new_manifest_list_location, next_row_id) = manifest_list_writer
                    .finish(snapshot_id, object_store)
                    .await?;

                let snapshot_operation = match (n_data_files, n_delete_files) {
                    (0, 0) => return Ok((None, Vec::new())),
                    (_, 0) => Ok::<_, Error>(SnapshotOperation::Append),
                    (0, _) => Ok(SnapshotOperation::Delete),
                    (_, _) => Ok(SnapshotOperation::Overwrite),
                }?;

                // Compute updated snapshot summary
                // Separate data files from delete files using iterators
                let data_files_iter = all_files.iter().filter(|f| *f.content() == Content::Data);
                let delete_files_iter = all_files.iter().filter(|f| *f.content() != Content::Data);

                let mut summary_fields = update_snapshot_summary(
                    old_snapshot.map(|s| s.summary()),
                    data_files_iter,
                    delete_files_iter,
                );

                // Merge with any additional summary fields
                summary_fields.extend(additional_summary.unwrap_or_default());

                let mut snapshot_builder = SnapshotBuilder::default();
                snapshot_builder
                    .with_snapshot_id(snapshot_id)
                    .with_manifest_list(new_manifest_list_location)
                    .with_sequence_number(table_metadata.last_sequence_number + dsn_offset)
                    .with_summary(Summary {
                        operation: snapshot_operation,
                        other: summary_fields,
                    })
                    .with_schema_id(*table_metadata.current_schema()?.schema_id());
                if let Some(snapshot) = old_snapshot {
                    snapshot_builder.with_parent_snapshot_id(*snapshot.snapshot_id());
                }
                apply_v3_row_lineage(&mut snapshot_builder, table_metadata, next_row_id)?;
                let snapshot = snapshot_builder.build()?;

                Ok((
                    Some(TableRequirement::AssertRefSnapshotId {
                        r#ref: branch.clone().unwrap_or("main".to_owned()),
                        snapshot_id: old_snapshot.map(|snapshot| *snapshot.snapshot_id()),
                    }),
                    vec![
                        TableUpdate::AddSnapshot { snapshot },
                        TableUpdate::SetSnapshotRef {
                            ref_name: branch.unwrap_or("main".to_owned()),
                            snapshot_reference: SnapshotReference {
                                snapshot_id,
                                retention: SnapshotRetention::default(),
                            },
                        },
                    ],
                ))
            }
            Operation::Append {
                branch,
                data_files,
                delete_files,
                additional_summary,
            } => {
                debug!(
                    "Executing Append operation: branch={:?}, data_files={}, delete_files={}, additional_summary={:?}",
                    branch, data_files.len(), delete_files.len(), additional_summary
                );
                let old_snapshot = table_metadata.current_snapshot(branch.as_deref())?;

                let manifest_list_schema = match table_metadata.format_version {
                    FormatVersion::V1 => manifest_list_schema_v1(),
                    FormatVersion::V2 => manifest_list_schema_v2(),
                    FormatVersion::V3 => manifest_list_schema_v3(),
                };

                let n_data_files = data_files.len();
                let n_delete_files = delete_files.len();

                if n_data_files + n_delete_files == 0 {
                    return Ok((None, Vec::new()));
                }

                // Compute summary before moving data_files and delete_files
                let summary_fields = update_snapshot_summary(
                    old_snapshot.map(|s| s.summary()),
                    data_files.iter(),
                    delete_files.iter(),
                );

                let data_files_iter = delete_files.iter().chain(data_files.iter());

                let mut manifest_list_writer = if let Some(manifest_list_bytes) =
                    prefetch_manifest_list(old_snapshot, &object_store)
                {
                    let bytes = manifest_list_bytes.await??;
                    ManifestListWriter::from_existing(
                        &bytes,
                        data_files_iter,
                        manifest_list_schema,
                        table_metadata,
                    )?
                } else {
                    ManifestListWriter::new(data_files_iter, manifest_list_schema, table_metadata)?
                };

                let new_datafile_iter = data_files.into_iter().map(|data_file| {
                    ManifestEntry::builder()
                        .with_format_version(table_metadata.format_version)
                        .with_status(Status::Added)
                        .with_data_file(data_file)
                        .build()
                        .map_err(Error::from)
                });

                let new_deletefile_iter = delete_files.into_iter().map(|data_file| {
                    ManifestEntry::builder()
                        .with_format_version(table_metadata.format_version)
                        .with_status(Status::Added)
                        .with_data_file(data_file)
                        .build()
                        .map_err(Error::from)
                });

                let snapshot_id = generate_snapshot_id();

                // Write manifest files
                // Split manifest file if limit is exceeded
                #[allow(clippy::type_complexity)]
                let mut futures: Vec<
                    Pin<Box<dyn Future<Output = Result<(), Error>> + Send>>,
                > = Vec::new();
                for (content, files, n_files) in [
                    (
                        ManifestListContent::Data,
                        Either::Left(new_datafile_iter),
                        n_data_files,
                    ),
                    (
                        ManifestListContent::Deletes,
                        Either::Right(new_deletefile_iter),
                        n_delete_files,
                    ),
                ] {
                    if n_files != 0 {
                        let n_splits = manifest_list_writer.n_splits(n_files, content);

                        if n_splits == 0 {
                            let future = manifest_list_writer
                                .append_concurrently(
                                    files,
                                    snapshot_id,
                                    object_store.clone(),
                                    content,
                                )
                                .await?;
                            futures.push(Box::pin(future));
                        } else {
                            let future = manifest_list_writer
                                .append_multiple_concurrently(
                                    files,
                                    snapshot_id,
                                    n_splits,
                                    object_store.clone(),
                                    content,
                                )
                                .await?;
                            futures.push(Box::pin(future));
                        }
                    }
                }

                let manifest_future = future::try_join_all(futures);

                let (_, (new_manifest_list_location, next_row_id)) = future::try_join(
                    manifest_future,
                    manifest_list_writer.finish(snapshot_id, object_store),
                )
                .await?;

                let snapshot_operation = match (n_data_files, n_delete_files) {
                    (0, 0) => return Ok((None, Vec::new())),
                    (_, 0) => Ok::<_, Error>(SnapshotOperation::Append),
                    (0, _) => Ok(SnapshotOperation::Delete),
                    (_, _) => Ok(SnapshotOperation::Overwrite),
                }?;

                // Merge with any additional summary fields provided by the caller
                let mut summary_fields = summary_fields;
                if let Some(additional) = additional_summary {
                    summary_fields.extend(additional);
                }

                let mut snapshot_builder = SnapshotBuilder::default();
                snapshot_builder
                    .with_snapshot_id(snapshot_id)
                    .with_manifest_list(new_manifest_list_location)
                    .with_sequence_number(table_metadata.last_sequence_number + 1)
                    .with_summary(Summary {
                        operation: snapshot_operation,
                        other: summary_fields,
                    })
                    .with_schema_id(*table_metadata.current_schema()?.schema_id());
                if let Some(snapshot) = old_snapshot {
                    snapshot_builder.with_parent_snapshot_id(*snapshot.snapshot_id());
                }
                apply_v3_row_lineage(&mut snapshot_builder, table_metadata, next_row_id)?;
                let snapshot = snapshot_builder.build()?;

                Ok((
                    Some(TableRequirement::AssertRefSnapshotId {
                        r#ref: branch.clone().unwrap_or("main".to_owned()),
                        snapshot_id: old_snapshot.map(|snapshot| *snapshot.snapshot_id()),
                    }),
                    vec![
                        TableUpdate::AddSnapshot { snapshot },
                        TableUpdate::SetSnapshotRef {
                            ref_name: branch.unwrap_or("main".to_owned()),
                            snapshot_reference: SnapshotReference {
                                snapshot_id,
                                retention: SnapshotRetention::default(),
                            },
                        },
                    ],
                ))
            }
            Operation::Replace {
                branch,
                files,
                additional_summary,
            } => {
                debug!(
                    "Executing Replace operation: branch={:?}, files={}, additional_summary={:?}",
                    branch,
                    files.len(),
                    additional_summary
                );
                let partition_fields = table_metadata.current_partition_fields()?;
                let old_snapshot = table_metadata.current_snapshot(branch.as_deref())?;
                let schema = table_metadata.current_schema()?.clone();

                let partition_column_names = partition_fields
                    .iter()
                    .map(|x| x.name())
                    .collect::<SmallVec<[_; 4]>>();

                let manifest_list_schema = match table_metadata.format_version {
                    FormatVersion::V1 => manifest_list_schema_v1(),
                    FormatVersion::V2 => manifest_list_schema_v2(),
                    FormatVersion::V3 => manifest_list_schema_v3(),
                };

                let mut manifest_list_writer =
                    apache_avro::Writer::new(manifest_list_schema, Vec::new());

                let n_splits = compute_n_splits(0, files.len(), 0);

                let snapshot_id = generate_snapshot_id();
                let sequence_number = table_metadata.last_sequence_number + 1;

                let new_datafile_iter = files.iter().map(|data_file| {
                    ManifestEntry::builder()
                        .with_format_version(table_metadata.format_version)
                        .with_status(Status::Added)
                        .with_snapshot_id(snapshot_id)
                        .with_sequence_number(sequence_number)
                        .with_data_file(data_file.clone())
                        .build()
                        .map_err(Error::from)
                });

                let manifest_schema = ManifestEntry::schema(
                    &partition_value_schema(&partition_fields)?,
                    &table_metadata.format_version,
                )?;

                let snapshot_uuid = &uuid::Uuid::new_v4().to_string();
                let new_manifest_list_location = new_manifest_list_location(
                    &table_metadata.location,
                    snapshot_id,
                    0,
                    snapshot_uuid,
                );

                // Write manifest files
                // Split manifest file if limit is exceeded
                if n_splits == 0 {
                    // If manifest doesn't need to be split

                    let manifest_location =
                        new_manifest_location(&table_metadata.location, snapshot_uuid, 0);
                    let mut manifest_writer = ManifestWriter::new(
                        &manifest_location,
                        snapshot_id,
                        &manifest_schema,
                        table_metadata,
                        ManifestListContent::Data,
                    )?;

                    for manifest_entry in new_datafile_iter {
                        manifest_writer.append(manifest_entry?)?;
                    }

                    let manifest = manifest_writer.finish(object_store.clone()).await?;

                    manifest_list_writer.append_ser(manifest)?;
                } else {
                    let bounding_partition_values =
                        bounding_partition_values(files.iter(), &partition_column_names)?;

                    // Split datafiles
                    let splits = split_datafiles(
                        new_datafile_iter,
                        bounding_partition_values,
                        &partition_column_names,
                        n_splits,
                    )?;

                    for (i, entries) in splits.into_iter().enumerate() {
                        let manifest_location =
                            new_manifest_location(&table_metadata.location, snapshot_uuid, i);

                        let mut manifest_writer = ManifestWriter::new(
                            &manifest_location,
                            snapshot_id,
                            &manifest_schema,
                            table_metadata,
                            ManifestListContent::Data,
                        )?;

                        for manifest_entry in entries {
                            manifest_writer.append(manifest_entry)?;
                        }

                        let manifest = manifest_writer.finish(object_store.clone()).await?;

                        manifest_list_writer.append_ser(manifest)?;
                    }
                };

                let manifest_list_bytes = manifest_list_writer.into_inner()?;

                object_store
                    .put(
                        &strip_prefix(&new_manifest_list_location).into(),
                        manifest_list_bytes.into(),
                    )
                    .await?;

                // For Replace operation, we're replacing all data with new files
                // Compute summary for the new state (not incremental)
                // We set old_summary to None so totals equal the new files only
                let data_files_iter = files.iter().filter(|f| *f.content() == Content::Data);
                let delete_files_iter = files.iter().filter(|f| *f.content() != Content::Data);

                let mut summary_fields = update_snapshot_summary(
                    None, // No old summary - this is a full replacement
                    data_files_iter,
                    delete_files_iter,
                );

                // Merge with any additional summary fields
                if let Some(additional) = additional_summary {
                    summary_fields.extend(additional);
                }

                let mut snapshot_builder = SnapshotBuilder::default();
                snapshot_builder
                    .with_snapshot_id(snapshot_id)
                    .with_sequence_number(sequence_number)
                    .with_schema_id(*schema.schema_id())
                    .with_manifest_list(new_manifest_list_location)
                    .with_summary(Summary {
                        operation: iceberg_rust_spec::spec::snapshot::Operation::Overwrite,
                        other: summary_fields,
                    });
                let snapshot = snapshot_builder.build()?;

                Ok((
                    Some(TableRequirement::AssertRefSnapshotId {
                        r#ref: branch.clone().unwrap_or("main".to_owned()),
                        snapshot_id: old_snapshot.map(|snapshot| *snapshot.snapshot_id()),
                    }),
                    vec![
                        TableUpdate::AddSnapshot { snapshot },
                        TableUpdate::SetSnapshotRef {
                            ref_name: branch.unwrap_or("main".to_owned()),
                            snapshot_reference: SnapshotReference {
                                snapshot_id,
                                retention: SnapshotRetention::default(),
                            },
                        },
                    ],
                ))
            }
            Operation::Overwrite {
                branch,
                data_files,
                files_to_overwrite,
                additional_summary,
            } => {
                debug!(
                    "Executing Overwrite operation: branch={:?}, data_files={}, files_to_overwrite={:?}, additional_summary={:?}",
                    branch, data_files.len(), files_to_overwrite, additional_summary
                );
                // A branch that doesn't exist yet is forked from main by this commit.
                let branch_exists = branch
                    .as_deref()
                    .is_none_or(|b| table_metadata.refs.contains_key(b));
                let old_snapshot = table_metadata
                    .current_snapshot(if branch_exists {
                        branch.as_deref()
                    } else {
                        None
                    })?
                    .ok_or(Error::InvalidFormat("Snapshot to overwrite".to_owned()))?;

                let manifest_list_schema = match table_metadata.format_version {
                    FormatVersion::V1 => manifest_list_schema_v1(),
                    FormatVersion::V2 => manifest_list_schema_v2(),
                    FormatVersion::V3 => manifest_list_schema_v3(),
                };

                let n_data_files = data_files.len();

                if n_data_files == 0 && files_to_overwrite.is_empty() {
                    return Ok((None, Vec::new()));
                }

                // Compute summary before moving data_files
                let mut summary_fields = update_snapshot_summary(
                    Some(old_snapshot.summary()),
                    data_files.iter(),
                    std::iter::empty::<&DataFile>(), // No separate delete files in this operation
                );

                let data_files_iter = data_files.iter();

                let manifests_to_overwrite: HashSet<String> =
                    files_to_overwrite.keys().map(ToOwned::to_owned).collect();

                let bytes = prefetch_manifest_list(Some(old_snapshot), &object_store)
                    .unwrap()
                    .await??;

                // Validate that all manifests specified in files_to_overwrite actually exist in the current snapshot
                let current_manifests: HashMap<String, ManifestListContent> = {
                    let manifest_list_reader = ManifestListReader::new(&bytes[..], table_metadata)?;
                    manifest_list_reader
                        .map(|entry| entry.map(|e| (e.manifest_path, e.content)))
                        .collect::<Result<HashMap<_, _>, _>>()?
                };

                // Find any manifests that were requested to be overwritten but don't exist in the current snapshot
                let non_existent_manifests: Vec<String> = manifests_to_overwrite
                    .iter()
                    .filter(|path| !current_manifests.contains_key(*path))
                    .cloned()
                    .collect();

                if !non_existent_manifests.is_empty() {
                    return Err(Error::NotFound(format!(
                        "Manifests to overwrite do not exist in current snapshot: {:?}",
                        non_existent_manifests
                    )));
                }

                let non_data_manifests = manifests_to_overwrite
                    .iter()
                    .filter(|path| current_manifests.get(*path) != Some(&ManifestListContent::Data))
                    .cloned()
                    .collect::<Vec<_>>();
                if !non_data_manifests.is_empty() {
                    return Err(Error::InvalidFormat(format!(
                        "Overwrite can only target data manifests: {non_data_manifests:?}"
                    )));
                }

                let (mut manifest_list_writer, manifests_to_overwrite) = if n_data_files == 0 {
                    ManifestListWriter::from_existing_for_deletion(
                        &bytes,
                        &manifests_to_overwrite,
                        manifest_list_schema,
                        table_metadata,
                    )?
                } else {
                    ManifestListWriter::from_existing_without_overwrites(
                        &bytes,
                        data_files_iter,
                        &manifests_to_overwrite,
                        manifest_list_schema,
                        table_metadata,
                    )?
                };

                let snapshot_id = generate_snapshot_id();

                let mut filtered_stats = manifest_list_writer
                    .append_and_filter(
                        manifests_to_overwrite,
                        &files_to_overwrite,
                        object_store.clone(),
                        snapshot_id,
                    )
                    .await?;

                if n_data_files > 0 {
                    let n_splits =
                        manifest_list_writer.n_splits(n_data_files, ManifestListContent::Data);
                    let new_datafile_iter = data_files.into_iter().map(|data_file| {
                        ManifestEntry::builder()
                            .with_format_version(table_metadata.format_version)
                            .with_status(Status::Added)
                            .with_data_file(data_file)
                            .build()
                            .map_err(Error::from)
                    });
                    let files_to_filter = manifest_list_writer
                        .selected_data_manifest()
                        .and_then(|manifest| files_to_overwrite.get(&manifest.manifest_path))
                        .map(|filter_files| filter_files.iter().cloned().collect::<HashSet<_>>());

                    let selected_filter_stats = if n_splits == 0 {
                        manifest_list_writer
                            .append_filtered(
                                new_datafile_iter,
                                snapshot_id,
                                files_to_filter,
                                object_store.clone(),
                                ManifestListContent::Data,
                            )
                            .await?
                    } else {
                        manifest_list_writer
                            .append_multiple_filtered(
                                new_datafile_iter,
                                snapshot_id,
                                n_splits,
                                files_to_filter,
                                object_store.clone(),
                                ManifestListContent::Data,
                            )
                            .await?
                    };
                    if let Some(selected_filter_stats) = selected_filter_stats {
                        filtered_stats.append(selected_filter_stats);
                    }
                }

                let (new_manifest_list_location, next_row_id) = manifest_list_writer
                    .finish(snapshot_id, object_store)
                    .await?;

                let snapshot_operation = SnapshotOperation::Overwrite;

                // Merge with any additional summary fields
                if let Some(additional) = additional_summary {
                    summary_fields.extend(additional);
                }

                // Apply filtration stats
                update_snapshot_summary_by_filtered_stats(&mut summary_fields, filtered_stats);

                let mut snapshot_builder = SnapshotBuilder::default();
                snapshot_builder
                    .with_snapshot_id(snapshot_id)
                    .with_manifest_list(new_manifest_list_location)
                    .with_sequence_number(table_metadata.last_sequence_number + 1)
                    .with_summary(Summary {
                        operation: snapshot_operation,
                        other: summary_fields,
                    })
                    .with_schema_id(*table_metadata.current_schema()?.schema_id());
                snapshot_builder.with_parent_snapshot_id(*old_snapshot.snapshot_id());
                apply_v3_row_lineage(&mut snapshot_builder, table_metadata, next_row_id)?;
                let snapshot = snapshot_builder.build()?;

                Ok((
                    Some(TableRequirement::AssertRefSnapshotId {
                        r#ref: branch.clone().unwrap_or("main".to_owned()),
                        snapshot_id: branch_exists.then(|| *old_snapshot.snapshot_id()),
                    }),
                    vec![
                        TableUpdate::AddSnapshot { snapshot },
                        TableUpdate::SetSnapshotRef {
                            ref_name: branch.unwrap_or("main".to_owned()),
                            snapshot_reference: SnapshotReference {
                                snapshot_id,
                                retention: SnapshotRetention::default(),
                            },
                        },
                    ],
                ))
            }
            Operation::UpdateProperties(entries) => {
                debug!(
                    "Executing UpdateProperties operation: entries={:?}",
                    entries
                );
                Ok((
                    None,
                    vec![TableUpdate::SetProperties {
                        updates: HashMap::from_iter(entries),
                    }],
                ))
            }
            Operation::RemoveSnapshotRef(name) => {
                debug!("Executing RemoveSnapshotRef operation: name={}", name);
                match table_metadata.refs.get(&name) {
                    Some(existing) => Ok((
                        Some(TableRequirement::AssertRefSnapshotId {
                            r#ref: name.clone(),
                            snapshot_id: Some(existing.snapshot_id),
                        }),
                        vec![TableUpdate::RemoveSnapshotRef { ref_name: name }],
                    )),
                    None => Ok((None, Vec::new())),
                }
            }
            Operation::SetSnapshotRef((key, value)) => {
                debug!(
                    "Executing SetSnapshotRef operation: key={}, value={:?}",
                    key, value
                );
                Ok((
                    Some(TableRequirement::AssertRefSnapshotId {
                        r#ref: key.clone(),
                        snapshot_id: table_metadata.refs.get(&key).map(|x| x.snapshot_id),
                    }),
                    vec![TableUpdate::SetSnapshotRef {
                        ref_name: key,
                        snapshot_reference: value,
                    }],
                ))
            }
            Operation::AddSchema(schema) => {
                debug!(
                    "Executing AddSchema operation: schema_id={:?}",
                    schema.schema_id()
                );
                // The last column id never decreases (a dropped column's id must not be reused),
                // and nested ids (list elements, map keys/values) count too.
                let last_column_id =
                    Some(schema.highest_field_id().max(table_metadata.last_column_id));
                Ok((
                    None,
                    vec![TableUpdate::AddSchema {
                        schema,
                        last_column_id,
                    }],
                ))
            }
            Operation::SetCurrentSchema(schema_id) => {
                debug!(
                    "Executing SetCurrentSchema operation: schema_id={}",
                    schema_id
                );
                if !table_metadata.schemas.contains_key(&schema_id) {
                    return Err(Error::NotFound(format!(
                        "Cannot set current schema: schema {schema_id} doesn't exist"
                    )));
                }
                Ok((None, vec![TableUpdate::SetCurrentSchema { schema_id }]))
            }
            Operation::SetDefaultSpec(spec_id) => {
                debug!("Executing SetDefaultSpec operation: spec_id={}", spec_id);
                Ok((None, vec![TableUpdate::SetDefaultSpec { spec_id }]))
            }
            Operation::ReplaceSortOrder(sort_order) => {
                debug!(
                    "Executing ReplaceSortOrder operation: order_id={}",
                    sort_order.order_id
                );
                if sort_order.order_id == DEFAULT_SORT_ORDER_ID && !sort_order.fields.is_empty() {
                    return Err(Error::InvalidFormat(format!(
                        "sort order with fields uses order id {DEFAULT_SORT_ORDER_ID}, which is reserved for the unsorted order"
                    )));
                }
                let schema = table_metadata.current_schema()?;
                for field in &sort_order.fields {
                    if !schema.fields().iter().any(|f| f.id == field.source_id) {
                        return Err(Error::NotFound(format!(
                            "Sort order field references non-existent schema field ID {}",
                            field.source_id
                        )));
                    }
                }
                let sort_order_id = sort_order.order_id;
                Ok((
                    // Guard against a concurrent writer having moved the
                    // default in the meantime.
                    Some(TableRequirement::AssertDefaultSortOrderId {
                        default_sort_order_id: table_metadata.default_sort_order_id,
                    }),
                    vec![
                        TableUpdate::AddSortOrder { sort_order },
                        TableUpdate::SetDefaultSortOrder { sort_order_id },
                    ],
                ))
            }
            Operation::ExpireSnapshots {
                older_than,
                retain_last,
                _clean_orphan_files: _,
                retain_ref_snapshots,
                dry_run,
            } => {
                debug!("Executing ExpireSnapshots operation");

                // Validate parameters
                if older_than.is_none() && retain_last.is_none() {
                    return Err(Error::InvalidFormat(
                        "Must specify either older_than or retain_last for snapshot expiration"
                            .into(),
                    ));
                }

                // Get all snapshots sorted by timestamp (newest first)
                let mut all_snapshots: Vec<_> = table_metadata.snapshots.values().collect();
                all_snapshots.sort_by(|a, b| b.timestamp_ms().cmp(a.timestamp_ms()));

                // Get current snapshot ID to ensure we never expire it
                let current_snapshot_id = table_metadata.current_snapshot_id;

                // Get snapshot IDs referenced by branches/tags if we should preserve them
                let ref_snapshot_ids = if retain_ref_snapshots {
                    let mut referenced_ids = std::collections::HashSet::new();
                    for snapshot_ref in table_metadata.refs.values() {
                        referenced_ids.insert(snapshot_ref.snapshot_id);
                    }
                    referenced_ids
                } else {
                    std::collections::HashSet::new()
                };

                let mut snapshots_to_expire = Vec::new();

                // Apply retention logic
                for (index, snapshot) in all_snapshots.iter().enumerate() {
                    let snapshot_id = *snapshot.snapshot_id();
                    let mut should_retain = false;

                    // Never expire the current snapshot
                    if Some(snapshot_id) == current_snapshot_id
                        || ref_snapshot_ids.contains(&snapshot_id)
                    {
                        should_retain = true;
                    }
                    // Keep the most recent N snapshots if retain_last is specified
                    else if let Some(retain_count) = retain_last {
                        if index < retain_count {
                            should_retain = true;
                        }
                    }

                    // Apply older_than filter only if not already marked for retention
                    if !should_retain {
                        if let Some(threshold) = older_than {
                            if *snapshot.timestamp_ms() >= threshold {
                                should_retain = true;
                            }
                        }
                    }

                    if !should_retain {
                        snapshots_to_expire.push(snapshot_id);
                    }
                }

                // If dry run, return without making changes
                if dry_run {
                    debug!(
                        "Dry run: would expire {} snapshots: {:?}",
                        snapshots_to_expire.len(),
                        snapshots_to_expire
                    );
                    return Ok((None, vec![]));
                }

                // If no snapshots to expire, return early
                if snapshots_to_expire.is_empty() {
                    debug!("No snapshots to expire");
                    return Ok((None, vec![]));
                }

                debug!(
                    "Expiring {} snapshots: {:?}",
                    snapshots_to_expire.len(),
                    snapshots_to_expire
                );

                // Return the RemoveSnapshots update
                Ok((
                    None,
                    vec![TableUpdate::RemoveSnapshots {
                        snapshot_ids: snapshots_to_expire,
                    }],
                ))
            }
        }
    }
}

pub fn bounding_partition_values<'a>(
    mut iter: impl Iterator<Item = &'a DataFile>,
    partition_column_names: &SmallVec<[&str; 4]>,
) -> Result<Rectangle, Error> {
    iter.try_fold(None, |acc, x| {
        let node = partition_struct_to_vec(x.partition(), partition_column_names)?;
        let Some(mut acc) = acc else {
            return Ok::<_, Error>(Some(Rectangle::new(node.clone(), node)));
        };
        acc.expand_with_node(node);
        Ok(Some(acc))
    })?
    .ok_or(Error::NotFound("Bounding partition values".to_owned()))
}

pub(crate) fn prefetch_manifest(
    selected_manifest_opt: &Option<ManifestListEntry>,
    object_store: &Arc<dyn ObjectStore>,
) -> Option<JoinHandle<Result<Bytes, object_store::Error>>> {
    selected_manifest_opt.as_ref().map(|selected_manifest| {
        tokio::task::spawn({
            let object_store = object_store.clone();
            let path = selected_manifest.manifest_path.clone();
            async move {
                object_store
                    .get(&strip_prefix(&path).as_str().into())
                    .await?
                    .bytes()
                    .await
            }
        })
    })
}

fn apply_v3_row_lineage(
    snapshot_builder: &mut SnapshotBuilder,
    table_metadata: &TableMetadata,
    next_row_id: Option<i64>,
) -> Result<(), Error> {
    if let Some(next_row_id) = next_row_id {
        let added_rows = next_row_id
            .checked_sub(table_metadata.next_row_id)
            .ok_or_else(|| Error::InvalidFormat("next row id moved backwards".to_string()))?;
        snapshot_builder
            .with_first_row_id(table_metadata.next_row_id)
            .with_added_rows(added_rows);
    }
    Ok(())
}

fn prefetch_manifest_list(
    old_snapshot: Option<&Snapshot>,
    object_store: &Arc<dyn ObjectStore>,
) -> Option<JoinHandle<Result<Bytes, object_store::Error>>> {
    old_snapshot
        .map(|x| x.manifest_list())
        .cloned()
        .as_ref()
        .map(|old_manifest_list_location| {
            tokio::task::spawn({
                let object_store = object_store.clone();
                let old_manifest_list_location = old_manifest_list_location.clone();
                async move {
                    object_store
                        .get(&strip_prefix(&old_manifest_list_location).as_str().into())
                        .await?
                        .bytes()
                        .await
                }
            })
        })
}

/// Updates snapshot summary fields incrementally based on operation changes.
///
/// This function computes snapshot summary metrics by:
/// 1. Parsing existing totals from the old snapshot summary
/// 2. Computing deltas from the new data/delete files being added
/// 3. Adding deltas to existing totals
///
/// # Arguments
/// * `old_summary` - The summary from the parent snapshot (if it exists)
/// * `data_files` - Iterator over new data files being added in this operation
/// * `delete_files` - Iterator over new delete files being added in this operation
///
/// # Returns
/// A HashMap with updated summary fields including:
/// - `total-records`: Total record count across all data files
/// - `total-data-files`: Total number of data files
/// - `total-delete-files`: Total number of delete files
/// - `total-files-size`: Total size of all files in bytes
/// - `added-records`: Records added in this operation
/// - `added-data-files`: Data files added in this operation
/// - `added-files-size`: Size of files added in this operation
///
/// The non-spec `total-file-size-bytes` written by older versions is read when
/// `total-files-size` is absent.
pub fn update_snapshot_summary<'files>(
    old_summary: Option<&Summary>,
    data_files: impl Iterator<Item = &'files DataFile>,
    delete_files: impl Iterator<Item = &'files DataFile>,
) -> HashMap<String, String> {
    // Parse existing values from old summary
    let old_other = old_summary.map(|s| &s.other);

    let parse_i64 = |key: &str| -> i64 {
        old_other
            .and_then(|m| m.get(key))
            .and_then(|v| v.parse::<i64>().ok())
            .unwrap_or(0)
    };

    let old_total_records = parse_i64("total-records");
    let old_total_data_files = parse_i64("total-data-files");
    let old_total_delete_files = parse_i64("total-delete-files");
    let old_total_file_size = if old_other.is_some_and(|m| m.contains_key(TOTAL_FILES_SIZE)) {
        parse_i64(TOTAL_FILES_SIZE)
    } else {
        parse_i64(LEGACY_TOTAL_FILES_SIZE)
    };

    // Compute deltas from new files - we need to iterate to count and sum
    let mut added_data_files = 0i64;
    let mut added_records = 0i64;
    let mut added_data_files_size = 0i64;

    for file in data_files {
        added_data_files += 1;
        if *file.content() == Content::Data {
            added_records += file.record_count();
        }
        added_data_files_size += file.file_size_in_bytes();
    }

    let mut added_delete_files = 0i64;
    let mut added_delete_files_size = 0i64;

    for file in delete_files {
        added_delete_files += 1;
        added_delete_files_size += file.file_size_in_bytes();
    }

    let added_files_size = added_data_files_size + added_delete_files_size;

    // Compute new totals
    let total_records = old_total_records + added_records;
    let total_data_files = old_total_data_files + added_data_files;
    let total_delete_files = old_total_delete_files + added_delete_files;
    let total_file_size = old_total_file_size + added_files_size;

    // Build result map
    let mut result = HashMap::new();
    result.insert("total-records".to_string(), total_records.to_string());
    result.insert("total-data-files".to_string(), total_data_files.to_string());
    result.insert(
        "total-delete-files".to_string(),
        total_delete_files.to_string(),
    );
    result.insert(TOTAL_FILES_SIZE.to_string(), total_file_size.to_string());
    result.insert("added-records".to_string(), added_records.to_string());
    result.insert("added-data-files".to_string(), added_data_files.to_string());
    result.insert(ADDED_FILES_SIZE.to_string(), added_files_size.to_string());

    result
}

pub(crate) fn update_snapshot_summary_by_filtered_stats(
    summary: &mut HashMap<String, String>,
    stats: FilteredManifestStats,
) {
    // Seed the spec key from the legacy one if a parent snapshot only has the latter.
    if !summary.contains_key(TOTAL_FILES_SIZE) {
        if let Some(legacy) = summary.get(LEGACY_TOTAL_FILES_SIZE).cloned() {
            summary.insert(TOTAL_FILES_SIZE.to_string(), legacy);
        }
    }
    let mut subtract_from_summary = |key: &str, delta: i64, add: bool| {
        if delta == 0 {
            return;
        }
        let current = summary
            .get(key)
            .and_then(|v| v.parse::<i64>().ok())
            .unwrap_or(0);

        let updated = if add {
            current + delta
        } else {
            (current - delta).max(0)
        };
        summary.insert(key.to_string(), updated.to_string());
    };
    subtract_from_summary("total-records", stats.removed_records, false);
    subtract_from_summary("deleted-data-files", stats.removed_data_files.into(), true);
    subtract_from_summary("deleted-records", stats.removed_records, true);
    subtract_from_summary("total-data-files", stats.removed_data_files.into(), false);
    subtract_from_summary(TOTAL_FILES_SIZE, stats.removed_file_size_bytes, false);
    subtract_from_summary(REMOVED_FILES_SIZE, stats.removed_file_size_bytes, true);
}

pub(crate) fn new_manifest_location(
    table_metadata_location: &str,
    commit_uuid: &str,
    i: usize,
) -> String {
    format!("{table_metadata_location}/metadata/{commit_uuid}-m{i}.avro")
}

pub(crate) fn new_manifest_list_location(
    table_metadata_location: &str,
    snapshot_id: i64,
    attempt: i64,
    commit_uuid: &str,
) -> String {
    format!("{table_metadata_location}/metadata/snap-{snapshot_id}-{attempt}-{commit_uuid}.avro")
}

/// To achieve fast lookups of the datafiles, the manifest tree should be somewhat balanced, meaning that manifest files should contain a similar number of datafiles.
/// This means that manifest files might need to be split up when they get too large. Since the number of datafiles being added by a append operation might be really large,
/// it might even be required to split the manifest file multiple times. *n_splits* stores how many times a manifest file needs to be split to give at most *limit* datafiles per manifest.
pub fn compute_n_splits(
    existing_file_count: usize,
    new_file_count: usize,
    selected_manifest_file_count: usize,
) -> u32 {
    // We want:
    //   nb manifests per manifest list ~= nb data files per manifest
    // Since:
    //   total number of data files = nb manifests per manifest list * nb data files per manifest
    // We shall have:
    //   limit = sqrt(total number of data files)
    let limit = MIN_DATAFILES_PER_MANIFEST
        + ((existing_file_count + new_file_count) as f64).sqrt() as usize;
    let new_manifest_file_count = selected_manifest_file_count + new_file_count;
    match new_manifest_file_count / limit {
        0 => 0,
        x => x.ilog2() + 1,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file_of(content: Content, size: i64) -> DataFile {
        DataFile::builder()
            .with_content(content)
            .with_file_path("s3://bucket/f.parquet".to_string())
            .with_file_format(iceberg_rust_spec::spec::manifest::FileFormat::Parquet)
            .with_partition(iceberg_rust_spec::spec::values::Struct::from_iter(vec![]))
            .with_record_count(1)
            .with_file_size_in_bytes(size)
            .with_column_sizes(None)
            .with_value_counts(None)
            .with_null_value_counts(None)
            .with_nan_value_counts(None)
            .with_distinct_counts(None)
            .with_lower_bounds(None)
            .with_upper_bounds(None)
            .build()
            .unwrap()
    }

    #[test]
    fn test_added_files_size_counts_delete_files_and_survives_append_summary() {
        let data = file_of(Content::Data, 100);
        let delete = file_of(Content::PositionDeletes, 10);
        let mut summary =
            update_snapshot_summary(None, std::iter::once(&data), std::iter::once(&delete));
        // Merged the same way the append operation does it
        summary.extend(append_summary(&[data.clone(), delete.clone()]).unwrap());
        assert_eq!(summary[ADDED_FILES_SIZE], "110");
        assert_eq!(summary[TOTAL_FILES_SIZE], "110");
        assert_eq!(summary["added-data-files"], "1");

        // The summary survives a serde roundtrip with the spec keys
        let snapshot_summary = Summary {
            operation: SnapshotOperation::Append,
            other: summary,
        };
        let json = serde_json::to_string(&snapshot_summary).unwrap();
        let parsed: Summary = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, snapshot_summary);
        assert_eq!(parsed.other[TOTAL_FILES_SIZE], "110");
    }

    #[test]
    fn test_summary_emits_spec_size_keys_and_reads_legacy() {
        let old = Summary {
            operation: SnapshotOperation::Append,
            other: HashMap::from([(LEGACY_TOTAL_FILES_SIZE.to_string(), "100".to_string())]),
        };
        let summary = update_snapshot_summary(Some(&old), std::iter::empty(), std::iter::empty());
        assert_eq!(summary[TOTAL_FILES_SIZE], "100");
        assert!(!summary.contains_key(LEGACY_TOTAL_FILES_SIZE));
        assert_eq!(summary[ADDED_FILES_SIZE], "0");
    }

    #[test]
    fn test_filtered_stats_update_spec_size_key() {
        let mut summary = HashMap::from([(LEGACY_TOTAL_FILES_SIZE.to_string(), "100".to_string())]);
        let stats = FilteredManifestStats {
            removed_file_size_bytes: 30,
            ..Default::default()
        };
        update_snapshot_summary_by_filtered_stats(&mut summary, stats);
        assert_eq!(summary[TOTAL_FILES_SIZE], "70");
        assert_eq!(summary[REMOVED_FILES_SIZE], "30");
    }
    use crate::table::manifest::ManifestReader;
    use futures::{executor::block_on, TryStreamExt};
    use iceberg_rust_spec::manifest::FileFormat;
    use iceberg_rust_spec::partition::{PartitionField, PartitionSpec, Transform};
    use iceberg_rust_spec::spec::schema::SchemaBuilder;
    use iceberg_rust_spec::spec::table_metadata::TableMetadataBuilder;
    use iceberg_rust_spec::spec::types::{PrimitiveType, StructField, Type};
    use iceberg_rust_spec::values::{Struct, Value};
    use object_store::memory::InMemory;

    fn sample_metadata(
        snapshot_defs: &[(i64, i64)],
        current_snapshot: Option<i64>,
        refs: &[(&str, i64)],
    ) -> TableMetadata {
        let schema = SchemaBuilder::default()
            .with_schema_id(0)
            .with_struct_field(StructField {
                id: 1,
                name: "id".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Long),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .build()
            .unwrap();

        let snapshots = snapshot_defs
            .iter()
            .enumerate()
            .map(|(idx, (snapshot_id, timestamp))| {
                let snapshot = SnapshotBuilder::default()
                    .with_snapshot_id(*snapshot_id)
                    .with_sequence_number((idx + 1) as i64)
                    .with_timestamp_ms(*timestamp)
                    .with_manifest_list(format!("manifest-{snapshot_id}.avro"))
                    .with_summary(Summary {
                        operation: SnapshotOperation::Append,
                        other: HashMap::new(),
                    })
                    .with_schema_id(0)
                    .build()
                    .unwrap();
                (*snapshot_id, snapshot)
            })
            .collect::<HashMap<_, _>>();

        let refs = refs
            .iter()
            .map(|(name, snapshot_id)| {
                (
                    (*name).to_string(),
                    SnapshotReference {
                        snapshot_id: *snapshot_id,
                        retention: SnapshotRetention::default(),
                    },
                )
            })
            .collect::<HashMap<_, _>>();

        TableMetadataBuilder::default()
            .location("s3://tests/table".to_owned())
            .current_schema_id(0)
            .schemas(HashMap::from_iter(vec![(0, schema)]))
            .snapshots(snapshots)
            .current_snapshot_id(current_snapshot)
            .last_sequence_number(snapshot_defs.len() as i64)
            .refs(refs)
            .build()
            .unwrap()
    }

    fn execute_operation(
        metadata: &TableMetadata,
        older_than: Option<i64>,
        retain_last: Option<usize>,
        retain_refs: bool,
        dry_run: bool,
    ) -> Result<Vec<TableUpdate>, Error> {
        let op = Operation::ExpireSnapshots {
            older_than,
            retain_last,
            _clean_orphan_files: false,
            retain_ref_snapshots: retain_refs,
            dry_run,
        };
        let store = Arc::new(InMemory::new());
        block_on(op.execute(metadata, store)).map(|(_, updates)| updates)
    }

    fn collect_snapshot_ids(updates: &[TableUpdate]) -> Vec<i64> {
        updates
            .iter()
            .flat_map(|update| match update {
                TableUpdate::RemoveSnapshots { snapshot_ids } => snapshot_ids.clone(),
                _ => Vec::new(),
            })
            .collect()
    }

    fn data_file(path: &str, rows: i64) -> DataFile {
        data_file_with_first_row_id(path, rows, None)
    }

    fn data_file_with_first_row_id(path: &str, rows: i64, first_row_id: Option<i64>) -> DataFile {
        DataFile::builder()
            .with_content(Content::Data)
            .with_file_path(path.to_string())
            .with_file_format(FileFormat::Parquet)
            .with_partition(Struct::from_iter(Vec::<(String, Option<Value>)>::new()))
            .with_record_count(rows)
            .with_file_size_in_bytes(100)
            .with_column_sizes(None)
            .with_value_counts(None)
            .with_null_value_counts(None)
            .with_nan_value_counts(None)
            .with_distinct_counts(None)
            .with_lower_bounds(None)
            .with_upper_bounds(None)
            .with_first_row_id(first_row_id)
            .build()
            .unwrap()
    }

    fn partitioned_data_file(path: &str, rows: i64, partition: i64) -> DataFile {
        partitioned_value_data_file(path, rows, Value::LongInt(partition))
    }

    fn partitioned_int_data_file(path: &str, rows: i64, partition: i32) -> DataFile {
        partitioned_value_data_file(path, rows, Value::Int(partition))
    }

    fn partitioned_value_data_file(path: &str, rows: i64, partition: Value) -> DataFile {
        DataFile::builder()
            .with_content(Content::Data)
            .with_file_path(path.to_string())
            .with_file_format(FileFormat::Parquet)
            .with_partition(Struct::from_iter(vec![(
                "id_partition".to_string(),
                Some(partition),
            )]))
            .with_record_count(rows)
            .with_file_size_in_bytes(100)
            .with_column_sizes(None)
            .with_value_counts(None)
            .with_null_value_counts(None)
            .with_nan_value_counts(None)
            .with_distinct_counts(None)
            .with_lower_bounds(None)
            .with_upper_bounds(None)
            .build()
            .unwrap()
    }

    fn partitioned_value_data_file_with_bounds(
        path: &str,
        rows: i64,
        partition: Value,
    ) -> DataFile {
        DataFile::builder()
            .with_content(Content::Data)
            .with_file_path(path.to_string())
            .with_file_format(FileFormat::Parquet)
            .with_partition(Struct::from_iter(vec![(
                "id_partition".to_string(),
                Some(partition.clone()),
            )]))
            .with_record_count(rows)
            .with_file_size_in_bytes(100)
            .with_column_sizes(None)
            .with_value_counts(None)
            .with_null_value_counts(None)
            .with_nan_value_counts(None)
            .with_distinct_counts(None)
            .with_lower_bounds(Some(HashMap::from([(1, partition.clone())])))
            .with_upper_bounds(Some(HashMap::from([(1, partition)])))
            .build()
            .unwrap()
    }

    async fn current_manifest_path_for_file(
        metadata: &TableMetadata,
        store: &Arc<InMemory>,
        file_path: &str,
    ) -> String {
        let snapshot = metadata.current_snapshot(None).unwrap().unwrap();
        let manifest_list = store
            .get(&strip_prefix(snapshot.manifest_list()).into())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let manifests = ManifestListReader::new(&manifest_list[..], metadata)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        for manifest in manifests {
            let bytes = store
                .get(&strip_prefix(&manifest.manifest_path).into())
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            if ManifestReader::new(&bytes[..]).unwrap().any(|entry| {
                entry.is_ok_and(|entry| {
                    *entry.status() != Status::Deleted && entry.data_file().file_path() == file_path
                })
            }) {
                return manifest.manifest_path;
            }
        }
        panic!("live file {file_path} is not present in the current snapshot");
    }

    fn position_delete_file(path: &str, rows: i64) -> DataFile {
        DataFile::builder()
            .with_content(Content::PositionDeletes)
            .with_file_path(path.to_string())
            .with_file_format(FileFormat::Parquet)
            .with_partition(Struct::from_iter(Vec::<(String, Option<Value>)>::new()))
            .with_record_count(rows)
            .with_file_size_in_bytes(100)
            .with_column_sizes(None)
            .with_value_counts(None)
            .with_null_value_counts(None)
            .with_nan_value_counts(None)
            .with_distinct_counts(None)
            .with_lower_bounds(None)
            .with_upper_bounds(None)
            .build()
            .unwrap()
    }

    // A staging branch is forked from main by its first overwrite, main stays where it is until the
    // branch is promoted, and removing the branch afterwards leaves main with the promoted head.
    #[tokio::test]
    async fn overwrite_forks_a_new_branch_from_main_and_the_branch_can_be_removed() {
        let mut metadata = sample_metadata(&[], None, &[]);
        let store = Arc::new(InMemory::new());
        let old_path = "s3://tests/table/data/a.parquet";
        let append = Operation::Append {
            branch: None,
            data_files: vec![data_file(old_path, 1)],
            delete_files: Vec::new(),
            additional_summary: None,
        };
        let (_, updates) = append.execute(&metadata, store.clone()).await.unwrap();
        crate::catalog::commit::apply_table_updates(&mut metadata, updates).unwrap();
        let main_head = *metadata
            .current_snapshot(None)
            .unwrap()
            .unwrap()
            .snapshot_id();
        let manifest_list = store
            .get(
                &strip_prefix(
                    metadata
                        .current_snapshot(None)
                        .unwrap()
                        .unwrap()
                        .manifest_list(),
                )
                .into(),
            )
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let manifest = ManifestListReader::new(&manifest_list[..], &metadata)
            .unwrap()
            .next()
            .unwrap()
            .unwrap();

        let overwrite = Operation::Overwrite {
            branch: Some("staging".to_string()),
            data_files: vec![data_file("s3://tests/table/data/b.parquet", 1)],
            files_to_overwrite: HashMap::from([(
                manifest.manifest_path,
                vec![old_path.to_string()],
            )]),
            additional_summary: None,
        };
        let (requirement, updates) = overwrite.execute(&metadata, store.clone()).await.unwrap();
        assert!(matches!(
            requirement,
            Some(TableRequirement::AssertRefSnapshotId { r#ref, snapshot_id: None }) if r#ref == "staging"
        ));
        crate::catalog::commit::apply_table_updates(&mut metadata, updates).unwrap();
        let branch_head = metadata.current_snapshot(Some("staging")).unwrap().unwrap();
        assert_eq!(*branch_head.parent_snapshot_id(), Some(main_head));
        assert_eq!(
            *metadata
                .current_snapshot(None)
                .unwrap()
                .unwrap()
                .snapshot_id(),
            main_head
        );

        // Removing the branch drops the ref only; a missing ref is a no-op
        let (requirement, updates) = Operation::RemoveSnapshotRef("staging".to_string())
            .execute(&metadata, store.clone())
            .await
            .unwrap();
        assert!(requirement.is_some());
        crate::catalog::commit::apply_table_updates(&mut metadata, updates).unwrap();
        assert!(!metadata.refs.contains_key("staging"));
        let (requirement, updates) = Operation::RemoveSnapshotRef("staging".to_string())
            .execute(&metadata, store)
            .await
            .unwrap();
        assert!(requirement.is_none() && updates.is_empty());
    }

    // The first commit of a table can go to a branch, which leaves main without a snapshot.
    #[tokio::test]
    async fn main_can_be_unborn_while_a_branch_has_snapshots() {
        let mut metadata = sample_metadata(&[], None, &[]);
        let store = Arc::new(InMemory::new());
        let append = Operation::Append {
            branch: Some("staging".to_string()),
            data_files: vec![data_file("s3://tests/table/data/a.parquet", 1)],
            delete_files: Vec::new(),
            additional_summary: None,
        };
        let (_, updates) = append.execute(&metadata, store).await.unwrap();
        crate::catalog::commit::apply_table_updates(&mut metadata, updates).unwrap();
        assert!(metadata
            .current_snapshot(Some("staging"))
            .unwrap()
            .is_some());
        assert!(metadata.current_snapshot(None).unwrap().is_none());
    }

    #[tokio::test]
    async fn appends_record_actual_manifest_lengths() {
        let mut metadata = sample_metadata(&[], None, &[]);
        let store = Arc::new(InMemory::new());
        for i in 0..2 {
            let path = format!("s3://tests/table/data/{i}.parquet");
            let append = Operation::Append {
                branch: None,
                data_files: vec![data_file(&path, 1)],
                delete_files: Vec::new(),
                additional_summary: None,
            };
            let (_, updates) = append.execute(&metadata, store.clone()).await.unwrap();
            crate::catalog::commit::apply_table_updates(&mut metadata, updates).unwrap();
        }
        let snapshot = metadata.current_snapshot(None).unwrap().unwrap();
        let list = store
            .get(&strip_prefix(snapshot.manifest_list()).into())
            .await;
        let list = list.unwrap().bytes().await.unwrap();
        for entry in ManifestListReader::new(&list[..], &metadata).unwrap() {
            let entry = entry.unwrap();
            let actual = store.head(&strip_prefix(&entry.manifest_path).into()).await;
            assert_eq!(entry.manifest_length, actual.unwrap().size as i64);
        }
    }

    #[tokio::test]
    async fn v3_appends_assign_contiguous_row_ranges() {
        let mut metadata = sample_metadata(&[], None, &[]);
        metadata.format_version = FormatVersion::V3;
        metadata.next_row_id = 10;
        let store = Arc::new(InMemory::new());

        let first = Operation::Append {
            branch: None,
            data_files: vec![data_file("s3://tests/table/data/first.parquet", 5)],
            delete_files: Vec::new(),
            additional_summary: None,
        };
        let (_, first_updates) = first.execute(&metadata, store.clone()).await.unwrap();
        let first_snapshot = first_updates
            .iter()
            .find_map(|update| match update {
                TableUpdate::AddSnapshot { snapshot } => Some(snapshot),
                _ => None,
            })
            .unwrap();
        assert_eq!(*first_snapshot.first_row_id(), Some(10));
        assert_eq!(*first_snapshot.added_rows(), Some(5));
        crate::catalog::commit::apply_table_updates(&mut metadata, first_updates).unwrap();
        assert_eq!(metadata.next_row_id, 15);

        let second = Operation::Append {
            branch: None,
            data_files: vec![data_file("s3://tests/table/data/second.parquet", 7)],
            delete_files: Vec::new(),
            additional_summary: None,
        };
        let (_, second_updates) = second.execute(&metadata, store.clone()).await.unwrap();
        let second_snapshot = second_updates
            .iter()
            .find_map(|update| match update {
                TableUpdate::AddSnapshot { snapshot } => Some(snapshot),
                _ => None,
            })
            .unwrap();
        assert_eq!(*second_snapshot.first_row_id(), Some(15));
        assert_eq!(*second_snapshot.added_rows(), Some(7));

        let manifest_list_bytes = store
            .get(&strip_prefix(second_snapshot.manifest_list()).into())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let entries = ManifestListReader::new(&manifest_list_bytes[..], &metadata)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        // The recorded length must match the actual manifest file, including the rewritten one.
        for entry in &entries {
            let meta = store
                .head(&strip_prefix(&entry.manifest_path).into())
                .await
                .unwrap();
            assert_eq!(entry.manifest_length, meta.size as i64);
        }
        let mut first_row_ids = entries.iter().map(|e| e.first_row_id).collect::<Vec<_>>();
        first_row_ids.sort();
        assert_eq!(first_row_ids, vec![Some(10), Some(15)]);

        crate::catalog::commit::apply_table_updates(&mut metadata, second_updates).unwrap();
        assert_eq!(metadata.next_row_id, 22);
    }

    #[tokio::test]
    async fn v3_overwrite_preserves_existing_row_ids_and_reserves_a_new_range() {
        let mut metadata = sample_metadata(&[], None, &[]);
        metadata.format_version = FormatVersion::V3;
        metadata.next_row_id = 10;
        let store = Arc::new(InMemory::new());
        let old_path = "s3://tests/table/data/old.parquet";

        let append = Operation::Append {
            branch: None,
            data_files: vec![data_file(old_path, 5)],
            delete_files: Vec::new(),
            additional_summary: None,
        };
        let (_, append_updates) = append.execute(&metadata, store.clone()).await.unwrap();
        crate::catalog::commit::apply_table_updates(&mut metadata, append_updates).unwrap();
        assert_eq!(metadata.next_row_id, 15);

        let current_snapshot = metadata.current_snapshot(None).unwrap().unwrap();
        let manifest_list_bytes = store
            .get(&strip_prefix(current_snapshot.manifest_list()).into())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let original_manifest = ManifestListReader::new(&manifest_list_bytes[..], &metadata)
            .unwrap()
            .next()
            .unwrap()
            .unwrap();

        let replacement =
            data_file_with_first_row_id("s3://tests/table/data/replacement.parquet", 5, Some(10));
        let overwrite = Operation::Overwrite {
            branch: None,
            data_files: vec![replacement],
            files_to_overwrite: HashMap::from([(
                original_manifest.manifest_path.clone(),
                vec![old_path.to_string()],
            )]),
            additional_summary: None,
        };
        let (_, overwrite_updates) = overwrite.execute(&metadata, store.clone()).await.unwrap();
        let overwrite_snapshot = overwrite_updates
            .iter()
            .find_map(|update| match update {
                TableUpdate::AddSnapshot { snapshot } => Some(snapshot),
                _ => None,
            })
            .unwrap();

        assert_eq!(*overwrite_snapshot.first_row_id(), Some(15));
        assert_eq!(*overwrite_snapshot.added_rows(), Some(5));

        let manifest_list_bytes = store
            .get(&strip_prefix(overwrite_snapshot.manifest_list()).into())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let manifests = ManifestListReader::new(&manifest_list_bytes[..], &metadata)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let mut lineage_by_path = HashMap::new();
        for manifest in manifests {
            let bytes = store
                .get(&strip_prefix(&manifest.manifest_path).into())
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            for entry in ManifestReader::new(&bytes[..]).unwrap() {
                let entry = entry.unwrap();
                lineage_by_path.insert(
                    entry.data_file().file_path().clone(),
                    (
                        *entry.data_file().first_row_id(),
                        *entry.status(),
                        *entry.snapshot_id(),
                    ),
                );
            }
        }
        assert_eq!(
            lineage_by_path.get(old_path),
            Some(&(
                Some(10),
                Status::Deleted,
                Some(*overwrite_snapshot.snapshot_id())
            ))
        );
        let replacement = lineage_by_path
            .get("s3://tests/table/data/replacement.parquet")
            .unwrap();
        assert_eq!(replacement.0, Some(10));
        assert_eq!(replacement.1, Status::Added);

        crate::catalog::commit::apply_table_updates(&mut metadata, overwrite_updates).unwrap();
        assert_eq!(metadata.next_row_id, 20);
    }

    #[tokio::test]
    async fn v3_partial_overwrite_preserves_source_spec_and_counts_deletes_once() {
        let mut metadata = sample_metadata(&[], None, &[]);
        metadata.format_version = FormatVersion::V3;
        metadata.next_row_id = 10;
        metadata.partition_specs.insert(
            1,
            PartitionSpec::builder()
                .with_spec_id(1)
                .with_partition_field(PartitionField::new(
                    1,
                    1000,
                    "id_partition",
                    Transform::Identity,
                ))
                .build()
                .unwrap(),
        );
        metadata.default_spec_id = 1;
        let store = Arc::new(InMemory::new());
        let removed_path = "s3://tests/table/data/removed.parquet";
        let surviving_path = "s3://tests/table/data/surviving.parquet";

        let append = Operation::Append {
            branch: None,
            data_files: vec![
                partitioned_data_file(removed_path, 3, 7),
                partitioned_data_file(surviving_path, 4, 7),
            ],
            delete_files: Vec::new(),
            additional_summary: None,
        };
        let (_, append_updates) = append.execute(&metadata, store.clone()).await.unwrap();
        crate::catalog::commit::apply_table_updates(&mut metadata, append_updates).unwrap();
        assert_eq!(metadata.next_row_id, 17);

        let old_snapshot = metadata.current_snapshot(None).unwrap().unwrap();
        let old_manifest_list = store
            .get(&strip_prefix(old_snapshot.manifest_list()).into())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let old_manifest = ManifestListReader::new(&old_manifest_list[..], &metadata)
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        assert_eq!(old_manifest.partition_spec_id, 1);

        // Evolve both schema and writer default. The current schema no longer contains the
        // source column for spec 1, so rewriting the old manifest must resolve its historical
        // snapshot schema rather than binding the spec to the current schema.
        let evolved_schema = SchemaBuilder::default()
            .with_schema_id(1)
            .with_struct_field(StructField {
                id: 2,
                name: "new_id".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Long),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .build()
            .unwrap();
        metadata.schemas.insert(1, evolved_schema);
        metadata.current_schema_id = 1;
        metadata.default_spec_id = 0;
        let overwrite = Operation::Overwrite {
            branch: None,
            data_files: vec![data_file("s3://tests/table/data/replacement.parquet", 2)],
            files_to_overwrite: HashMap::from([(
                old_manifest.manifest_path,
                vec![removed_path.to_string()],
            )]),
            additional_summary: None,
        };
        let (_, overwrite_updates) = overwrite.execute(&metadata, store.clone()).await.unwrap();
        let overwrite_snapshot = overwrite_updates
            .iter()
            .find_map(|update| match update {
                TableUpdate::AddSnapshot { snapshot } => Some(snapshot),
                _ => None,
            })
            .unwrap();
        assert_eq!(*overwrite_snapshot.first_row_id(), Some(17));
        assert_eq!(*overwrite_snapshot.added_rows(), Some(2));
        assert_eq!(
            overwrite_snapshot
                .summary()
                .other
                .get("deleted-data-files")
                .map(String::as_str),
            Some("1")
        );
        assert_eq!(
            overwrite_snapshot
                .summary()
                .other
                .get("deleted-records")
                .map(String::as_str),
            Some("3")
        );
        assert_eq!(
            overwrite_snapshot
                .summary()
                .other
                .get("total-data-files")
                .map(String::as_str),
            Some("2")
        );

        let manifest_list = store
            .get(&strip_prefix(overwrite_snapshot.manifest_list()).into())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let manifests = ManifestListReader::new(&manifest_list[..], &metadata)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let rewritten = manifests
            .iter()
            .find(|manifest| manifest.partition_spec_id == 1)
            .expect("rewritten manifest keeps its source partition spec");
        assert_eq!(rewritten.existing_files_count, Some(1));
        assert_eq!(rewritten.existing_rows_count, Some(4));
        assert_eq!(rewritten.deleted_files_count, Some(1));
        assert_eq!(rewritten.deleted_rows_count, Some(3));

        let rewritten_bytes = store
            .get(&strip_prefix(&rewritten.manifest_path).into())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let entries = ManifestReader::new(&rewritten_bytes[..])
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let removed = entries
            .iter()
            .find(|entry| entry.data_file().file_path() == removed_path)
            .unwrap();
        assert_eq!(*removed.status(), Status::Deleted);
        assert_eq!(
            *removed.snapshot_id(),
            Some(*overwrite_snapshot.snapshot_id())
        );
        let surviving = entries
            .iter()
            .find(|entry| entry.data_file().file_path() == surviving_path)
            .unwrap();
        assert_eq!(*surviving.status(), Status::Existing);
        assert_eq!(
            surviving.data_file().partition().get("id_partition"),
            Some(&Some(Value::LongInt(7)))
        );
    }

    #[tokio::test]
    async fn v2_overwrite_writes_replacement_to_current_partition_spec() {
        let mut metadata = sample_metadata(&[], None, &[]);
        metadata.partition_specs.insert(
            1,
            PartitionSpec::builder()
                .with_spec_id(1)
                .with_partition_field(PartitionField::new(
                    1,
                    1000,
                    "id_partition",
                    Transform::Identity,
                ))
                .build()
                .unwrap(),
        );
        metadata.default_spec_id = 1;
        let store = Arc::new(InMemory::new());
        let old_path = "s3://tests/table/data/old-spec.parquet";

        let append = Operation::Append {
            branch: None,
            data_files: vec![partitioned_data_file(old_path, 3, 7)],
            delete_files: Vec::new(),
            additional_summary: None,
        };
        let (_, updates) = append.execute(&metadata, store.clone()).await.unwrap();
        crate::catalog::commit::apply_table_updates(&mut metadata, updates).unwrap();
        let old_snapshot = metadata.current_snapshot(None).unwrap().unwrap();
        let old_manifest_list = store
            .get(&strip_prefix(old_snapshot.manifest_list()).into())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let old_manifest = ManifestListReader::new(&old_manifest_list[..], &metadata)
            .unwrap()
            .next()
            .unwrap()
            .unwrap();

        metadata.default_spec_id = 0;
        let replacement_path = "s3://tests/table/data/current-spec.parquet";
        let overwrite = Operation::Overwrite {
            branch: None,
            data_files: vec![data_file(replacement_path, 3)],
            files_to_overwrite: HashMap::from([(
                old_manifest.manifest_path,
                vec![old_path.to_string()],
            )]),
            additional_summary: None,
        };
        let (_, updates) = overwrite.execute(&metadata, store.clone()).await.unwrap();
        let snapshot = updates
            .iter()
            .find_map(|update| match update {
                TableUpdate::AddSnapshot { snapshot } => Some(snapshot),
                _ => None,
            })
            .unwrap();
        let manifest_list = store
            .get(&strip_prefix(snapshot.manifest_list()).into())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let manifests = ManifestListReader::new(&manifest_list[..], &metadata)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert!(
            manifests
                .iter()
                .any(|manifest| manifest.partition_spec_id == 0),
            "replacement data must use the current partition spec"
        );
        assert!(
            manifests
                .iter()
                .any(|manifest| manifest.partition_spec_id == 1),
            "rewritten historical entries must retain their source partition spec"
        );

        let replacement_manifest = manifests
            .iter()
            .find(|manifest| manifest.partition_spec_id == 0)
            .unwrap();
        let bytes = store
            .get(&strip_prefix(&replacement_manifest.manifest_path).into())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert!(ManifestReader::new(&bytes[..]).unwrap().any(|entry| {
            entry.is_ok_and(|entry| entry.data_file().file_path() == replacement_path)
        }));
    }

    #[tokio::test]
    async fn v2_append_preserves_manifest_from_historical_partition_spec() {
        let mut metadata = sample_metadata(&[], None, &[]);
        metadata.partition_specs.insert(
            1,
            PartitionSpec::builder()
                .with_spec_id(1)
                .with_partition_field(PartitionField::new(
                    1,
                    1000,
                    "id_partition",
                    Transform::Identity,
                ))
                .build()
                .unwrap(),
        );
        metadata.default_spec_id = 1;
        let store = Arc::new(InMemory::new());
        let historical_path = "s3://tests/table/data/historical-spec.parquet";
        let current_path = "s3://tests/table/data/current-spec.parquet";

        let append = Operation::Append {
            branch: None,
            data_files: vec![partitioned_data_file(historical_path, 3, 7)],
            delete_files: Vec::new(),
            additional_summary: None,
        };
        let (_, updates) = append.execute(&metadata, store.clone()).await.unwrap();
        crate::catalog::commit::apply_table_updates(&mut metadata, updates).unwrap();
        let historical_manifest_path = {
            let snapshot = metadata.current_snapshot(None).unwrap().unwrap();
            let manifest_list = store
                .get(&strip_prefix(snapshot.manifest_list()).into())
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            ManifestListReader::new(&manifest_list[..], &metadata)
                .unwrap()
                .next()
                .unwrap()
                .unwrap()
                .manifest_path
        };

        metadata.default_spec_id = 0;
        let append = Operation::Append {
            branch: None,
            data_files: vec![data_file(current_path, 5)],
            delete_files: Vec::new(),
            additional_summary: None,
        };
        let (_, updates) = append.execute(&metadata, store.clone()).await.unwrap();
        let snapshot = updates
            .iter()
            .find_map(|update| match update {
                TableUpdate::AddSnapshot { snapshot } => Some(snapshot),
                _ => None,
            })
            .unwrap();
        let manifest_list = store
            .get(&strip_prefix(snapshot.manifest_list()).into())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let manifests = ManifestListReader::new(&manifest_list[..], &metadata)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();

        assert_eq!(manifests.len(), 2);
        assert!(manifests.iter().any(|manifest| {
            manifest.partition_spec_id == 1 && manifest.manifest_path == historical_manifest_path
        }));
        assert!(manifests
            .iter()
            .any(|manifest| manifest.partition_spec_id == 0));
        let mut paths = crate::table::datafiles(store, &manifests, None, (None, None))
            .await
            .unwrap()
            .map_ok(|(_, entry)| entry.data_file().file_path().clone())
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        paths.sort();
        assert_eq!(
            paths,
            vec![current_path.to_string(), historical_path.to_string()]
        );
    }

    #[tokio::test]
    async fn v2_append_preserves_manifest_from_historical_partition_schema() {
        let mut metadata = sample_metadata(&[], None, &[]);
        let int_schema = SchemaBuilder::default()
            .with_schema_id(0)
            .with_struct_field(StructField {
                id: 1,
                name: "id".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Int),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .build()
            .unwrap();
        metadata.schemas.insert(0, int_schema);
        metadata.partition_specs.insert(
            1,
            PartitionSpec::builder()
                .with_spec_id(1)
                .with_partition_field(PartitionField::new(
                    1,
                    1000,
                    "id_partition",
                    Transform::Identity,
                ))
                .build()
                .unwrap(),
        );
        metadata.default_spec_id = 1;
        let store = Arc::new(InMemory::new());
        let historical_path = "s3://tests/table/data/int-partition.parquet";
        let current_path = "s3://tests/table/data/long-partition.parquet";

        let append = Operation::Append {
            branch: None,
            data_files: vec![partitioned_int_data_file(historical_path, 3, 7)],
            delete_files: Vec::new(),
            additional_summary: None,
        };
        let (_, updates) = append.execute(&metadata, store.clone()).await.unwrap();
        crate::catalog::commit::apply_table_updates(&mut metadata, updates).unwrap();
        let historical_manifest_path = {
            let snapshot = metadata.current_snapshot(None).unwrap().unwrap();
            let manifest_list = store
                .get(&strip_prefix(snapshot.manifest_list()).into())
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            ManifestListReader::new(&manifest_list[..], &metadata)
                .unwrap()
                .next()
                .unwrap()
                .unwrap()
                .manifest_path
        };

        // Legacy V1/V2 snapshots may omit schema-id. Treat that as unknown rather than
        // assuming the manifest was written with the current schema.
        let snapshot_without_schema = {
            let snapshot = metadata.current_snapshot(None).unwrap().unwrap();
            SnapshotBuilder::default()
                .with_snapshot_id(*snapshot.snapshot_id())
                .with_sequence_number(*snapshot.sequence_number())
                .with_timestamp_ms(*snapshot.timestamp_ms())
                .with_manifest_list(snapshot.manifest_list().clone())
                .with_summary(snapshot.summary().clone())
                .build()
                .unwrap()
        };
        metadata.snapshots.insert(
            *snapshot_without_schema.snapshot_id(),
            snapshot_without_schema,
        );

        let long_schema = SchemaBuilder::default()
            .with_schema_id(1)
            .with_struct_field(StructField {
                id: 1,
                name: "id".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Long),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .build()
            .unwrap();
        metadata.schemas.insert(1, long_schema);
        metadata.current_schema_id = 1;
        let append = Operation::Append {
            branch: None,
            data_files: vec![partitioned_data_file(current_path, 5, 8)],
            delete_files: Vec::new(),
            additional_summary: None,
        };
        let (_, updates) = append.execute(&metadata, store.clone()).await.unwrap();
        let snapshot = updates
            .iter()
            .find_map(|update| match update {
                TableUpdate::AddSnapshot { snapshot } => Some(snapshot),
                _ => None,
            })
            .unwrap();
        let manifest_list = store
            .get(&strip_prefix(snapshot.manifest_list()).into())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let manifests = ManifestListReader::new(&manifest_list[..], &metadata)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();

        assert_eq!(manifests.len(), 2);
        assert!(manifests
            .iter()
            .any(|manifest| manifest.manifest_path == historical_manifest_path));
        let partition_bounds = manifests
            .iter()
            .filter_map(|manifest| {
                manifest
                    .partitions
                    .as_ref()
                    .and_then(|partitions| partitions.first())
                    .and_then(|summary| summary.lower_bound.as_ref())
            })
            .collect::<Vec<_>>();
        assert!(partition_bounds.contains(&&Value::LongInt(7)));
        assert!(partition_bounds.contains(&&Value::LongInt(8)));
        let mut paths = crate::table::datafiles(store, &manifests, None, (None, None))
            .await
            .unwrap()
            .map_ok(|(_, entry)| entry.data_file().file_path().clone())
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        paths.sort();
        assert_eq!(
            paths,
            vec![historical_path.to_string(), current_path.to_string()]
        );
    }

    #[tokio::test]
    async fn rewritten_manifest_bounds_follow_partition_type_promotion() {
        let mut metadata = sample_metadata(&[], None, &[]);
        let int_schema = SchemaBuilder::default()
            .with_schema_id(0)
            .with_struct_field(StructField {
                id: 1,
                name: "id".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Int),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .build()
            .unwrap();
        metadata.schemas.insert(0, int_schema);
        metadata.partition_specs.insert(
            1,
            PartitionSpec::builder()
                .with_spec_id(1)
                .with_partition_field(PartitionField::new(
                    1,
                    1000,
                    "id_partition",
                    Transform::Identity,
                ))
                .build()
                .unwrap(),
        );
        metadata.default_spec_id = 1;
        let store = Arc::new(InMemory::new());
        let old_path = "s3://tests/table/data/int-partition.parquet";
        let append = Operation::Append {
            branch: None,
            data_files: vec![partitioned_int_data_file(old_path, 3, 7)],
            delete_files: Vec::new(),
            additional_summary: None,
        };
        let (_, updates) = append.execute(&metadata, store.clone()).await.unwrap();
        crate::catalog::commit::apply_table_updates(&mut metadata, updates).unwrap();
        let old_snapshot = metadata.current_snapshot(None).unwrap().unwrap();
        let old_manifest_list = store
            .get(&strip_prefix(old_snapshot.manifest_list()).into())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let old_manifest = ManifestListReader::new(&old_manifest_list[..], &metadata)
            .unwrap()
            .next()
            .unwrap()
            .unwrap();

        let long_schema = SchemaBuilder::default()
            .with_schema_id(1)
            .with_struct_field(StructField {
                id: 1,
                name: "id".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Long),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .build()
            .unwrap();
        metadata.schemas.insert(1, long_schema);
        metadata.current_schema_id = 1;

        let overwrite = Operation::Overwrite {
            branch: None,
            data_files: vec![partitioned_data_file(
                "s3://tests/table/data/long-partition.parquet",
                3,
                8,
            )],
            files_to_overwrite: HashMap::from([(
                old_manifest.manifest_path,
                vec![old_path.to_string()],
            )]),
            additional_summary: None,
        };
        let (_, updates) = overwrite.execute(&metadata, store.clone()).await.unwrap();
        let snapshot = updates
            .iter()
            .find_map(|update| match update {
                TableUpdate::AddSnapshot { snapshot } => Some(snapshot),
                _ => None,
            })
            .unwrap();
        let manifest_list = store
            .get(&strip_prefix(snapshot.manifest_list()).into())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let manifests = ManifestListReader::new(&manifest_list[..], &metadata)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(manifests.len(), 2);
        assert!(manifests.iter().all(|manifest| {
            manifest
                .partitions
                .as_ref()
                .and_then(|partitions| partitions.first())
                .and_then(|summary| summary.lower_bound.as_ref())
                .is_some_and(|bound| matches!(bound, Value::LongInt(7 | 8)))
        }));
    }

    #[tokio::test]
    async fn promoted_partition_survives_partial_overwrite_append_and_second_overwrite() {
        let mut metadata = sample_metadata(&[], None, &[]);
        let float_schema = SchemaBuilder::default()
            .with_schema_id(0)
            .with_struct_field(StructField {
                id: 1,
                name: "id".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Float),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .build()
            .unwrap();
        metadata.schemas.insert(0, float_schema);
        metadata.partition_specs.insert(
            1,
            PartitionSpec::builder()
                .with_spec_id(1)
                .with_partition_field(PartitionField::new(
                    1,
                    1000,
                    "id_partition",
                    Transform::Identity,
                ))
                .build()
                .unwrap(),
        );
        metadata.default_spec_id = 1;
        let store = Arc::new(InMemory::new());
        let old_path = "s3://tests/table/data/old-float.parquet";
        let survivor_path = "s3://tests/table/data/survivor-float.parquet";
        let float_value = |value: f32| {
            Value::try_from_bytes(&value.to_le_bytes(), &Type::Primitive(PrimitiveType::Float))
                .unwrap()
        };
        let double_value = |value: f64| {
            Value::try_from_bytes(
                &value.to_le_bytes(),
                &Type::Primitive(PrimitiveType::Double),
            )
            .unwrap()
        };

        let append = Operation::Append {
            branch: None,
            data_files: vec![
                partitioned_value_data_file_with_bounds(old_path, 3, float_value(1.25)),
                partitioned_value_data_file_with_bounds(survivor_path, 4, float_value(2.5)),
            ],
            delete_files: Vec::new(),
            additional_summary: None,
        };
        let (_, updates) = append.execute(&metadata, store.clone()).await.unwrap();
        crate::catalog::commit::apply_table_updates(&mut metadata, updates).unwrap();
        let original_manifest = current_manifest_path_for_file(&metadata, &store, old_path).await;

        let double_schema = SchemaBuilder::default()
            .with_schema_id(1)
            .with_struct_field(StructField {
                id: 1,
                name: "id".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Double),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .build()
            .unwrap();
        metadata.schemas.insert(1, double_schema);
        metadata.current_schema_id = 1;
        let replacement_path = "s3://tests/table/data/replacement-old.parquet";
        let overwrite = Operation::Overwrite {
            branch: None,
            data_files: vec![partitioned_value_data_file_with_bounds(
                replacement_path,
                3,
                double_value(3.5),
            )],
            files_to_overwrite: HashMap::from([(original_manifest, vec![old_path.to_string()])]),
            additional_summary: None,
        };
        let (_, updates) = overwrite.execute(&metadata, store.clone()).await.unwrap();
        crate::catalog::commit::apply_table_updates(&mut metadata, updates).unwrap();

        let rewritten_manifest =
            current_manifest_path_for_file(&metadata, &store, survivor_path).await;
        let rewritten_bytes = store
            .get(&strip_prefix(&rewritten_manifest).into())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let survivor = ManifestReader::new(&rewritten_bytes[..])
            .unwrap()
            .find_map(|entry| {
                entry.ok().filter(|entry| {
                    *entry.status() != Status::Deleted
                        && entry.data_file().file_path() == survivor_path
                })
            })
            .unwrap();
        assert!(matches!(
            survivor.data_file().partition().get("id_partition"),
            Some(Some(Value::Double(value))) if value.0 == 2.5
        ));
        assert!(matches!(
            survivor
                .data_file()
                .lower_bounds()
                .as_ref()
                .and_then(|bounds| bounds.get(&1)),
            Some(Value::Double(value)) if value.0 == 2.5
        ));
        assert!(matches!(
            survivor
                .data_file()
                .upper_bounds()
                .as_ref()
                .and_then(|bounds| bounds.get(&1)),
            Some(Value::Double(value)) if value.0 == 2.5
        ));

        let appended_path = "s3://tests/table/data/appended-after-rewrite.parquet";
        let append = Operation::Append {
            branch: None,
            data_files: vec![partitioned_value_data_file_with_bounds(
                appended_path,
                5,
                double_value(4.5),
            )],
            delete_files: Vec::new(),
            additional_summary: None,
        };
        let (_, updates) = append.execute(&metadata, store.clone()).await.unwrap();
        crate::catalog::commit::apply_table_updates(&mut metadata, updates).unwrap();

        let survivor_manifest =
            current_manifest_path_for_file(&metadata, &store, survivor_path).await;
        let second_replacement_path = "s3://tests/table/data/replacement-survivor.parquet";
        let overwrite = Operation::Overwrite {
            branch: None,
            data_files: vec![partitioned_value_data_file_with_bounds(
                second_replacement_path,
                4,
                double_value(5.5),
            )],
            files_to_overwrite: HashMap::from([(
                survivor_manifest,
                vec![survivor_path.to_string()],
            )]),
            additional_summary: None,
        };
        let (_, updates) = overwrite.execute(&metadata, store.clone()).await.unwrap();
        crate::catalog::commit::apply_table_updates(&mut metadata, updates).unwrap();

        let snapshot = metadata.current_snapshot(None).unwrap().unwrap();
        let manifest_list = store
            .get(&strip_prefix(snapshot.manifest_list()).into())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let manifests = ManifestListReader::new(&manifest_list[..], &metadata)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let mut paths = crate::table::datafiles(store, &manifests, None, (None, None))
            .await
            .unwrap()
            .map_ok(|(_, entry)| entry.data_file().file_path().clone())
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        paths.sort();
        assert_eq!(
            paths,
            vec![
                appended_path.to_string(),
                replacement_path.to_string(),
                second_replacement_path.to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn first_snapshot_requires_the_target_ref_to_remain_absent() {
        let metadata = sample_metadata(&[], None, &[]);
        let operation = Operation::Append {
            branch: None,
            data_files: vec![data_file("s3://tests/table/data/first.parquet", 1)],
            delete_files: Vec::new(),
            additional_summary: None,
        };
        let (requirement, _) = operation
            .execute(&metadata, Arc::new(InMemory::new()))
            .await
            .unwrap();
        assert_eq!(
            requirement,
            Some(TableRequirement::AssertRefSnapshotId {
                r#ref: "main".to_string(),
                snapshot_id: None,
            })
        );
        assert!(crate::catalog::commit::check_table_requirements(
            std::slice::from_ref(requirement.as_ref().unwrap()),
            &metadata,
        ));

        let mut concurrently_committed = metadata;
        concurrently_committed.refs.insert(
            "main".to_string(),
            SnapshotReference {
                snapshot_id: 42,
                retention: SnapshotRetention::default(),
            },
        );
        assert!(!crate::catalog::commit::check_table_requirements(
            std::slice::from_ref(requirement.as_ref().unwrap()),
            &concurrently_committed,
        ));
    }

    #[tokio::test]
    async fn overwrite_rejects_missing_and_already_deleted_data_files() {
        let mut metadata = sample_metadata(&[], None, &[]);
        let store = Arc::new(InMemory::new());
        let old_path = "s3://tests/table/data/old.parquet";
        let append = Operation::Append {
            branch: None,
            data_files: vec![data_file(old_path, 2)],
            delete_files: Vec::new(),
            additional_summary: None,
        };
        let (_, updates) = append.execute(&metadata, store.clone()).await.unwrap();
        crate::catalog::commit::apply_table_updates(&mut metadata, updates).unwrap();
        let snapshot = metadata.current_snapshot(None).unwrap().unwrap();
        let manifest_list = store
            .get(&strip_prefix(snapshot.manifest_list()).into())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let manifest = ManifestListReader::new(&manifest_list[..], &metadata)
            .unwrap()
            .next()
            .unwrap()
            .unwrap();

        let missing = Operation::Overwrite {
            branch: None,
            data_files: Vec::new(),
            files_to_overwrite: HashMap::from([(
                manifest.manifest_path.clone(),
                vec!["s3://tests/table/data/missing.parquet".to_string()],
            )]),
            additional_summary: None,
        }
        .execute(&metadata, store.clone())
        .await
        .unwrap_err();
        assert!(matches!(missing, Error::NotFound(message) if message.contains("missing.parquet")));

        let overwrite = Operation::Overwrite {
            branch: None,
            data_files: vec![data_file("s3://tests/table/data/replacement.parquet", 2)],
            files_to_overwrite: HashMap::from([(
                manifest.manifest_path,
                vec![old_path.to_string()],
            )]),
            additional_summary: None,
        };
        let (_, updates) = overwrite.execute(&metadata, store.clone()).await.unwrap();
        crate::catalog::commit::apply_table_updates(&mut metadata, updates).unwrap();

        let snapshot = metadata.current_snapshot(None).unwrap().unwrap();
        let manifest_list = store
            .get(&strip_prefix(snapshot.manifest_list()).into())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let manifests = ManifestListReader::new(&manifest_list[..], &metadata)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let manifest_with_deleted_entry = manifests
            .into_iter()
            .find(|manifest| manifest.deleted_files_count.unwrap_or(0) > 0)
            .unwrap();
        assert_eq!(
            manifest_with_deleted_entry.min_sequence_number,
            *snapshot.sequence_number()
        );
        let already_deleted = Operation::Overwrite {
            branch: None,
            data_files: Vec::new(),
            files_to_overwrite: HashMap::from([(
                manifest_with_deleted_entry.manifest_path,
                vec![old_path.to_string()],
            )]),
            additional_summary: None,
        }
        .execute(&metadata, store)
        .await
        .unwrap_err();
        assert!(
            matches!(already_deleted, Error::NotFound(message) if message.contains("old.parquet"))
        );
    }

    #[tokio::test]
    async fn split_overwrite_rejects_missing_and_already_deleted_data_files() {
        let mut metadata = sample_metadata(&[], None, &[]);
        let store = Arc::new(InMemory::new());
        let old_path = "s3://tests/table/data/split-old.parquet";
        let append = Operation::Append {
            branch: None,
            data_files: vec![data_file(old_path, 2)],
            delete_files: Vec::new(),
            additional_summary: None,
        };
        let (_, updates) = append.execute(&metadata, store.clone()).await.unwrap();
        crate::catalog::commit::apply_table_updates(&mut metadata, updates).unwrap();
        let snapshot = metadata.current_snapshot(None).unwrap().unwrap();
        let manifest_list = store
            .get(&strip_prefix(snapshot.manifest_list()).into())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let manifest = ManifestListReader::new(&manifest_list[..], &metadata)
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let replacements = (0..20)
            .map(|index| data_file(&format!("s3://tests/table/data/new-{index}.parquet"), 1))
            .collect::<Vec<_>>();
        let missing = Operation::Overwrite {
            branch: None,
            data_files: replacements.clone(),
            files_to_overwrite: HashMap::from([(
                manifest.manifest_path.clone(),
                vec!["s3://tests/table/data/split-missing.parquet".to_string()],
            )]),
            additional_summary: None,
        }
        .execute(&metadata, store.clone())
        .await
        .unwrap_err();
        assert!(
            matches!(missing, Error::NotFound(message) if message.contains("split-missing.parquet"))
        );

        let overwrite = Operation::Overwrite {
            branch: None,
            data_files: replacements,
            files_to_overwrite: HashMap::from([(
                manifest.manifest_path,
                vec![old_path.to_string()],
            )]),
            additional_summary: None,
        };
        let (_, updates) = overwrite.execute(&metadata, store.clone()).await.unwrap();
        crate::catalog::commit::apply_table_updates(&mut metadata, updates).unwrap();
        let snapshot = metadata.current_snapshot(None).unwrap().unwrap();
        let manifest_list = store
            .get(&strip_prefix(snapshot.manifest_list()).into())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let manifests = ManifestListReader::new(&manifest_list[..], &metadata)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let manifest_with_deleted_entry = manifests
            .into_iter()
            .find(|manifest| manifest.deleted_files_count.unwrap_or(0) > 0)
            .unwrap();
        assert_eq!(
            manifest_with_deleted_entry.min_sequence_number,
            *snapshot.sequence_number()
        );
        let already_deleted = Operation::Overwrite {
            branch: None,
            data_files: (20..40)
                .map(|index| data_file(&format!("s3://tests/table/data/new-{index}.parquet"), 1))
                .collect(),
            files_to_overwrite: HashMap::from([(
                manifest_with_deleted_entry.manifest_path,
                vec![old_path.to_string()],
            )]),
            additional_summary: None,
        }
        .execute(&metadata, store)
        .await
        .unwrap_err();
        assert!(
            matches!(already_deleted, Error::NotFound(message) if message.contains("split-old.parquet"))
        );
    }

    #[tokio::test]
    async fn append_after_overwrite_does_not_resurrect_deleted_files() {
        let mut metadata = sample_metadata(&[], None, &[]);
        let store = Arc::new(InMemory::new());
        let old_path = "s3://tests/table/data/a.parquet";
        let replacement_path = "s3://tests/table/data/b.parquet";
        let appended_path = "s3://tests/table/data/c.parquet";

        let append = Operation::Append {
            branch: None,
            data_files: vec![data_file(old_path, 1)],
            delete_files: Vec::new(),
            additional_summary: None,
        };
        let (_, updates) = append.execute(&metadata, store.clone()).await.unwrap();
        crate::catalog::commit::apply_table_updates(&mut metadata, updates).unwrap();
        let snapshot = metadata.current_snapshot(None).unwrap().unwrap();
        let manifest_list = store
            .get(&strip_prefix(snapshot.manifest_list()).into())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let manifest = ManifestListReader::new(&manifest_list[..], &metadata)
            .unwrap()
            .next()
            .unwrap()
            .unwrap();

        let overwrite = Operation::Overwrite {
            branch: None,
            data_files: vec![data_file(replacement_path, 1)],
            files_to_overwrite: HashMap::from([(
                manifest.manifest_path,
                vec![old_path.to_string()],
            )]),
            additional_summary: None,
        };
        let (_, updates) = overwrite.execute(&metadata, store.clone()).await.unwrap();
        crate::catalog::commit::apply_table_updates(&mut metadata, updates).unwrap();
        let overwrite_snapshot_id = *metadata
            .current_snapshot(None)
            .unwrap()
            .unwrap()
            .snapshot_id();

        let append = Operation::Append {
            branch: None,
            data_files: vec![data_file(appended_path, 1)],
            delete_files: Vec::new(),
            additional_summary: None,
        };
        let (_, updates) = append.execute(&metadata, store.clone()).await.unwrap();
        crate::catalog::commit::apply_table_updates(&mut metadata, updates).unwrap();

        let snapshot = metadata.current_snapshot(None).unwrap().unwrap();
        let append_snapshot_id = *snapshot.snapshot_id();
        let manifest_list = store
            .get(&strip_prefix(snapshot.manifest_list()).into())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let manifests = ManifestListReader::new(&manifest_list[..], &metadata)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let mut statuses = HashMap::new();
        for manifest in &manifests {
            let bytes = store
                .get(&strip_prefix(&manifest.manifest_path).into())
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            let entries = ManifestReader::new(&bytes[..])
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            let counts = entries.iter().fold([0_i32; 3], |mut counts, entry| {
                let index = match *entry.status() {
                    Status::Added => 0,
                    Status::Existing => 1,
                    Status::Deleted => 2,
                };
                counts[index] += 1;
                counts
            });
            assert_eq!(manifest.added_files_count, Some(counts[0]));
            assert_eq!(manifest.existing_files_count, Some(counts[1]));
            assert_eq!(manifest.deleted_files_count, Some(counts[2]));
            if entries
                .iter()
                .any(|entry| entry.data_file().file_path() == appended_path)
            {
                assert_eq!(manifest.added_snapshot_id, append_snapshot_id);
            }
            for entry in entries {
                statuses.insert(
                    entry.data_file().file_path().clone(),
                    (*entry.status(), *entry.snapshot_id()),
                );
            }
        }
        assert_eq!(
            statuses.get(old_path),
            Some(&(Status::Deleted, Some(overwrite_snapshot_id)))
        );

        let mut live_files = crate::table::datafiles(store, &manifests, None, (None, None))
            .await
            .unwrap()
            .map_ok(|(_, entry)| (entry.data_file().file_path().clone(), *entry.snapshot_id()))
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        live_files.sort_unstable();
        assert_eq!(
            live_files,
            vec![
                (replacement_path.to_string(), Some(overwrite_snapshot_id)),
                (appended_path.to_string(), Some(append_snapshot_id)),
            ]
        );
    }

    #[tokio::test]
    async fn overwrite_rejects_delete_manifests() {
        let mut metadata = sample_metadata(&[], None, &[]);
        let store = Arc::new(InMemory::new());
        let delete_path = "s3://tests/table/data/position-delete.parquet";
        let append = Operation::Append {
            branch: None,
            data_files: Vec::new(),
            delete_files: vec![position_delete_file(delete_path, 1)],
            additional_summary: None,
        };
        let (_, updates) = append.execute(&metadata, store.clone()).await.unwrap();
        crate::catalog::commit::apply_table_updates(&mut metadata, updates).unwrap();
        let snapshot = metadata.current_snapshot(None).unwrap().unwrap();
        let manifest_list = store
            .get(&strip_prefix(snapshot.manifest_list()).into())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let delete_manifest = ManifestListReader::new(&manifest_list[..], &metadata)
            .unwrap()
            .find_map(|manifest| {
                manifest
                    .ok()
                    .filter(|manifest| manifest.content == ManifestListContent::Deletes)
            })
            .unwrap();
        let error = Operation::Overwrite {
            branch: None,
            data_files: Vec::new(),
            files_to_overwrite: HashMap::from([(
                delete_manifest.manifest_path,
                vec![delete_path.to_string()],
            )]),
            additional_summary: None,
        }
        .execute(&metadata, store)
        .await
        .unwrap_err();
        assert!(
            matches!(error, Error::InvalidFormat(message) if message.contains("data manifests"))
        );
    }

    #[tokio::test]
    async fn overwrite_rejects_delete_files_as_replacement_data() {
        let mut metadata = sample_metadata(&[], None, &[]);
        let store = Arc::new(InMemory::new());
        let append = Operation::Append {
            branch: None,
            data_files: vec![data_file("s3://tests/table/data/original.parquet", 1)],
            delete_files: Vec::new(),
            additional_summary: None,
        };
        let (_, updates) = append.execute(&metadata, store.clone()).await.unwrap();
        crate::catalog::commit::apply_table_updates(&mut metadata, updates).unwrap();

        let error = Operation::Overwrite {
            branch: None,
            data_files: vec![position_delete_file(
                "s3://tests/table/data/position-delete.parquet",
                1,
            )],
            files_to_overwrite: HashMap::new(),
            additional_summary: None,
        }
        .execute(&metadata, store)
        .await
        .unwrap_err();

        assert!(
            matches!(error, Error::InvalidFormat(message) if message.contains("manifest content"))
        );
    }

    #[tokio::test]
    async fn v3_append_then_overwrite_uses_staged_row_id_state() {
        let mut metadata = sample_metadata(&[], None, &[]);
        metadata.format_version = FormatVersion::V3;
        metadata.next_row_id = 10;
        let store = Arc::new(InMemory::new());
        let old_path = "s3://tests/table/data/old.parquet";

        let initial_append = Operation::Append {
            branch: None,
            data_files: vec![data_file(old_path, 5)],
            delete_files: Vec::new(),
            additional_summary: None,
        };
        let (_, initial_updates) = initial_append
            .execute(&metadata, store.clone())
            .await
            .unwrap();
        crate::catalog::commit::apply_table_updates(&mut metadata, initial_updates).unwrap();

        let old_snapshot = metadata.current_snapshot(None).unwrap().unwrap();
        let old_manifest_list = store
            .get(&strip_prefix(old_snapshot.manifest_list()).into())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let old_manifest = ManifestListReader::new(&old_manifest_list[..], &metadata)
            .unwrap()
            .next()
            .unwrap()
            .unwrap();

        // TableTransaction applies these updates to staged metadata before executing overwrite.
        let transaction_append = Operation::Append {
            branch: None,
            data_files: vec![data_file("s3://tests/table/data/appended.parquet", 2)],
            delete_files: Vec::new(),
            additional_summary: None,
        };
        let (_, append_updates) = transaction_append
            .execute(&metadata, store.clone())
            .await
            .unwrap();
        let append_snapshot = append_updates
            .iter()
            .find_map(|update| match update {
                TableUpdate::AddSnapshot { snapshot } => Some(snapshot),
                _ => None,
            })
            .unwrap();
        assert_eq!(*append_snapshot.first_row_id(), Some(15));
        assert_eq!(*append_snapshot.added_rows(), Some(2));

        let mut staged_metadata = metadata.clone();
        crate::catalog::commit::apply_table_updates(&mut staged_metadata, append_updates).unwrap();
        let overwrite = Operation::Overwrite {
            branch: None,
            data_files: vec![data_file("s3://tests/table/data/replacement.parquet", 3)],
            files_to_overwrite: HashMap::from([(
                old_manifest.manifest_path,
                vec![old_path.to_string()],
            )]),
            additional_summary: None,
        };
        let (_, overwrite_updates) = overwrite
            .execute(&staged_metadata, store.clone())
            .await
            .unwrap();
        let overwrite_snapshot = overwrite_updates
            .iter()
            .find_map(|update| match update {
                TableUpdate::AddSnapshot { snapshot } => Some(snapshot),
                _ => None,
            })
            .unwrap();
        assert_eq!(*overwrite_snapshot.first_row_id(), Some(17));
        assert_eq!(*overwrite_snapshot.added_rows(), Some(3));

        crate::catalog::commit::apply_table_updates(&mut staged_metadata, overwrite_updates)
            .unwrap();
        assert_eq!(staged_metadata.next_row_id, 20);
    }

    #[tokio::test]
    async fn v3_append_assigns_row_ids_to_pre_upgrade_manifests() {
        let mut metadata = sample_metadata(&[], None, &[]);
        let store = Arc::new(InMemory::new());

        let legacy_append = Operation::Append {
            branch: None,
            data_files: vec![data_file("s3://tests/table/data/legacy.parquet", 3)],
            delete_files: Vec::new(),
            additional_summary: None,
        };
        let (_, legacy_updates) = legacy_append
            .execute(&metadata, store.clone())
            .await
            .unwrap();
        crate::catalog::commit::apply_table_updates(&mut metadata, legacy_updates).unwrap();

        metadata.format_version = FormatVersion::V3;
        metadata.next_row_id = 0;
        let v3_append = Operation::Append {
            branch: None,
            data_files: vec![data_file("s3://tests/table/data/v3.parquet", 5)],
            delete_files: Vec::new(),
            additional_summary: None,
        };
        let (_, v3_updates) = v3_append.execute(&metadata, store.clone()).await.unwrap();
        let snapshot = v3_updates
            .iter()
            .find_map(|update| match update {
                TableUpdate::AddSnapshot { snapshot } => Some(snapshot),
                _ => None,
            })
            .unwrap();

        assert_eq!(*snapshot.first_row_id(), Some(0));
        assert_eq!(*snapshot.added_rows(), Some(8));

        let manifest_list_bytes = store
            .get(&strip_prefix(snapshot.manifest_list()).into())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let manifests = ManifestListReader::new(&manifest_list_bytes[..], &metadata)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let mut first_row_ids = manifests
            .iter()
            .map(|manifest| manifest.first_row_id)
            .collect::<Vec<_>>();
        first_row_ids.sort();
        assert_eq!(first_row_ids, vec![Some(0), Some(3)]);

        let mut file_row_ids =
            crate::table::datafiles(store.clone(), &manifests, None, (None, None))
                .await
                .unwrap()
                .map_ok(|(_, entry)| {
                    (
                        entry.data_file().file_path().clone(),
                        *entry.data_file().first_row_id(),
                    )
                })
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
        file_row_ids.sort();
        assert_eq!(
            file_row_ids,
            vec![
                ("s3://tests/table/data/legacy.parquet".to_string(), Some(0)),
                ("s3://tests/table/data/v3.parquet".to_string(), Some(3)),
            ]
        );

        crate::catalog::commit::apply_table_updates(&mut metadata, v3_updates).unwrap();
        assert_eq!(metadata.next_row_id, 8);
    }

    #[test]
    fn v3_commit_accepts_forward_row_id_gaps_but_rejects_overlap() {
        let mut metadata = sample_metadata(&[], None, &[]);
        metadata.format_version = FormatVersion::V3;
        metadata.next_row_id = 10;

        let gap_snapshot = SnapshotBuilder::default()
            .with_snapshot_id(1)
            .with_sequence_number(1)
            .with_timestamp_ms(1)
            .with_manifest_list("s3://tests/table/metadata/gap.avro".to_string())
            .with_summary(Summary::default())
            .with_first_row_id(15)
            .with_added_rows(3)
            .build()
            .unwrap();
        crate::catalog::commit::apply_table_updates(
            &mut metadata,
            vec![TableUpdate::AddSnapshot {
                snapshot: gap_snapshot,
            }],
        )
        .unwrap();
        assert_eq!(metadata.next_row_id, 18);

        let overlapping_snapshot = SnapshotBuilder::default()
            .with_snapshot_id(2)
            .with_sequence_number(2)
            .with_timestamp_ms(2)
            .with_manifest_list("s3://tests/table/metadata/overlap.avro".to_string())
            .with_summary(Summary::default())
            .with_first_row_id(17)
            .with_added_rows(1)
            .build()
            .unwrap();
        let result = crate::catalog::commit::apply_table_updates(
            &mut metadata,
            vec![TableUpdate::AddSnapshot {
                snapshot: overlapping_snapshot,
            }],
        );
        assert!(matches!(result, Err(Error::InvalidFormat(_))));
        assert_eq!(metadata.next_row_id, 18);
    }

    #[tokio::test]
    async fn v3_replace_manifest_rewrites_remain_rejected() {
        let mut metadata = sample_metadata(&[], None, &[]);
        metadata.format_version = FormatVersion::V3;
        let operation = Operation::Replace {
            branch: None,
            files: Vec::new(),
            additional_summary: None,
        };

        let result = operation
            .execute(&metadata, Arc::new(InMemory::new()))
            .await;
        assert!(matches!(result, Err(Error::NotSupported(_))));
    }

    #[test]
    fn snapshot_expiration_requires_policy() {
        let metadata = sample_metadata(&[(1, 1_000)], Some(1), &[]);
        let result = execute_operation(&metadata, None, None, true, false);
        assert!(matches!(result, Err(Error::InvalidFormat(_))));
    }

    #[test]
    fn snapshot_expiration_applies_time_and_count_filters() {
        let metadata = sample_metadata(
            &[(1, 1_000), (2, 2_000), (3, 3_000), (4, 4_000)],
            Some(4),
            &[],
        );
        let updates = execute_operation(&metadata, Some(2_500), Some(2), true, false).unwrap();
        let mut expired = collect_snapshot_ids(&updates);
        expired.sort();
        assert_eq!(expired, vec![1, 2]);
    }

    #[test]
    fn snapshot_expiration_preserves_current_and_refs() {
        let metadata = sample_metadata(
            &[(10, 1_000), (20, 2_000), (30, 3_000)],
            Some(30),
            &[("branch", 20)],
        );
        let updates = execute_operation(&metadata, Some(1_500), None, true, false).unwrap();
        // Snapshot 10 is the only candidate because 20 is referenced and 30 is current.
        assert_eq!(collect_snapshot_ids(&updates), vec![10]);
    }

    #[test]
    fn snapshot_expiration_supports_dry_run() {
        let metadata = sample_metadata(&[(1, 1_000), (2, 900)], Some(1), &[]);
        let updates = execute_operation(&metadata, Some(950), None, true, true).unwrap();
        assert!(updates.is_empty());
    }
}
