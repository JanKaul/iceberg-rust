/*!
 * Tableprovider to use iceberg table with datafusion.
*/

mod dv_exec;

use async_trait::async_trait;
use chrono::DateTime;
use datafusion::arrow::array::RecordBatch;
use datafusion::config::ConfigField;
use datafusion::datasource::file_format::write::demux::FileMetadata;
use datafusion::datasource::table_schema::TableSchema;
use datafusion::execution::RecordBatchStream;
use datafusion_expr::{dml::InsertOp, utils::conjunction, JoinType};
use derive_builder::Builder;
use futures::stream;
use futures::{StreamExt, TryStreamExt};
use iceberg_rust::arrow::partition::partition_record_batch;
use iceberg_rust::arrow::write::{generate_file_path, generate_partition_path};
use iceberg_rust::file_format::parquet::{
    parquet_to_datafile, ICEBERG_ESTIMATE_INT64_DISTINCT_COUNT_META_KEY,
};
use iceberg_rust::object_store::Bucket;
use iceberg_rust::spec::partition::BoundPartitionField;
use iceberg_rust::spec::table_metadata::{
    self, TableMetadata, WRITE_METADATA_METRICS_DISTINCT_COUNTS_ENABLED,
    WRITE_OBJECT_STORAGE_ENABLED,
};
use itertools::Itertools;
use lru::LruCache;
use object_store::path::Path;
use object_store::ObjectMeta;
use object_store::ObjectStoreExt;
use std::collections::BTreeMap;
use std::sync::atomic::AtomicU64;
use std::thread::available_parallelism;
use std::{
    collections::{HashMap, HashSet},
    fmt,
    ops::Deref,
    sync::{Arc, RwLock},
};
use tokio::sync::mpsc::{self};
use tracing::{instrument, Instrument};

use crate::field_id_adapter::field_id_expr_adapter;
use crate::statistics::statistics_from_datafiles;
use crate::{
    error::Error as DataFusionIcebergError,
    pruning_statistics::{transform_predicate, PruneDataFiles, PruneManifests},
    statistics::manifest_statistics,
};
use datafusion::arrow::compute::SortOptions;
use datafusion::common::{NullEquality, Statistics};
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::parquet::arrow::RowNumber;
use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::ColumnStatistics;
use datafusion::{
    arrow::datatypes::{DataType, Field, Schema as ArrowSchema, SchemaBuilder, SchemaRef},
    catalog::Session,
    common::{not_impl_err, plan_err, runtime::SpawnedTask, DataFusionError, SchemaExt},
    config::TableParquetOptions,
    datasource::{
        file_format::{
            parquet::{ParquetFormat, ParquetSink},
            write::demux::DemuxedStreamReceiver,
            FileFormat,
        },
        listing::PartitionedFile,
        object_store::ObjectStoreUrl,
        physical_plan::{
            parquet::source::ParquetSource, FileGroup, FileOutputMode, FileScanConfigBuilder,
            FileSink, FileSinkConfig,
        },
        sink::{DataSink, DataSinkExec},
        TableProvider, ViewTable,
    },
    execution::{context::SessionState, TaskContext},
    logical_expr::{
        physical_planning_context::PhysicalPlanningContext, TableProviderFilterPushDown, TableType,
    },
    physical_expr::create_physical_expr,
    physical_optimizer::pruning::PruningPredicateBuilder,
    physical_plan::{
        expressions::Column,
        joins::{HashJoinExec, PartitionMode},
        metrics::MetricsSet,
        projection::ProjectionExec,
        union::UnionExec,
        DisplayAs, DisplayFormatType, ExecutionPlan, PhysicalExpr, SendableRecordBatchStream,
    },
    prelude::Expr,
    scalar::ScalarValue,
    sql::parser::DFParserBuilder,
};
use iceberg_rust::spec::{
    manifest::DataFile,
    partition::Transform,
    schema::Schema,
    sort::{NullOrder, SortDirection, SortOrder},
    view_metadata::ViewRepresentation,
};
use iceberg_rust::{
    catalog::tabular::Tabular, error::Error, materialized_view::MaterializedView, table::Table,
    view::View,
};
use iceberg_rust::{
    spec::{
        arrow::schema::PARQUET_FIELD_ID_META_KEY,
        manifest::{Content, ManifestEntry, Status},
        util,
        values::{Struct, Value},
    },
    table::ManifestPath,
};

static DATA_FILE_PATH_COLUMN: &str = "__data_file_path";
static MANIFEST_FILE_PATH_COLUMN: &str = "__manifest_file_path";
/// Internal Parquet row-number virtual column, used by [`dv_exec::IcebergDvExec`]
/// to look up each row's absolute file position in a deletion vector. Always
/// stripped from user-visible output.
static ROW_NUMBER_COLUMN: &str = "__iceberg_file_row_position";

fn unique_internal_column_name(
    file_schema: &ArrowSchema,
    partition_columns: &[Field],
    base: &str,
) -> String {
    let is_available = |candidate: &str| {
        file_schema
            .fields()
            .iter()
            .all(|field| field.name() != candidate)
            && partition_columns
                .iter()
                .all(|field| field.name() != candidate)
    };

    if is_available(base) {
        return base.to_owned();
    }

    (1..)
        .map(|suffix| format!("{base}_{suffix}"))
        .find(|candidate| is_available(candidate))
        .expect("an internal column name must be available")
}

fn is_v3_deletion_vector(entry: &ManifestEntry) -> Result<bool, DataFusionError> {
    let data_file = entry.data_file();
    let has_offset = data_file.content_offset().is_some();
    let has_size = data_file.content_size_in_bytes().is_some();
    let has_reference = data_file.referenced_data_file().is_some();
    match (has_offset, has_size, has_reference) {
        (false, false, _) => Ok(false),
        (true, true, true) => Ok(true),
        _ => Err(DataFusionIcebergError::from(Error::InvalidFormat(format!(
            "position delete entry {} has inconsistent deletion-vector metadata",
            data_file.file_path()
        )))
        .into()),
    }
}

/// When the view tracks source arrow ids (the `overrides` map is non-empty),
/// reshape each top-level field's `PARQUET:field_id` metadata so it matches
/// what the underlying SELECT actually produces at run time:
/// - Spec id present in the map → write the recorded source arrow id.
/// - Spec id absent → strip the `PARQUET:field_id` entry entirely (covers
///   computed expressions / aggregates whose physical output carries no
///   field-id metadata).
///
/// When the view has no tracking (legacy / non-datafusion_iceberg create
/// path), the schema is returned unchanged.
fn apply_arrow_field_id_overrides(
    schema: ArrowSchema,
    iceberg_fields: &iceberg_rust::spec::types::StructType,
    overrides: &std::collections::HashMap<i32, i32>,
) -> ArrowSchema {
    if overrides.is_empty() {
        return schema;
    }
    let metadata = schema.metadata().clone();
    let rewritten: Vec<Field> = schema
        .fields()
        .iter()
        .zip(iceberg_fields.iter())
        .map(|(arrow_field, spec_field)| {
            let mut field_metadata = arrow_field.metadata().clone();
            match overrides.get(&spec_field.id) {
                Some(&arrow_id) => {
                    field_metadata
                        .insert(PARQUET_FIELD_ID_META_KEY.to_string(), arrow_id.to_string());
                }
                None => {
                    field_metadata.remove(PARQUET_FIELD_ID_META_KEY);
                }
            }
            (**arrow_field).clone().with_metadata(field_metadata)
        })
        .collect();
    ArrowSchema::new_with_metadata(rewritten, metadata)
}

#[derive(Debug, Clone)]
/// Iceberg table for datafusion
pub struct DataFusionTable {
    pub tabular: Arc<RwLock<Tabular>>,
    pub schema: SchemaRef,
    pub snapshot_range: (Option<i64>, Option<i64>),
    pub branch: Option<String>,
    pub config: Option<DataFusionTableConfig>,
}

impl From<Tabular> for DataFusionTable {
    fn from(value: Tabular) -> Self {
        Self::new(value, None, None, None)
    }
}

impl From<Table> for DataFusionTable {
    fn from(value: Table) -> Self {
        Self::new(Tabular::Table(value), None, None, None)
    }
}

impl From<View> for DataFusionTable {
    fn from(value: View) -> Self {
        Self::new(Tabular::View(value), None, None, None)
    }
}

impl From<MaterializedView> for DataFusionTable {
    fn from(value: MaterializedView) -> Self {
        Self::new(Tabular::MaterializedView(value), None, None, None)
    }
}

#[derive(Clone, Debug, Builder)]
#[builder(build_fn(error = "Error"))]
pub struct DataFusionTableConfig {
    /// With this option, an additional "__data_file_path" column is added to the output of the
    /// TableProvider that contains the path of the data-file the row originates from.
    enable_data_file_path_column: bool,
    /// With this option, an additional "__manifest_file_path" column is added to the output of the
    /// TableProvider that contains the path of the manifest-file for the data-file the row originates from.
    enable_manifest_file_path_column: bool,
    /// When set, data files whose (prefix-stripped) path is not in the set are skipped.
    /// Delete files are always kept, so the remaining data files see all applicable deletes.
    #[builder(default)]
    restrict_data_files: Option<Arc<HashSet<String>>>,
    /// Scan the files of this snapshot (e.g. a branch head) while keeping the current schema,
    /// unlike a time-travel `end` snapshot, which also selects that snapshot's schema.
    #[builder(default)]
    scan_snapshot: Option<i64>,
}

impl DataFusionTable {
    pub fn new(
        tabular: Tabular,
        start: Option<i64>,
        end: Option<i64>,
        branch: Option<&str>,
    ) -> Self {
        Self::new_with_config(tabular, start, end, branch, None)
    }
    pub fn new_with_config(
        tabular: Tabular,
        start: Option<i64>,
        end: Option<i64>,
        branch: Option<&str>,
        config: Option<DataFusionTableConfig>,
    ) -> Self {
        let schema = match &tabular {
            Tabular::Table(table) => {
                let schema = end
                    .and_then(|snapshot_id| table.metadata().schema(snapshot_id).ok().cloned())
                    .unwrap_or_else(|| table.current_schema().unwrap().clone());
                let mut builder =
                    SchemaBuilder::from(TryInto::<ArrowSchema>::try_into(schema.fields()).unwrap());
                if config
                    .as_ref()
                    .map(|x| x.enable_data_file_path_column)
                    .unwrap_or_default()
                {
                    builder.push(Field::new(DATA_FILE_PATH_COLUMN, DataType::Utf8, true));
                }
                if config
                    .as_ref()
                    .map(|x| x.enable_manifest_file_path_column)
                    .unwrap_or_default()
                {
                    builder.push(Field::new(MANIFEST_FILE_PATH_COLUMN, DataType::Utf8, true));
                }
                Arc::new(builder.finish())
            }
            Tabular::View(view) => {
                let schema = end
                    .and_then(|version_id| view.metadata().schema(version_id).ok().cloned())
                    .unwrap_or_else(|| view.current_schema(None).unwrap().clone());
                let arrow: ArrowSchema = (schema.fields()).try_into().unwrap();
                Arc::new(apply_arrow_field_id_overrides(
                    arrow,
                    schema.fields(),
                    &view.arrow_field_ids(),
                ))
            }
            Tabular::MaterializedView(matview) => {
                // Materialised views read from their own backing storage
                // table, whose parquet carries the MV's spec field ids — the
                // identity (spec id == arrow id) holds at scan time, so we
                // do not apply the view's source-id override here. The
                // `arrow_field_ids` property is only meaningful when the
                // view is non-materialised and the scan flows through the
                // underlying SELECT against base tables.
                let schema = end
                    .and_then(|version_id| matview.metadata().schema(version_id).ok().cloned())
                    .unwrap_or_else(|| matview.current_schema(None).unwrap().clone());
                Arc::new((schema.fields()).try_into().unwrap())
            }
        };
        DataFusionTable {
            tabular: Arc::new(RwLock::new(tabular)),
            snapshot_range: (start, end),
            schema,
            branch: branch.map(ToOwned::to_owned),
            config,
        }
    }
    #[inline]
    pub fn new_table(
        table: Table,
        start: Option<i64>,
        end: Option<i64>,
        branch: Option<&str>,
    ) -> Self {
        Self::new(Tabular::Table(table), start, end, branch)
    }

    pub fn inner_mut(&self) -> std::sync::RwLockWriteGuard<'_, Tabular> {
        self.tabular.write().unwrap()
    }
}

#[async_trait]
impl TableProvider for DataFusionTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    async fn scan(
        &self,
        session: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        let session_state = session.as_any().downcast_ref::<SessionState>().unwrap();
        // Clone the tabular to avoid holding the lock across await points
        let tabular = self.tabular.read().unwrap().clone();
        match tabular {
            Tabular::View(view) => {
                let metadata = view.metadata();
                let version = self
                    .snapshot_range
                    .1
                    .and_then(|version_id| metadata.versions.get(&version_id))
                    .unwrap_or(
                        metadata
                            .current_version(None)
                            .map_err(DataFusionIcebergError::from)?,
                    );
                let sql = match &version.representations[0] {
                    ViewRepresentation::Sql { sql, .. } => sql,
                };
                let statement = DFParserBuilder::new(sql.as_str())
                    .build()?
                    .parse_statement()?;
                let logical_plan = session_state.statement_to_plan(statement).await?;
                ViewTable::new(logical_plan, Some(sql.clone()))
                    .scan(session, projection, filters, limit)
                    .await
            }
            Tabular::Table(table) => {
                let schema = self.schema();
                table_scan(
                    &table,
                    &self.snapshot_range,
                    schema,
                    self.config.as_ref(),
                    session_state,
                    projection,
                    filters,
                    limit,
                )
                .await
            }
            Tabular::MaterializedView(mv) => {
                let table = mv
                    .storage_table()
                    .await
                    .map_err(DataFusionIcebergError::from)?;
                let schema = self.schema();
                table_scan(
                    &table,
                    &self.snapshot_range,
                    schema,
                    self.config.as_ref(),
                    session_state,
                    projection,
                    filters,
                    limit,
                )
                .await
            }
        }
    }
    async fn insert_into(
        &self,
        _state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        insert_op: InsertOp,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        // Create a physical plan from the logical plan.
        // Check that the schema of the plan matches the schema of this table.
        if !self.schema().equivalent_names_and_types(&input.schema()) {
            return plan_err!("Inserting query must have the same schema with the table.");
        }
        let InsertOp::Append = insert_op else {
            return not_impl_err!("Overwrite not implemented for MemoryTable yet");
        };
        Ok(Arc::new(DataSinkExec::new(
            input,
            Arc::new(self.clone().into_data_sink()),
            None,
        )))
    }
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>, DataFusionError> {
        Ok(filters
            .iter()
            .map(|_| TableProviderFilterPushDown::Inexact)
            .collect())
    }

    fn statistics(&self) -> Option<Statistics> {
        use datafusion::common::stats::Precision;

        // Clone the tabular to avoid holding the lock
        let tabular = self.tabular.read().unwrap().clone();

        match tabular {
            Tabular::Table(table) => {
                // Get the current snapshot
                let snapshot = table
                    .metadata()
                    .current_snapshot(self.branch.as_deref())
                    .ok()
                    .flatten()?;

                // Extract total-records from the snapshot summary
                let num_rows = snapshot
                    .summary()
                    .other
                    .get("total-records")
                    .and_then(|s| s.parse::<usize>().ok())
                    .map(Precision::Inexact)
                    .unwrap_or(Precision::Absent);

                Some(datafusion::physical_plan::Statistics {
                    num_rows,
                    total_byte_size: Precision::Absent,
                    column_statistics: vec![],
                })
            }
            Tabular::View(_) | Tabular::MaterializedView(_) => None,
        }
    }
}

// Create a fake object store URL. Different table paths should produce fake URLs
// that differ in the host name, because DF's DefaultObjectStoreRegistry only takes
// hostname into account for object store keys
fn fake_object_store_url(table_location_url: &str) -> ObjectStoreUrl {
    // Use quasi url-encoding to escape the characters not allowed in host names, (i.e. for `/` use
    // `-2F` instead of `%2F`)
    ObjectStoreUrl::parse(format!(
        "iceberg-rust://{}",
        table_location_url
            .replace('-', "-2D")
            .replace('/', "-2F")
            .replace(':', "-3A")
            .replace(' ', "-20")
    ))
    .expect("Invalid object store url.")
}

#[allow(clippy::too_many_arguments)]
#[instrument(name = "datafusion_iceberg::table_scan", level = "debug", skip(arrow_schema, session, filters), fields(
    table_identifier = %table.identifier(),
    snapshot_range = ?snapshot_range,
    projection = ?projection,
    filter_count = filters.len(),
    limit = ?limit
))]
async fn table_scan(
    table: &Table,
    snapshot_range: &(Option<i64>, Option<i64>),
    arrow_schema: SchemaRef,
    config: Option<&DataFusionTableConfig>,
    session: &SessionState,
    projection: Option<&[usize]>,
    filters: &[Expr],
    limit: Option<usize>,
) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
    let schema = snapshot_range
        .1
        .and_then(|snapshot_id| table.metadata().schema(snapshot_id).ok().cloned())
        .unwrap_or_else(|| table.current_schema().unwrap().clone());

    // Create a unique URI for this particular object store
    let object_store_url = fake_object_store_url(&table.metadata().location);
    session
        .runtime_env()
        .register_object_store(object_store_url.as_ref(), table.object_store());

    let enable_data_file_path_column = config
        .map(|x| x.enable_data_file_path_column)
        .unwrap_or_default();

    let enable_manifest_file_path_column = config
        .map(|x| x.enable_manifest_file_path_column)
        .unwrap_or_default();

    let restrict_data_files = config.and_then(|x| x.restrict_data_files.clone());
    // Which snapshot's files are scanned; the schema and partitioning stay the current ones.
    let files_range = (
        snapshot_range.0,
        config.and_then(|x| x.scan_snapshot).or(snapshot_range.1),
    );

    // Applied to the listed entries, before pruning and statistics, so both only see these files.
    let restrict = move |mut files: Vec<(String, ManifestEntry)>| {
        if let Some(allowed) = &restrict_data_files {
            files.retain(|(_, entry)| {
                *entry.data_file().content() != Content::Data
                    || allowed.contains(&util::strip_prefix(entry.data_file().file_path()))
            });
        }
        files
    };

    let partition_fields = &snapshot_range
        .1
        .and_then(|snapshot_id| table.metadata().partition_fields(snapshot_id).ok())
        .unwrap_or_else(|| table.metadata().current_partition_fields().unwrap());

    let sequence_number_range = [files_range.0, files_range.1]
        .iter()
        .map(|x| x.and_then(|y| table.metadata().sequence_number(y)))
        .collect_tuple::<(Option<i64>, Option<i64>)>()
        .unwrap();

    // If there is a filter expression the manifests to read are pruned based on the pruning statistics available in the manifest_list file.
    let physical_predicate = conjunction(filters.iter().cloned())
        .map(|predicate| {
            create_physical_expr(
                &predicate,
                &arrow_schema.as_ref().clone().try_into()?,
                session.execution_props(),
                &PhysicalPlanningContext::default(),
            )
        })
        .transpose()?;

    let mut table_partition_cols = datafusion_partition_columns(partition_fields)?;

    let file_schema: SchemaRef = Arc::new((schema.fields()).try_into().unwrap());

    // The ordering the table declares, if any, expressed on the file schema.
    // Files attest it individually (manifest `sort_order_id`), so the claim is
    // only ever made for the files that carry the attestation.
    let declared_ordering = table
        .metadata()
        .default_sort_order()
        .ok()
        .and_then(|order| declared_output_ordering(order, &schema, &file_schema));

    // If no projection was specified default to projecting all the fields
    let projection = projection
        .map(|p| p.to_vec())
        .unwrap_or((0..arrow_schema.fields().len()).collect_vec());

    let projection_expr: Vec<_> = projection
        .iter()
        .enumerate()
        .map(|(i, id)| {
            let name = arrow_schema.fields[*id].name();
            (
                Arc::new(Column::new(name, i)) as Arc<dyn PhysicalExpr>,
                name.to_owned(),
            )
        })
        .collect();

    // Always add the data-file-path partition column. It may be force-needed
    // by the IcebergDvExec wrapper (DV-present path) even when the user did
    // not opt in via `DataFusionTableConfig::enable_data_file_path_column`.
    // Whether it actually appears in the final output is decided by the
    // FileScanConfig projection and the IcebergDvExec strip flag below.
    let data_file_path_col_idx = file_schema.fields().len() + table_partition_cols.len();
    let data_file_path_column = if enable_data_file_path_column {
        DATA_FILE_PATH_COLUMN.to_owned()
    } else {
        unique_internal_column_name(
            file_schema.as_ref(),
            &table_partition_cols,
            DATA_FILE_PATH_COLUMN,
        )
    };
    table_partition_cols.push(Field::new(
        data_file_path_column.clone(),
        DataType::Utf8,
        false,
    ));

    if enable_manifest_file_path_column {
        table_partition_cols.push(Field::new(MANIFEST_FILE_PATH_COLUMN, DataType::Utf8, false));
    }
    let row_number_column = unique_internal_column_name(
        file_schema.as_ref(),
        &table_partition_cols,
        ROW_NUMBER_COLUMN,
    );

    // All files have to be grouped according to their partition values. This is done by using a HashMap with the partition values as the key.
    // This way data files with the same partition value are mapped to the same vector.
    let mut data_file_groups: HashMap<Struct, Vec<(ManifestPath, ManifestEntry)>> = HashMap::new();
    let mut delete_file_groups: HashMap<Struct, PartitionDeleteFileIndex> = HashMap::new();

    // Prune data & delete file and insert them into the according map
    let (content_file_iter, mut statistics) = if let Some(physical_predicate) =
        physical_predicate.clone()
    {
        let partition_schema = Arc::new(ArrowSchema::new(table_partition_cols.clone()));
        let partition_column_names = partition_fields
            .iter()
            .map(|field| Ok(field.source_name().to_owned()))
            .collect::<Result<HashSet<_>, Error>>()
            .map_err(DataFusionIcebergError::from)?;

        let partition_predicates = conjunction(
            filters
                .iter()
                .filter(|expr| {
                    let set: HashSet<String> = expr
                        .column_refs()
                        .into_iter()
                        .map(|x| x.name.clone())
                        .collect();
                    set.is_subset(&partition_column_names)
                })
                .cloned()
                .map(|x| transform_predicate(x, partition_fields).unwrap()),
        );

        let manifests = table
            .manifests(files_range.0, files_range.1)
            .await
            .map_err(DataFusionIcebergError::from)?;

        // If there is a filter expression on the partition column, the manifest files to read are pruned.
        let data_files: Vec<(ManifestPath, ManifestEntry)> =
            if let Some(predicate) = partition_predicates {
                let physical_partition_predicate = create_physical_expr(
                    &predicate,
                    &partition_schema.clone().try_into()?,
                    session.execution_props(),
                    &PhysicalPlanningContext::default(),
                )?;
                let pruning_predicate = PruningPredicateBuilder::new()
                    .with_file_schema(partition_schema.clone())
                    .try_build(physical_partition_predicate)?;
                let manifests_to_prune = pruning_predicate.prune(&PruneManifests::new(
                    partition_fields,
                    table.metadata().default_spec_id,
                    &manifests,
                ))?;

                table
                    .datafiles(&manifests, Some(manifests_to_prune), sequence_number_range)
                    .await
                    .map_err(DataFusionIcebergError::from)?
                    .try_collect()
                    .await
                    .map_err(DataFusionIcebergError::from)?
            } else {
                table
                    .datafiles(&manifests, None, sequence_number_range)
                    .await
                    .map_err(DataFusionIcebergError::from)?
                    .try_collect()
                    .await
                    .map_err(DataFusionIcebergError::from)?
            };
        let data_files = restrict(data_files);

        let pruning_predicate = PruningPredicateBuilder::new()
            .with_file_schema(arrow_schema.clone())
            .with_max_in_list_size(session.config_options().execution.parquet.max_in_list_size)
            .try_build(physical_predicate)?;
        // After the first pruning stage the data_files are pruned again based on the pruning statistics in the manifest files.
        let files_to_prune =
            pruning_predicate.prune(&PruneDataFiles::new(&schema, &arrow_schema, &data_files))?;

        let mut statistics = statistics_from_datafiles(&schema, &data_files);
        // Add placeholder statistics for partition/metadata columns
        // This prevents index out of bounds when projecting statistics
        for _ in &table_partition_cols {
            statistics
                .column_statistics
                .push(ColumnStatistics::new_unknown());
        }

        let iter = data_files
            .into_iter()
            .zip(files_to_prune.into_iter())
            .filter_map(|(manifest, prune_file)| if prune_file { Some(manifest) } else { None });
        (itertools::Either::Left(iter), statistics)
    } else {
        let manifests = table
            .manifests(files_range.0, files_range.1)
            .await
            .map_err(DataFusionIcebergError::from)?;
        let data_files: Vec<_> = table
            .datafiles(&manifests, None, sequence_number_range)
            .await
            .map_err(DataFusionIcebergError::from)?
            .try_collect()
            .await
            .map_err(DataFusionIcebergError::from)?;

        let data_files = restrict(data_files);

        let mut statistics = statistics_from_datafiles(&schema, &data_files);
        // Add placeholder statistics for partition/metadata columns
        // This prevents index out of bounds when projecting statistics
        for _ in &table_partition_cols {
            statistics
                .column_statistics
                .push(ColumnStatistics::new_unknown());
        }

        let iter = data_files.into_iter();
        (itertools::Either::Right(iter), statistics)
    };

    // Deletion-vector manifest entries are collected directly during the
    // content split rather than parked on `PartitionDeleteFileIndex`:
    // we need them as a flat list later for the eager load, and they no
    // longer interact with the equality-delete plan path.
    let mut dv_entries: Vec<ManifestEntry> = Vec::new();
    let mut position_delete_entries: Vec<ManifestEntry> = Vec::new();
    let mut active_data_sequence_numbers: HashMap<String, Option<i64>> = HashMap::new();
    // Partition values that already have a DV entry, so we can reject the
    // unsupported "equality deletes + DVs on the same partition" case during
    // classification rather than walking the maps again.
    let mut partitions_with_dvs: HashSet<Struct> = HashSet::new();

    fn check_no_mix(
        partition: &Struct,
        delete_file_groups: &HashMap<Struct, PartitionDeleteFileIndex>,
        partitions_with_dvs: &HashSet<Struct>,
    ) -> Result<(), DataFusionError> {
        if partitions_with_dvs.contains(partition)
            && delete_file_groups
                .get(partition)
                .map(|g| !g.equality_deletes.is_empty())
                .unwrap_or(false)
        {
            // Equality deletes mixed with deletion vectors on the same partition
            // is not supported: the equality plan reorders rows through a
            // HashJoin so the absolute row positions a DV bitmap depends on
            // are lost.
            return plan_err!(
                "scanning a partition with both equality deletes and deletion vectors is not yet supported"
            );
        }
        Ok(())
    }

    if partition_fields.is_empty() {
        let empty_partition = Struct {
            fields: Vec::new(),
            lookup: BTreeMap::new(),
        };
        let mut data_files = Vec::new();
        let mut equality_deletes = Vec::new();
        for manifest in content_file_iter.filter(|manifest| *manifest.1.status() != Status::Deleted)
        {
            match manifest.1.data_file().content() {
                Content::Data => {
                    active_data_sequence_numbers.insert(
                        util::strip_prefix(manifest.1.data_file().file_path()),
                        *manifest.1.sequence_number(),
                    );
                    data_files.push(manifest);
                }
                Content::EqualityDeletes => equality_deletes.push(manifest),
                Content::PositionDeletes => {
                    partitions_with_dvs.insert(empty_partition.clone());
                    if is_v3_deletion_vector(&manifest.1)? {
                        dv_entries.push(manifest.1.clone());
                    } else {
                        position_delete_entries.push(manifest.1.clone());
                    }
                }
            }
        }
        if !data_files.is_empty() {
            data_file_groups.insert(empty_partition.clone(), data_files);
        }
        if !equality_deletes.is_empty() {
            delete_file_groups.insert(
                empty_partition.clone(),
                PartitionDeleteFileIndex { equality_deletes },
            );
        }
        check_no_mix(&empty_partition, &delete_file_groups, &partitions_with_dvs)?;
    } else {
        for manifest in content_file_iter {
            if *manifest.1.status() != Status::Deleted {
                let partition = manifest.1.data_file().partition().clone();
                match manifest.1.data_file().content() {
                    Content::Data => {
                        active_data_sequence_numbers.insert(
                            util::strip_prefix(manifest.1.data_file().file_path()),
                            *manifest.1.sequence_number(),
                        );
                        data_file_groups
                            .entry(partition)
                            .or_default()
                            .push(manifest);
                    }
                    Content::EqualityDeletes => {
                        delete_file_groups
                            .entry(partition)
                            .or_default()
                            .equality_deletes
                            .push(manifest);
                    }
                    Content::PositionDeletes => {
                        partitions_with_dvs.insert(partition);
                        if is_v3_deletion_vector(&manifest.1)? {
                            dv_entries.push(manifest.1.clone());
                        } else {
                            position_delete_entries.push(manifest.1.clone());
                        }
                    }
                }
            }
        }
        for partition in &partitions_with_dvs {
            check_no_mix(partition, &delete_file_groups, &partitions_with_dvs)?;
        }
    }

    // Eagerly load each DV blob via a ranged object-store read. The index
    // is keyed by the normalized `referenced_data_file` path so it lines up
    // with the normalized `data_file.file_path()` we look up downstream.
    let mut dv_index: HashMap<String, iceberg_rust::spec::deletion_vector::DeletionVector> =
        if dv_entries.is_empty() {
            HashMap::new()
        } else {
            iceberg_rust::table::deletion_vector::load_deletion_vectors(
                &dv_entries,
                table.object_store(),
            )
            .await
            .map_err(DataFusionIcebergError::from)?
        };
    if !position_delete_entries.is_empty() {
        let position_delete_index = iceberg_rust::table::position_delete::load_position_deletes(
            position_delete_entries,
            Arc::new(active_data_sequence_numbers),
            table.object_store(),
        )
        .await
        .map_err(DataFusionIcebergError::from)?;
        for (path, vector) in position_delete_index {
            match dv_index.entry(path) {
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(vector);
                }
                std::collections::hash_map::Entry::Occupied(mut entry) => {
                    let mut merged = entry.get().clone().into_inner();
                    merged.extend(vector.into_inner());
                    entry.insert(merged.into());
                }
            }
        }
    }
    let dvs_present = !dv_index.is_empty();
    // Shared across the unattested and attested (sorted) scans below; both may
    // wrap their plan in an IcebergDvExec.
    let dv_index = Arc::new(dv_index);

    let mut table_schema_builder = TableSchema::builder(file_schema.clone())
        .with_table_partition_cols(
            table_partition_cols
                .iter()
                .cloned()
                .map(Arc::new)
                .collect::<Vec<_>>(),
        );
    // When deletion vectors are present, materialize each row's absolute file
    // position via a Parquet row-number virtual column so `IcebergDvExec` can
    // probe the bitmap by true position. Virtual columns follow the partition
    // columns in the scan output, so its index is the current end of the schema.
    let row_number_col_idx = if dvs_present {
        let idx = file_schema.fields().len() + table_partition_cols.len();
        table_schema_builder = table_schema_builder.with_virtual_columns(vec![Arc::new(
            Field::new(row_number_column.clone(), DataType::Int64, false)
                .with_extension_type(RowNumber),
        )]);
        // Keep `statistics` aligned with the widened schema.
        statistics
            .column_statistics
            .push(ColumnStatistics::new_unknown());
        Some(idx)
    } else {
        None
    };
    let table_schema = table_schema_builder.build();
    // File schema plus partition columns: what scan orderings are expressed on.
    let scan_schema: SchemaRef = table_schema.table_schema().clone();
    // Push the query predicate into the Parquet reader when DVs are present.
    // Row-group pruning / reader-level filtering is now safe because DV lookup
    // is driven by the true Parquet row number rather than a running cursor, and
    // correctness is still guaranteed by the `FilterExec` DataFusion retains
    // above the scan (`supports_filters_pushdown` returns Inexact).
    let file_source = {
        let mut source = ParquetSource::new(table_schema);
        if dvs_present {
            if let Some(predicate) = physical_predicate.clone() {
                source = source.with_predicate(predicate).with_pushdown_filters(true);
            }
        }
        Arc::new(source)
    };

    // Create plan for every partition with equality delete files. Partitions
    // whose only deletes are deletion vectors never reach `delete_file_groups`
    // (DV entries go straight into `dv_entries`); they're handled by the
    // data-file path below and wrapped with IcebergDvExec.
    let mut plans = stream::iter(delete_file_groups.into_iter())
        .then(|(partition_value, mut delete_files)| {
            let object_store_url = object_store_url.clone();
            let statistics = statistics.clone();
            let schema = &schema;
            let file_source = file_source.clone();
            let projection_expr = projection_expr.clone();
            let projection = projection.clone();
            let mut data_files = data_file_groups
                .remove(&partition_value)
                .unwrap_or_default();

            async move {
                // Sort data & delete files by sequence_number
                delete_files.equality_deletes.sort_by(|x, y| {
                    x.1.sequence_number()
                        .unwrap()
                        .cmp(&y.1.sequence_number().unwrap())
                });
                data_files.sort_by(|x, y| {
                    x.1.sequence_number()
                        .unwrap()
                        .cmp(&y.1.sequence_number().unwrap())
                });

                let mut data_file_iter = data_files.into_iter().peekable();

                // Gather the complete equality projection up-front, since in general the requested
                // projection may differ from the equality delete columns. Moreover, in principle
                // each equality delete file may have different deletion columns.
                // And since we need to reconcile them all with data files using joins and unions,
                // we need to make sure their schemas are fully compatible in all intermediate nodes.
                let mut equality_projection = projection.clone();
                delete_files
                    .equality_deletes
                    .iter()
                    .flat_map(|delete_manifest| delete_manifest.1.data_file().equality_ids())
                    .flatten()
                    .unique()
                    .for_each(|eq_id| {
                        // Look up the zero-based index of the column based on its equality id
                        if let Some((id, _)) = schema
                            .fields()
                            .iter()
                            .enumerate()
                            .find(|(_, f)| f.id == *eq_id)
                        {
                            if !equality_projection.contains(&id) {
                                equality_projection.push(id);
                            }
                        }
                    });

                let mut plan = stream::iter(delete_files.equality_deletes.iter())
                    .map(Ok::<_, DataFusionError>)
                    .try_fold(None, |acc, delete_manifest| {
                        let object_store_url = object_store_url.clone();
                        let statistics = statistics.clone();
                        let schema = &schema;
                        let file_source = file_source.clone();
                        let mut data_files = Vec::new();
                        let equality_projection = equality_projection.clone();

                        while let Some(data_manifest) = data_file_iter.next_if(|x| {
                            x.1.sequence_number().unwrap()
                                < delete_manifest.1.sequence_number().unwrap()
                        }) {
                            let last_updated_ms = table.metadata().last_updated_ms;
                            let manifest_path = if enable_manifest_file_path_column {
                                Some(delete_manifest.0.clone())
                            } else {
                                None
                            };
                            let data_file = generate_partitioned_file(
                                schema,
                                &data_manifest.1,
                                last_updated_ms,
                                enable_data_file_path_column,
                                manifest_path,
                            )
                            .unwrap();
                            data_files.push(data_file);
                        }

                        async move {
                            let delete_schema = schema.project(
                                delete_manifest
                                    .1
                                    .data_file()
                                    .equality_ids()
                                    .as_ref()
                                    .unwrap(),
                            );
                            let delete_file_schema: SchemaRef =
                                Arc::new((delete_schema.fields()).try_into().unwrap());

                            // Scope the query's filter expressions down to only those which are
                            // completely contained in the delete file schema, and push the result
                            // down onto the delete-file scan explicitly. DataFusion's own dynamic
                            // filter pushdown does not propagate a WHERE-clause predicate into the
                            // build side of the RightAnti join below, so without this the delete
                            // file scan would read every row group unfiltered.
                            let delete_physical_predicate = conjunction(
                                filters
                                    .iter()
                                    .filter(|expr| {
                                        expr.column_refs().iter().all(|col| {
                                            delete_file_schema.field_with_name(col.name()).is_ok()
                                        })
                                    })
                                    .cloned(),
                            )
                            .map(|predicate| {
                                create_physical_expr(
                                    &predicate,
                                    &delete_file_schema.as_ref().clone().try_into()?,
                                    session.execution_props(),
                                    &PhysicalPlanningContext::default(),
                                )
                            })
                            .transpose()?;

                            let last_updated_ms = table.metadata().last_updated_ms;
                            let manifest_path = if enable_manifest_file_path_column {
                                Some(delete_manifest.0.clone())
                            } else {
                                None
                            };
                            let delete_file = generate_partitioned_file(
                                &delete_schema,
                                &delete_manifest.1,
                                last_updated_ms,
                                enable_data_file_path_column,
                                manifest_path,
                            )?;

                            let mut delete_source = ParquetSource::new(delete_file_schema);
                            if let Some(predicate) = delete_physical_predicate {
                                delete_source = delete_source
                                    .with_predicate(predicate)
                                    .with_pushdown_filters(true);
                            }
                            let delete_file_source = Arc::new(delete_source);

                            let delete_file_scan_config = FileScanConfigBuilder::new(
                                object_store_url.clone(),
                                delete_file_source,
                            )
                            .with_file_group(FileGroup::new(vec![delete_file]))
                            .with_statistics(statistics.clone())
                            .with_expr_adapter(field_id_expr_adapter())
                            .build();

                            let left = ParquetFormat::default()
                                .create_physical_plan(session, delete_file_scan_config)
                                .await?;

                            let file_scan_config =
                                FileScanConfigBuilder::new(object_store_url, file_source.clone())
                                    .with_file_group(FileGroup::new(data_files))
                                    .with_statistics(statistics)
                                    .with_projection_indices(Some(equality_projection))?
                                    .with_expr_adapter(field_id_expr_adapter())
                                    .build();

                            let data_files_scan = ParquetFormat::default()
                                .create_physical_plan(session, file_scan_config)
                                .await?;

                            let right = if let Some(acc) = acc {
                                UnionExec::try_new(vec![acc, data_files_scan])?
                            } else {
                                data_files_scan
                            };

                            let join_on = delete_manifest
                                .1
                                .data_file()
                                .equality_ids()
                                .as_ref()
                                .unwrap()
                                .iter()
                                .map(|id| {
                                    let column_name =
                                        &schema.get(*id as usize).as_ref().unwrap().name;
                                    let left_column: Arc<dyn PhysicalExpr> = Arc::new(
                                        Column::new_with_schema(column_name, &left.schema())?,
                                    );
                                    let right_column: Arc<dyn PhysicalExpr> = Arc::new(
                                        Column::new_with_schema(column_name, &right.schema())?,
                                    );
                                    Ok((left_column, right_column))
                                })
                                .collect::<Result<Vec<_>, DataFusionError>>()?;

                            Ok(Some(Arc::new(HashJoinExec::try_new(
                                left,
                                right,
                                join_on,
                                None,
                                &JoinType::RightAnti,
                                None,
                                PartitionMode::CollectLeft,
                                NullEquality::NullEqualsNothing,
                                false,
                            )?)
                                as Arc<dyn ExecutionPlan>))
                        }
                    })
                    .await
                    .transpose()
                    .ok_or(DataFusionError::External(Box::new(Error::InvalidFormat(
                        "Delete plan".to_owned(),
                    ))))??;

                let additional_data_files = data_file_iter
                    .map(|x| {
                        let last_updated_ms = table.metadata().last_updated_ms;
                        let manifest_path = if enable_manifest_file_path_column {
                            Some(x.0)
                        } else {
                            None
                        };
                        generate_partitioned_file(
                            schema,
                            &x.1,
                            last_updated_ms,
                            enable_data_file_path_column,
                            manifest_path,
                        )
                    })
                    .collect::<Result<Vec<_>, _>>()?;

                if !additional_data_files.is_empty() {
                    let file_scan_config =
                        FileScanConfigBuilder::new(object_store_url, file_source)
                            .with_file_group(FileGroup::new(additional_data_files))
                            .with_statistics(statistics)
                            .with_projection_indices(Some(equality_projection))?
                            .with_limit(limit)
                            .with_expr_adapter(field_id_expr_adapter())
                            .build();

                    let data_files_scan = ParquetFormat::default()
                        .create_physical_plan(session, file_scan_config)
                        .await?;

                    plan = UnionExec::try_new(vec![plan, data_files_scan])?;
                }

                Ok::<_, DataFusionError>(Arc::new(ProjectionExec::try_new(projection_expr, plan)?)
                    as Arc<dyn ExecutionPlan>)
            }
        })
        .try_collect::<Vec<_>>()
        .await?;

    // Create plan for partitions without equality delete files.
    //
    // Files that attest the table's declared sort order (manifest
    // `sort_order_id`) are scanned separately from those that do not, so the
    // ordering claim covers exactly the files that honor it: the attested scan
    // carries `output_ordering` (and can be regrouped by statistics into
    // non-overlapping groups), the unattested scan claims nothing. A mixed
    // table therefore keeps its explicit sort while a fully attested one can
    // drop it — never the other way round.
    //
    // DV filtering is orthogonal to the sort-order split: it happens in a
    // wrapping `IcebergDvExec` (added to both scans below) that keys lookups by
    // the `__data_file_path` partition column carried in each batch, so it
    // tolerates inter-file repartitioning by the optimizer. Parquet limit
    // pushdown is disabled when DVs are present because a LIMIT applied before
    // the DV filter would silently under-return rows.
    let mut attested_groups: Vec<FileGroup> = Vec::new();
    let mut unattested_groups: Vec<FileGroup> = Vec::new();
    for entries in data_file_groups.into_values() {
        let mut attested = Vec::new();
        let mut unattested = Vec::new();
        for (manifest_path, entry) in entries {
            let last_updated_ms = table.metadata().last_updated_ms;
            let manifest_path = if enable_manifest_file_path_column {
                Some(manifest_path)
            } else {
                None
            };
            let is_attested = declared_ordering
                .as_ref()
                .is_some_and(|(order_id, _)| entry.data_file().sort_order_id() == &Some(*order_id));
            let file = generate_partitioned_file(
                &schema,
                &entry,
                last_updated_ms,
                enable_data_file_path_column,
                manifest_path,
            )?;
            if is_attested {
                attested.push(file);
            } else {
                unattested.push(file);
            }
        }
        if !attested.is_empty() {
            attested_groups.push(FileGroup::new(attested));
        }
        if !unattested.is_empty() {
            unattested_groups.push(FileGroup::new(unattested));
        }
    }

    // Force the parquet scan to emit `__data_file_path` and the row-number
    // virtual column when DVs are present, so IcebergDvExec can look up the
    // right bitmap by true position. Both are stripped from the output again
    // — the row-number column always, the path column only when the user did
    // not opt in via DataFusionTableConfig.
    let internal_projection = if dvs_present {
        let mut p = projection.clone();
        if !p.contains(&data_file_path_col_idx) {
            p.push(data_file_path_col_idx);
        }
        // The row-number column is always internal — never in the user projection.
        p.push(row_number_col_idx.expect("row_number_col_idx is set when dvs_present"));
        p
    } else {
        projection.clone()
    };
    let strip_path_col = dvs_present && !enable_data_file_path_column;

    if !unattested_groups.is_empty() {
        let file_scan_config =
            FileScanConfigBuilder::new(object_store_url.clone(), file_source.clone())
                .with_file_groups(unattested_groups)
                .with_statistics(statistics.clone())
                .with_projection_indices(Some(internal_projection.clone()))?
                .with_limit(if dvs_present { None } else { limit })
                .with_expr_adapter(field_id_expr_adapter())
                .build();

        let other_plan = ParquetFormat::default()
            .create_physical_plan(session, file_scan_config)
            .instrument(tracing::debug_span!(
                "datafusion_iceberg::create_physical_plan_scan_data_files"
            ))
            .await?;

        let other_plan: Arc<dyn ExecutionPlan> = if dvs_present {
            Arc::new(dv_exec::IcebergDvExec::try_new(
                other_plan,
                dv_index.clone(),
                &data_file_path_column,
                &row_number_column,
                strip_path_col,
            )?)
        } else {
            other_plan
        };

        plans.push(other_plan);
    }

    if let (false, Some((_, ordering))) = (attested_groups.is_empty(), &declared_ordering) {
        let file_groups =
            regroup_attested_files_by_statistics(session, &scan_schema, attested_groups, ordering);
        let file_scan_config = FileScanConfigBuilder::new(object_store_url, file_source)
            .with_file_groups(file_groups)
            .with_statistics(statistics)
            .with_output_ordering(vec![ordering.clone()])
            .with_projection_indices(Some(internal_projection.clone()))?
            .with_limit(if dvs_present { None } else { limit })
            .with_expr_adapter(field_id_expr_adapter())
            .build();

        let sorted_plan = ParquetFormat::default()
            .create_physical_plan(session, file_scan_config)
            .instrument(tracing::debug_span!(
                "datafusion_iceberg::create_physical_plan_scan_sorted_data_files"
            ))
            .await?;

        let sorted_plan: Arc<dyn ExecutionPlan> = if dvs_present {
            Arc::new(dv_exec::IcebergDvExec::try_new(
                sorted_plan,
                dv_index.clone(),
                &data_file_path_column,
                &row_number_column,
                strip_path_col,
            )?)
        } else {
            sorted_plan
        };

        plans.push(sorted_plan);
    }

    match plans.len() {
        0 => {
            let projected_schema = arrow_schema.project(&projection)?;
            Ok(Arc::new(EmptyExec::new(Arc::new(projected_schema))))
        }
        1 => Ok(plans.remove(0)),
        _ => Ok(UnionExec::try_new(plans)?),
    }
}

/// Maps a table sort order onto a DataFusion ordering over `file_schema`.
///
/// Only the leading run of identity-transformed fields is claimed: rows
/// sorted by `(a, b, bucket(c))` are sorted by `(a, b)`, but Parquet
/// statistics cannot reason about a transformed value, and a claim on `c`
/// itself would be false. Returns `None` for an order without a usable
/// leading field (including the unsorted order), paired with the order id
/// files must attest to be covered by the claim.
fn declared_output_ordering(
    sort_order: &SortOrder,
    schema: &Schema,
    file_schema: &SchemaRef,
) -> Option<(i32, LexOrdering)> {
    let sort_exprs: Vec<PhysicalSortExpr> = sort_order
        .fields
        .iter()
        .take_while(|field| field.transform == Transform::Identity)
        .map(|field| {
            let name = &schema.get(field.source_id as usize)?.name;
            let index = file_schema.index_of(name).ok()?;
            Some(PhysicalSortExpr::new(
                Arc::new(Column::new(name, index)),
                SortOptions {
                    descending: field.direction == SortDirection::Descending,
                    nulls_first: field.null_order == NullOrder::First,
                },
            ))
        })
        .map_while(|expr| expr)
        .collect();
    LexOrdering::new(sort_exprs).map(|ordering| (sort_order.order_id, ordering))
}

/// Regroups attested files into non-overlapping, statistics-ordered groups
/// when the session asks for it (`split_file_groups_by_statistics`), the same
/// way DataFusion's listing table does. Falls back to the partition-shaped
/// groups if the split is off, fails (e.g. a file without bounds on a sort
/// column), or would exceed `target_partitions`; the ordering claim stays
/// valid either way because DataFusion re-validates it against the file
/// statistics of each group at plan time.
fn regroup_attested_files_by_statistics(
    session: &SessionState,
    table_schema: &SchemaRef,
    file_groups: Vec<FileGroup>,
    ordering: &LexOrdering,
) -> Vec<FileGroup> {
    let options = session.config_options();
    if !options.execution.split_file_groups_by_statistics {
        return file_groups;
    }
    let target_partitions = options.execution.target_partitions;
    match FileScanConfig::split_groups_by_statistics_with_target_partitions(
        table_schema,
        &file_groups,
        ordering,
        target_partitions,
    ) {
        Ok(new_groups) if new_groups.len() <= target_partitions => new_groups,
        Ok(new_groups) => {
            tracing::debug!(
                groups = new_groups.len(),
                target_partitions,
                "statistics split produced more file groups than target partitions; keeping partition groups"
            );
            file_groups
        }
        Err(error) => {
            tracing::debug!(%error, "failed to split attested file groups by statistics");
            file_groups
        }
    }
}

fn datafusion_partition_columns(
    partition_fields: &[BoundPartitionField<'_>],
) -> Result<Vec<Field>, DataFusionError> {
    let table_partition_cols: Vec<Field> = partition_fields
        .iter()
        .map(|partition_field| {
            Ok(Field::new(
                partition_field.name().to_owned(),
                (&partition_field
                    .field_type()
                    .tranform(partition_field.transform())
                    .map_err(DataFusionIcebergError::from)?)
                    .try_into()
                    .map_err(DataFusionIcebergError::from)?,
                !partition_field.required(),
            )
            .with_metadata(HashMap::from_iter(vec![(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                partition_field.field_id().to_string(),
            )])))
        })
        .collect::<Result<Vec<_>, DataFusionError>>()
        .map_err(DataFusionIcebergError::from)?;
    Ok(table_partition_cols)
}

impl DisplayAs for DataFusionTable {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match t {
            DisplayFormatType::Default
            | DisplayFormatType::Verbose
            | DisplayFormatType::TreeRender => {
                write!(f, "IcebergTable")
            }
        }
    }
}

#[derive(Debug)]
pub(crate) struct IcebergDataSink(DataFusionTable);

impl DataFusionTable {
    pub(crate) fn into_data_sink(self) -> IcebergDataSink {
        IcebergDataSink(self)
    }
}

impl DisplayAs for IcebergDataSink {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt_as(t, f)
    }
}

#[async_trait]
impl DataSink for IcebergDataSink {
    async fn write_all(
        &self,
        data: SendableRecordBatchStream,
        context: &Arc<TaskContext>,
    ) -> Result<u64, DataFusionError> {
        // Clone the table from the read lock
        let mut table = {
            let lock = self.0.tabular.read().unwrap();
            if let Tabular::Table(table) = lock.deref() {
                Ok(table.clone())
            } else {
                Err(Error::InvalidFormat("database entity".to_string()))
            }
            .map_err(DataFusionIcebergError::from)?
        };

        let metadata_files =
            write_parquet_data_files(&table, data, context, self.0.branch.as_deref()).await?;
        let written_rows = metadata_files.iter().try_fold(0_u64, |total, file| {
            let file_rows = u64::try_from(*file.record_count()).map_err(|_| {
                DataFusionError::Execution(format!(
                    "Iceberg data file has a negative record count: {}",
                    file.record_count()
                ))
            })?;
            total.checked_add(file_rows).ok_or_else(|| {
                DataFusionError::Execution(
                    "Iceberg write row count exceeds the supported u64 range".to_string(),
                )
            })
        })?;

        table
            .new_transaction(self.0.branch.as_deref())
            .append_data(metadata_files)
            .commit()
            .await
            .map_err(DataFusionIcebergError::from)?;

        // Acquire write lock and overwrite the old table with the new one
        let mut lock = self.0.tabular.write().unwrap();
        *lock = Tabular::Table(table);

        Ok(written_rows)
    }
    fn metrics(&self) -> Option<MetricsSet> {
        None
    }
    fn schema(&self) -> &SchemaRef {
        &self.0.schema
    }
}

fn generate_partitioned_file(
    schema: &Schema,
    manifest: &ManifestEntry,
    last_updated_ms: i64,
    _enable_data_file_path: bool,
    manifest_file_path: Option<ManifestPath>,
) -> Result<PartitionedFile, DataFusionError> {
    let manifest_statistics = manifest_statistics(schema, manifest);
    let mut partition_values = manifest
        .data_file()
        .partition()
        .iter()
        .map(|x| {
            x.as_ref()
                .map(value_to_scalarvalue)
                .unwrap_or(Ok(ScalarValue::Null))
        })
        .collect::<Result<Vec<ScalarValue>, _>>()?;

    // `__data_file_path` is always present in `table_partition_cols`; whether
    // it's projected into the output is decided by the scan plan, not here.
    // The `_enable_data_file_path` arg is retained for ABI stability with the
    // existing call sites but is no longer load-bearing.
    partition_values.push(ScalarValue::Utf8(Some(
        manifest.data_file().file_path().clone(),
    )));

    if let Some(manifest_file_path) = manifest_file_path {
        partition_values.push(ScalarValue::Utf8(Some(manifest_file_path)));
    }

    let object_meta = ObjectMeta {
        location: util::strip_prefix(manifest.data_file().file_path()).into(),
        size: *manifest.data_file().file_size_in_bytes() as u64,
        last_modified: {
            let secs = last_updated_ms / 1000;
            let nsecs = (last_updated_ms % 1000) as u32 * 1000000;
            DateTime::from_timestamp(secs, nsecs).unwrap()
        },
        e_tag: None,
        version: None,
    };
    let file = PartitionedFile {
        object_meta,
        partition_values,
        range: None,
        statistics: Some(Arc::new(manifest_statistics)),
        extensions: Default::default(),
        metadata_size_hint: None,
        ordering: None,
        table_reference: None,
        arrow_schema: None,
    };
    Ok(file)
}

fn value_to_scalarvalue(value: &Value) -> Result<ScalarValue, DataFusionError> {
    match value {
        Value::Boolean(b) => Ok(ScalarValue::Boolean(Some(*b))),
        Value::Int(i) => Ok(ScalarValue::Int32(Some(*i))),
        Value::LongInt(l) => Ok(ScalarValue::Int64(Some(*l))),
        Value::Float(f) => Ok(ScalarValue::Float32(Some(f.into_inner()))),
        Value::Double(d) => Ok(ScalarValue::Float64(Some(d.into_inner()))),
        Value::Date(d) => Ok(ScalarValue::Date32(Some(*d))),
        Value::Time(t) => Ok(ScalarValue::Time64Microsecond(Some(*t))),
        Value::Timestamp(ts) => Ok(ScalarValue::TimestampMicrosecond(Some(*ts), None)),
        Value::TimestampTZ(ts) => Ok(ScalarValue::TimestampMicrosecond(
            Some(*ts),
            Some("UTC".into()),
        )),
        Value::String(s) => Ok(ScalarValue::Utf8(Some(s.clone()))),
        Value::UUID(u) => Ok(ScalarValue::FixedSizeBinary(
            16,
            Some(u.as_bytes().to_vec()),
        )),
        Value::Fixed(size, bytes) => Ok(ScalarValue::FixedSizeBinary(
            *size as i32,
            Some(bytes.clone()),
        )),
        Value::Binary(bytes) => Ok(ScalarValue::Binary(Some(bytes.clone()))),
        x => Err(DataFusionError::External(Box::new(Error::NotSupported(
            format!("Conversion from Value {x} to ScalarValue"),
        )))),
    }
}

/// Writes record batches as Parquet data files to an Iceberg table.
///
/// This is a convenience function that writes standard data files (not delete files)
/// to the specified Iceberg table. The function handles partitioning and file generation,
/// returning the metadata information needed for the next step of table operations.
///
/// # Arguments
/// * `table` - Reference to the Iceberg table to write to
/// * `batches` - Stream of record batches to write
/// * `context` - DataFusion task context for execution
/// * `branch` - Optional branch name to write to (defaults to main branch)
///
/// # Returns
/// A vector of `DataFile` metadata objects containing information about the written files
/// that can be used in subsequent table metadata operations.
///
/// # Errors
/// Returns `DataFusionError` if writing fails due to I/O errors, schema mismatches,
/// or other issues during the write process.
#[inline]
pub async fn write_parquet_data_files(
    table: &Table,
    batches: SendableRecordBatchStream,
    context: &Arc<TaskContext>,
    branch: Option<&str>,
) -> Result<Vec<DataFile>, DataFusionError> {
    write_parquet_files(table, batches, context, None, branch).await
}

/// Writes record batches as Parquet equality delete files to an Iceberg table.
///
/// This function creates equality delete files that mark rows for deletion based on
/// equality constraints on specific columns. The equality IDs specify which columns
/// are used for the equality comparison when applying the deletes.
///
/// # Arguments
/// * `table` - Reference to the Iceberg table to write delete files to
/// * `batches` - Stream of record batches containing the delete records
/// * `context` - DataFusion task context for execution
/// * `equality_ids` - Field IDs of columns used for equality-based deletion
/// * `branch` - Optional branch name to write to (defaults to main branch)
///
/// # Returns
/// A vector of `DataFile` metadata objects containing information about the written
/// delete files that can be used in subsequent table metadata operations.
///
/// # Errors
/// Returns `DataFusionError` if writing fails due to I/O errors, schema mismatches,
/// or other issues during the write process.
#[inline]
pub async fn write_parquet_equality_delete_files(
    table: &Table,
    batches: SendableRecordBatchStream,
    context: &Arc<TaskContext>,
    equality_ids: &[i32],
    branch: Option<&str>,
) -> Result<Vec<DataFile>, DataFusionError> {
    write_parquet_files(table, batches, context, Some(equality_ids), branch).await
}

#[instrument(name = "datafusion_iceberg::write_parquet_files", level = "debug", skip(table, batches, context), fields(
    table_identifier = %table.identifier(),
    branch = ?branch
))]
async fn write_parquet_files(
    table: &Table,
    batches: SendableRecordBatchStream,
    context: &Arc<TaskContext>,
    equality_ids: Option<&[i32]>,
    branch: Option<&str>,
) -> Result<Vec<DataFile>, DataFusionError> {
    let object_store = table.object_store();
    let metadata = table.metadata();

    // Get table schema and metadata
    let schema = table
        .current_schema()
        .map_err(DataFusionIcebergError::from)?;
    let arrow_schema = Arc::new(
        TryInto::<ArrowSchema>::try_into(schema.fields()).map_err(DataFusionIcebergError::from)?,
    );

    let partition_fields = metadata
        .current_partition_fields()
        .map_err(DataFusionIcebergError::from)?;

    let bucket = Bucket::from_path(&metadata.location).map_err(DataFusionIcebergError::from)?;

    let object_store_url = fake_object_store_url(&metadata.location);

    context.runtime_env().register_object_store(
        &object_store_url
            .as_str()
            .try_into()
            .map_err(Error::from)
            .map_err(DataFusionIcebergError::from)?,
        object_store.clone(),
    );

    let config = FileSinkConfig {
        original_url: metadata.location.clone(),
        object_store_url,
        file_group: FileGroup::new(vec![]),
        table_paths: vec![],
        output_schema: arrow_schema,
        table_partition_cols: Vec::new(),
        insert_op: InsertOp::Append,
        keep_partition_by_columns: false,
        file_extension: "parquet".to_string(),
        file_output_mode: FileOutputMode::SingleFile,
    };

    let global = context.session_config().options().execution.parquet.clone();

    let mut table_parquet_options = TableParquetOptions {
        global,
        ..Default::default()
    };
    table_parquet_options.set("compression", "zstd(3)")?;
    if metadata
        .properties
        .get(WRITE_METADATA_METRICS_DISTINCT_COUNTS_ENABLED)
        .is_some_and(|x| x == "true")
    {
        table_parquet_options.set(
            &format!("metadata::{ICEBERG_ESTIMATE_INT64_DISTINCT_COUNT_META_KEY}"),
            "true",
        )?;
    }

    let sink = ParquetSink::new(config, table_parquet_options);

    let (demux_task, file_receiver) = start_demuxer_task(metadata, batches, context)?;

    sink.spawn_writer_tasks_and_join(context, demux_task, file_receiver, object_store.clone())
        .await?;

    let files = sink.written();

    let mut datafiles = Vec::with_capacity(files.len());

    for (path, file) in files {
        let size = object_store
            .head(&path)
            .await
            .map_err(DataFusionIcebergError::from)?
            .size;
        datafiles.push(
            parquet_to_datafile(
                &(bucket.to_string() + "/" + path.as_ref()),
                size,
                &file,
                schema,
                &partition_fields,
                equality_ids,
                &metadata.properties,
            )
            .map_err(DataFusionIcebergError::from)?,
        );
    }
    Ok(datafiles)
}

pub(crate) fn start_demuxer_task(
    metadata: &TableMetadata,
    data: SendableRecordBatchStream,
    context: &Arc<TaskContext>,
) -> Result<
    (
        SpawnedTask<Result<(), DataFusionError>>,
        DemuxedStreamReceiver,
    ),
    DataFusionError,
> {
    let (tx, rx) = mpsc::unbounded_channel();
    let context = Arc::clone(context);
    let partition_spec = metadata
        .default_partition_spec()
        .map_err(DataFusionIcebergError::from)?
        .clone();
    let task = if partition_spec.fields().is_empty() {
        SpawnedTask::spawn({
            let location = metadata.location.clone();
            async move { row_count_demuxer(tx, data, context, &location).await }
        })
    } else {
        // There could be an arbitrarily large number of parallel hive style partitions being written to, so we cannot
        // bound this channel without risking a deadlock.
        SpawnedTask::spawn({
            let partition_spec = partition_spec.clone();
            let schema = metadata
                .current_schema()
                .map_err(DataFusionIcebergError::from)?
                .clone();
            let location = metadata.location.clone();
            let hash_map = metadata.properties.clone();
            async move {
                let partition_fields = table_metadata::partition_fields(&partition_spec, &schema)
                    .map_err(DataFusionIcebergError::from)?;
                partitions_demuxer(tx, data, &partition_fields, &hash_map, &location).await
            }
        })
    };

    Ok((task, rx))
}

async fn partitions_demuxer(
    partition_sender: mpsc::UnboundedSender<(FileMetadata, mpsc::Receiver<RecordBatch>)>,
    mut data: SendableRecordBatchStream,
    partition_fields: &[BoundPartitionField<'_>],
    table_properties: &HashMap<String, String>,
    table_location: &str,
) -> Result<(), DataFusionError> {
    let mut senders: LruCache<Vec<Value>, mpsc::Sender<RecordBatch>> = LruCache::unbounded();

    // Get partition column indices

    while let Some(batch) = data.next().await {
        let batch = batch?;

        // Limit the number of concurrent senders to avoid resource exhaustion
        if senders.len() > available_parallelism().unwrap().get() {
            if let Some((_, sender)) = senders.pop_lru() {
                drop(sender);
            }
        }

        for result in partition_record_batch(&batch, partition_fields)? {
            let (partition_values, batch) = result?;

            if let Some(sender) = senders.get_mut(&partition_values) {
                sender.send(batch).await.unwrap();
            } else {
                let (sender, reciever) = mpsc::channel(1);
                sender.send(batch).await.unwrap();
                senders.push(partition_values.clone(), sender);
                let partition_path = if table_properties
                    .get(WRITE_OBJECT_STORAGE_ENABLED)
                    .is_some_and(|x| x == "true")
                {
                    None
                } else {
                    Some(generate_partition_path(
                        partition_fields,
                        &partition_values,
                    )?)
                };
                let data_location = table_location.trim_end_matches('/').to_string() + "/data/";
                let path = generate_file_path(&data_location, partition_path);
                partition_sender
                    .send((file_metadata(path.into()), reciever))
                    .map_err(DataFusionIcebergError::from)?;
            };
        }
    }

    // Close all remaining senders
    while let Some((_, sender)) = senders.pop_lru() {
        drop(sender);
    }

    Ok(())
}

async fn row_count_demuxer(
    mut tx: mpsc::UnboundedSender<(
        FileMetadata,
        mpsc::Receiver<datafusion::arrow::array::RecordBatch>,
    )>,
    mut data: std::pin::Pin<Box<dyn RecordBatchStream + Send + 'static>>,
    context: Arc<TaskContext>,
    table_location: &str,
) -> Result<(), DataFusionError> {
    let exec_options = &context.session_config().options().execution;

    let max_rows_per_file = exec_options.soft_max_rows_per_output_file.get();
    let minimum_parallel_files = exec_options.minimum_parallel_output_files.get();

    let mut open_file_streams = Vec::with_capacity(minimum_parallel_files);

    let mut next_send_steam = 0;
    let mut row_counts = Vec::with_capacity(minimum_parallel_files);

    let data_location = table_location.trim_end_matches('/').to_string() + "/data/";

    while let Some(rb) = data.next().await.transpose()? {
        // ensure we have at least minimum_parallel_files open
        if open_file_streams.len() < minimum_parallel_files {
            open_file_streams.push(create_new_file_stream(&data_location, &mut tx)?);
            row_counts.push(0);
        } else if row_counts[next_send_steam] >= max_rows_per_file {
            row_counts[next_send_steam] = 0;
            open_file_streams[next_send_steam] = create_new_file_stream(&data_location, &mut tx)?;
        }
        row_counts[next_send_steam] += rb.num_rows();
        open_file_streams[next_send_steam]
            .send(rb)
            .await
            .map_err(|_| {
                DataFusionError::Execution("Error sending RecordBatch to file stream!".into())
            })?;

        next_send_steam = (next_send_steam + 1) % minimum_parallel_files;
    }
    Ok(())
}

/// Wrap a file path into the metadata DataFusion's file sink expects, with a fresh byte counter
fn file_metadata(path: Path) -> FileMetadata {
    FileMetadata {
        path,
        size: Arc::new(AtomicU64::new(0)),
    }
}

/// Helper for row count demuxer
fn create_new_file_stream(
    data_location: &str,
    tx: &mut mpsc::UnboundedSender<(FileMetadata, mpsc::Receiver<RecordBatch>)>,
) -> Result<mpsc::Sender<RecordBatch>, DataFusionError> {
    let file_path = generate_file_path(data_location, None);
    let (tx_file, rx_file) = mpsc::channel(1);
    tx.send((file_metadata(file_path.into()), rx_file))
        .map_err(|_| {
            DataFusionError::Execution("Error sending RecordBatch to file stream!".into())
        })?;
    Ok(tx_file)
}

#[derive(Debug, Default)]
struct PartitionDeleteFileIndex {
    pub equality_deletes: Vec<(ManifestPath, ManifestEntry)>,
}

#[cfg(test)]
mod tests {

    use datafusion::{
        arrow::array::Int64Array, execution::object_store::ObjectStoreUrl, prelude::SessionContext,
        scalar::ScalarValue,
    };
    use iceberg_rust::{
        catalog::tabular::Tabular,
        object_store::ObjectStoreBuilder,
        spec::{
            namespace::Namespace,
            partition::{PartitionField, Transform},
            schema::Schema,
            types::{PrimitiveType, StructField, Type},
        },
    };
    use iceberg_rust::{
        catalog::Catalog,
        spec::{
            partition::PartitionSpec,
            view_metadata::{Version, ViewRepresentation},
        },
        table::Table,
        view::View,
    };
    use iceberg_sql_catalog::SqlCatalog;

    use std::sync::Arc;

    use crate::{catalog::catalog::IcebergCatalog, table::fake_object_store_url, DataFusionTable};

    #[test]
    fn rejects_inconsistent_deletion_vector_metadata() {
        use std::collections::BTreeMap;

        use iceberg_rust::spec::{
            manifest::{Content, DataFile, FileFormat, ManifestEntry, Status},
            table_metadata::FormatVersion,
            values::Struct,
        };

        let make_entry = |content_offset| {
            let data_file = DataFile::builder()
                .with_content(Content::PositionDeletes)
                .with_file_path("/deletes/broken.puffin".to_string())
                .with_file_format(FileFormat::Parquet)
                .with_partition(Struct {
                    fields: Vec::new(),
                    lookup: BTreeMap::new(),
                })
                .with_record_count(1)
                .with_file_size_in_bytes(1)
                .with_column_sizes(None)
                .with_value_counts(None)
                .with_null_value_counts(None)
                .with_nan_value_counts(None)
                .with_distinct_counts(None)
                .with_lower_bounds(None)
                .with_upper_bounds(None)
                .with_referenced_data_file(Some("/data/a.parquet".to_string()))
                .with_content_offset(content_offset)
                .build()
                .unwrap();
            ManifestEntry::builder()
                .with_format_version(FormatVersion::V3)
                .with_status(Status::Added)
                .with_data_file(data_file)
                .build()
                .unwrap()
        };

        assert!(!super::is_v3_deletion_vector(&make_entry(None)).unwrap());

        let error = super::is_v3_deletion_vector(&make_entry(Some(0))).unwrap_err();
        assert!(error
            .to_string()
            .contains("inconsistent deletion-vector metadata"));
    }

    /// End-to-end at the physical-plan level: a real `ParquetSource` scan
    /// configured exactly as `table_scan` does for the DV path — with the
    /// row-number virtual column and predicate pushdown — feeding
    /// `IcebergDvExec`. Proves that (a) the Parquet reader materializes true
    /// absolute row numbers even after pushdown drops rows, and (b) the DV
    /// filter deletes by those true positions and strips the internal columns,
    /// also when the file names the column differently from the table.
    #[tokio::test]
    async fn row_number_virtual_column_drives_dv_filter_with_pushdown() {
        use datafusion::arrow::array::{Int64Array, RecordBatch};
        use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
        use datafusion::datasource::file_format::{parquet::ParquetFormat, FileFormat};
        use datafusion::datasource::listing::PartitionedFile;
        use datafusion::datasource::physical_plan::{
            parquet::source::ParquetSource, FileGroup, FileScanConfigBuilder,
        };
        use datafusion::datasource::table_schema::TableSchema;
        use datafusion::logical_expr::Operator;
        use datafusion::parquet::arrow::{ArrowWriter, RowNumber};
        use datafusion::parquet::file::properties::WriterProperties;
        use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
        use datafusion::physical_plan::{collect, PhysicalExpr};
        use iceberg_rust::spec::{deletion_vector::DeletionVector, util};
        use object_store::{memory::InMemory, path::Path as ObjPath, ObjectStoreExt, PutPayload};
        use roaring::RoaringTreemap;
        use std::collections::HashMap;

        use super::{
            dv_exec, field_id_expr_adapter, DATA_FILE_PATH_COLUMN, PARQUET_FIELD_ID_META_KEY,
            ROW_NUMBER_COLUMN,
        };

        // The file's column has the table's name, then an older name with the same field id: the
        // field-id adapter (as `table_scan` installs it) must resolve it in both cases.
        for file_column in ["v", "v_old"] {
            // A single data file with 8 rows; row numbers are 0..8.
            let id_field = |name: &str| {
                Field::new(name, DataType::Int64, false)
                    .with_metadata([(PARQUET_FIELD_ID_META_KEY.to_string(), "1".to_string())])
            };
            let file_schema = Arc::new(ArrowSchema::new(vec![id_field(file_column)]));
            // The table names field id 1 `v`, whatever the file calls it.
            let table_file_schema = Arc::new(ArrowSchema::new(vec![id_field("v")]));
            let batch = RecordBatch::try_new(
                file_schema.clone(),
                vec![Arc::new(Int64Array::from(vec![
                    0i64, 10, 20, 30, 40, 50, 60, 70,
                ]))],
            )
            .unwrap();
            // Two row groups of 4 rows each so a predicate can prune the first one
            // by statistics, forcing the surviving rows to carry non-zero-based row
            // numbers.
            let mut buf: Vec<u8> = Vec::new();
            {
                let props = WriterProperties::builder()
                    .set_max_row_group_row_count(Some(4))
                    .build();
                let mut writer =
                    ArrowWriter::try_new(&mut buf, file_schema.clone(), Some(props)).unwrap();
                writer.write(&batch).unwrap();
                writer.close().unwrap();
            }
            let size = buf.len() as u64;
            let data_path = &format!("data/{file_column}.parquet");

            let store = Arc::new(InMemory::new());
            store
                .put(&ObjPath::from(data_path.as_str()), PutPayload::from(buf))
                .await
                .unwrap();

            let object_store_url = fake_object_store_url("memory:///dv_row_number");
            let ctx = SessionContext::new();
            ctx.runtime_env()
                .register_object_store(object_store_url.as_ref(), store);

            // Builds a fresh scan plan configured exactly as the DV path does:
            // file cols + `__data_file_path` partition col + row-number virtual col
            // (index 2), with `v >= 40` pushed into the reader so the first row
            // group (values 0..30) is pruned by statistics and only positions 4..8
            // survive — carrying their true row numbers.
            let build_scan = || async {
                let table_schema = TableSchema::builder(table_file_schema.clone())
                    .with_table_partition_cols(vec![Arc::new(Field::new(
                        DATA_FILE_PATH_COLUMN,
                        DataType::Utf8,
                        false,
                    ))])
                    .with_virtual_columns(vec![Arc::new(
                        Field::new(ROW_NUMBER_COLUMN, DataType::Int64, false)
                            .with_extension_type(RowNumber),
                    )])
                    .build();
                let predicate: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("v", 0)),
                    Operator::GtEq,
                    Arc::new(Literal::new(ScalarValue::Int64(Some(40)))),
                ));
                let source = ParquetSource::new(table_schema)
                    .with_predicate(predicate)
                    .with_pushdown_filters(true);
                let mut file = PartitionedFile::new(data_path.to_string(), size);
                file.partition_values = vec![ScalarValue::Utf8(Some(data_path.to_string()))];
                let file_scan_config =
                    FileScanConfigBuilder::new(object_store_url.clone(), Arc::new(source))
                        .with_file_group(FileGroup::new(vec![file]))
                        .with_projection_indices(Some(vec![0usize, 1, 2]))
                        .unwrap()
                        .with_expr_adapter(field_id_expr_adapter())
                        .build();
                ParquetFormat::default()
                    .create_physical_plan(&ctx.state(), file_scan_config)
                    .await
                    .unwrap()
            };

            // (a) The raw scan emits the surviving rows with their TRUE row numbers.
            let task_ctx = ctx.task_ctx();
            let raw = collect(build_scan().await, task_ctx.clone()).await.unwrap();
            let row_number_idx = raw[0].schema().index_of(ROW_NUMBER_COLUMN).unwrap();
            let v: Vec<i64> = raw
                .iter()
                .flat_map(|b| {
                    b.column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .iter()
                        .map(|x| x.unwrap())
                        .collect::<Vec<_>>()
                })
                .collect();
            let positions: Vec<i64> = raw
                .iter()
                .flat_map(|b| {
                    b.column(row_number_idx)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .iter()
                        .map(|x| x.unwrap())
                        .collect::<Vec<_>>()
                })
                .collect();
            assert_eq!(v, vec![40, 50, 60, 70]);
            assert_eq!(
                positions,
                vec![4, 5, 6, 7],
                "row numbers must be the true file positions after the first row group is pruned"
            );

            // (b) The DV deletes absolute position 5 (value 50). The internal
            // columns are stripped, leaving just `v`.
            let mut dvs = HashMap::new();
            let mut tm = RoaringTreemap::new();
            tm.insert(5);
            dvs.insert(util::strip_prefix(data_path), DeletionVector::from(tm));
            let dv_plan = Arc::new(
                dv_exec::IcebergDvExec::try_new(
                    build_scan().await,
                    Arc::new(dvs),
                    DATA_FILE_PATH_COLUMN,
                    ROW_NUMBER_COLUMN,
                    /* strip_path_col */ true,
                )
                .unwrap(),
            );
            let filtered = collect(dv_plan, task_ctx).await.unwrap();
            assert_eq!(filtered[0].num_columns(), 1, "internal columns stripped");
            let kept: Vec<i64> = filtered
                .iter()
                .flat_map(|b| {
                    b.column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .iter()
                        .map(|x| x.unwrap())
                        .collect::<Vec<_>>()
                })
                .collect();
            assert_eq!(kept, vec![40, 60, 70]);
        }
    }

    #[tokio::test]
    pub async fn test_datafusion_table_insert() {
        let object_store = ObjectStoreBuilder::memory();

        let catalog: Arc<dyn Catalog> = Arc::new(
            SqlCatalog::new("sqlite://", "test", object_store)
                .await
                .unwrap(),
        );

        let schema = Schema::builder()
            .with_struct_field(StructField {
                id: 1,
                name: "id".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Long),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .with_struct_field(StructField {
                id: 2,
                name: "customer_id".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Long),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .with_struct_field(StructField {
                id: 3,
                name: "product_id".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Long),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .with_struct_field(StructField {
                id: 4,
                name: "date".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Date),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .with_struct_field(StructField {
                id: 5,
                name: "amount".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Int),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .build()
            .unwrap();

        let table = Table::builder()
            .with_name("orders")
            .with_location("memory:///test/orders")
            .with_schema(schema)
            .build(&["test".to_owned()], catalog)
            .await
            .expect("Failed to create table");

        let table = Arc::new(DataFusionTable::from(table));

        let ctx = SessionContext::new();

        ctx.register_table("orders", table.clone()).unwrap();

        let insert_result = ctx
            .sql(
                "INSERT INTO orders (id, customer_id, product_id, date, amount) VALUES
                (1, 1, 1, '2020-01-01', 1),
                (2, 2, 1, '2020-01-01', 1),
                (3, 3, 1, '2020-01-01', 3),
                (4, 1, 2, '2020-02-02', 1),
                (5, 1, 1, '2020-02-02', 2),
                (6, 3, 3, '2020-02-02', 3);",
            )
            .await
            .expect("Failed to create query plan for insert")
            .collect()
            .await
            .expect("Failed to insert values into table");
        assert_eq!(
            ScalarValue::try_from_array(insert_result[0].column(0), 0).unwrap(),
            ScalarValue::UInt64(Some(6))
        );

        let batches = ctx
            .sql("select product_id, sum(amount) from orders where customer_id = 1 group by product_id;")
            .await
            .expect("Failed to create plan for select")
            .collect()
            .await
            .expect("Failed to execute select query");

        for batch in batches {
            if batch.num_rows() != 0 {
                let (product_ids, amounts) = (
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap(),
                    batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap(),
                );
                for (product_id, amount) in product_ids.iter().zip(amounts) {
                    if product_id.unwrap() == 1 {
                        assert_eq!(amount.unwrap(), 3)
                    } else if product_id.unwrap() == 2 {
                        assert_eq!(amount.unwrap(), 1)
                    } else if product_id.unwrap() == 3 {
                        assert_eq!(amount.unwrap(), 0)
                    } else {
                        panic!("Unexpected order id")
                    }
                }
            }
        }

        ctx.sql(
            "INSERT INTO orders (id, customer_id, product_id, date, amount) VALUES
                (7, 1, 3, '2020-01-03', 1),
                (8, 2, 1, '2020-01-03', 2),
                (9, 2, 2, '2020-01-03', 1);",
        )
        .await
        .expect("Failed to create query plan for insert")
        .collect()
        .await
        .expect("Failed to insert values into table");

        ctx.sql(
            "INSERT INTO orders (id, customer_id, product_id, date, amount) VALUES
                (10, 1, 2, '2020-01-04', 3),
                (11, 3, 1, '2020-01-04', 2),
                (12, 2, 3, '2020-01-04', 1);",
        )
        .await
        .expect("Failed to create query plan for insert")
        .collect()
        .await
        .expect("Failed to insert values into table");

        ctx.sql(
            "INSERT INTO orders (id, customer_id, product_id, date, amount) VALUES
                (13, 1, 1, '2020-01-05', 4),
                (14, 3, 2, '2020-01-05', 2),
                (15, 2, 3, '2020-01-05', 3);",
        )
        .await
        .expect("Failed to create query plan for insert")
        .collect()
        .await
        .expect("Failed to insert values into table");

        ctx.sql(
            "INSERT INTO orders (id, customer_id, product_id, date, amount) VALUES
                (16, 2, 3, '2020-01-05', 3),
                (17, 1, 3, '2020-01-06', 1),
                (18, 2, 1, '2020-01-06', 2);",
        )
        .await
        .expect("Failed to create query plan for insert")
        .collect()
        .await
        .expect("Failed to insert values into table");

        ctx.sql(
            "INSERT INTO orders (id, customer_id, product_id, date, amount) VALUES
                (19, 2, 2, '2020-01-06', 1),
                (20, 1, 2, '2020-01-07', 3),
                (21, 3, 1, '2020-01-07', 2);",
        )
        .await
        .expect("Failed to create query plan for insert")
        .collect()
        .await
        .expect("Failed to insert values into table");

        ctx.sql(
            "INSERT INTO orders (id, customer_id, product_id, date, amount) VALUES
                (21, 3, 1, '2020-01-07', 2),
                (22, 2, 3, '2020-01-07', 1),
                (23, 1, 1, '2020-01-08', 4),
                (24, 3, 2, '2020-01-08', 2),
                (25, 2, 3, '2020-01-08', 3);",
        )
        .await
        .expect("Failed to create query plan for insert")
        .collect()
        .await
        .expect("Failed to insert values into table");

        let batches = ctx
            .sql("select product_id, sum(amount) from orders where customer_id = 1 group by product_id;")
            .await
            .expect("Failed to create plan for select")
            .collect()
            .await
            .expect("Failed to execute select query");

        for batch in batches {
            if batch.num_rows() != 0 {
                let (product_ids, amounts) = (
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap(),
                    batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap(),
                );
                for (product_id, amount) in product_ids.iter().zip(amounts) {
                    match product_id.unwrap() {
                        1 => assert_eq!(amount.unwrap(), 11),
                        2 => assert_eq!(amount.unwrap(), 7),
                        3 => assert_eq!(amount.unwrap(), 2),
                        _ => panic!("Unexpected order id"),
                    }
                }
            }
        }

        let table = if let Tabular::Table(table) = table.tabular.read().unwrap().clone() {
            table
        } else {
            panic!()
        };
        assert_eq!(table.manifests(None, None).await.unwrap().len(), 2);
    }

    #[tokio::test]
    pub async fn test_datafusion_table_insert_partitioned() {
        let object_store = ObjectStoreBuilder::memory();

        let catalog: Arc<dyn Catalog> = Arc::new(
            SqlCatalog::new("sqlite://", "test", object_store)
                .await
                .unwrap(),
        );

        let schema = Schema::builder()
            .with_struct_field(StructField {
                id: 1,
                name: "id".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Long),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .with_struct_field(StructField {
                id: 2,
                name: "customer_id".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Long),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .with_struct_field(StructField {
                id: 3,
                name: "product_id".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Long),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .with_struct_field(StructField {
                id: 4,
                name: "date".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Date),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .with_struct_field(StructField {
                id: 5,
                name: "amount".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Int),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .build()
            .unwrap();

        let partition_spec = PartitionSpec::builder()
            .with_partition_field(PartitionField::new(4, 1000, "day", Transform::Day))
            .build()
            .expect("Failed to create partition spec");

        let table = Table::builder()
            .with_name("orders")
            .with_location("/test/orders")
            .with_schema(schema)
            .with_partition_spec(partition_spec)
            .build(&["test".to_owned()], catalog)
            .await
            .expect("Failed to create table");

        let table = Arc::new(DataFusionTable::from(table));

        let ctx = SessionContext::new();

        ctx.register_table("orders", table.clone()).unwrap();

        ctx.sql(
            "INSERT INTO orders (id, customer_id, product_id, date, amount) VALUES
                (1, 1, 1, '2020-01-01', 1),
                (2, 2, 1, '2020-01-01', 1),
                (3, 3, 1, '2020-01-01', 3),
                (4, 1, 2, '2020-02-02', 1),
                (5, 1, 1, '2020-02-02', 2),
                (6, 3, 3, '2020-02-02', 3);",
        )
        .await
        .expect("Failed to create query plan for insert")
        .collect()
        .await
        .expect("Failed to insert values into table");

        let batches = ctx
            .sql("select product_id, sum(amount) from orders where customer_id = 1 group by product_id;")
            .await
            .expect("Failed to create plan for select")
            .collect()
            .await
            .expect("Failed to execute select query");

        for batch in batches {
            if batch.num_rows() != 0 {
                let (product_ids, amounts) = (
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap(),
                    batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap(),
                );
                for (product_id, amount) in product_ids.iter().zip(amounts) {
                    if product_id.unwrap() == 1 {
                        assert_eq!(amount.unwrap(), 3)
                    } else if product_id.unwrap() == 2 {
                        assert_eq!(amount.unwrap(), 1)
                    } else if product_id.unwrap() == 3 {
                        assert_eq!(amount.unwrap(), 0)
                    } else {
                        panic!("Unexpected order id")
                    }
                }
            }
        }

        ctx.sql(
            "INSERT INTO orders (id, customer_id, product_id, date, amount) VALUES
                (7, 1, 3, '2020-01-03', 1),
                (8, 2, 1, '2020-01-03', 2),
                (9, 2, 2, '2020-01-03', 1),
                (10, 1, 2, '2020-01-04', 3),
                (11, 3, 1, '2020-01-04', 2),
                (12, 2, 3, '2020-01-04', 1),
                (13, 1, 1, '2020-01-05', 4),
                (14, 3, 2, '2020-01-05', 2),
                (15, 2, 3, '2020-01-05', 3),
                (16, 2, 3, '2020-01-05', 3),
                (17, 1, 3, '2020-01-06', 1),
                (18, 2, 1, '2020-01-06', 2),
                (19, 2, 2, '2020-01-06', 1),
                (20, 1, 2, '2020-01-07', 3),
                (21, 3, 1, '2020-01-07', 2),
                (22, 2, 3, '2020-01-07', 1),
                (23, 1, 1, '2020-01-08', 4),
                (24, 3, 2, '2020-01-08', 2),
                (25, 2, 3, '2020-01-08', 3);",
        )
        .await
        .expect("Failed to create query plan for insert")
        .collect()
        .await
        .expect("Failed to insert values into table");

        let batches = ctx
            .sql("select product_id, sum(amount) from orders where customer_id = 1 group by product_id;")
            .await
            .expect("Failed to create plan for select")
            .collect()
            .await
            .expect("Failed to execute select query");

        for batch in batches {
            if batch.num_rows() != 0 {
                let (product_ids, amounts) = (
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap(),
                    batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap(),
                );
                for (product_id, amount) in product_ids.iter().zip(amounts) {
                    match product_id.unwrap() {
                        1 => assert_eq!(amount.unwrap(), 11),
                        2 => assert_eq!(amount.unwrap(), 7),
                        3 => assert_eq!(amount.unwrap(), 2),
                        _ => panic!("Unexpected order id"),
                    }
                }
            }
        }

        let table = if let Tabular::Table(table) = table.tabular.read().unwrap().clone() {
            table
        } else {
            panic!();
        };
        assert_eq!(table.manifests(None, None).await.unwrap().len(), 2);
    }

    #[tokio::test]
    pub async fn test_datafusion_table_insert_timestamptz_partitioned() {
        let object_store = ObjectStoreBuilder::memory();

        let catalog: Arc<dyn Catalog> = Arc::new(
            SqlCatalog::new("sqlite://", "test", object_store)
                .await
                .unwrap(),
        );

        let schema = Schema::builder()
            .with_struct_field(StructField {
                id: 1,
                name: "id".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Long),
                initial_default: None,
                write_default: None,
                doc: None,
            })
            .with_struct_field(StructField {
                id: 2,
                name: "customer_id".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Long),
                initial_default: None,
                write_default: None,
                doc: None,
            })
            .with_struct_field(StructField {
                id: 3,
                name: "product_id".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Long),
                initial_default: None,
                write_default: None,
                doc: None,
            })
            .with_struct_field(StructField {
                id: 4,
                name: "created_at".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Timestamptz),
                initial_default: None,
                write_default: None,
                doc: None,
            })
            .with_struct_field(StructField {
                id: 5,
                name: "amount".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Int),
                initial_default: None,
                write_default: None,
                doc: None,
            })
            .build()
            .unwrap();

        let partition_spec = PartitionSpec::builder()
            .with_partition_field(PartitionField::new(4, 1000, "hour", Transform::Hour))
            .build()
            .expect("Failed to create partition spec");

        let table = Table::builder()
            .with_name("orders")
            .with_location("/test/orders")
            .with_schema(schema)
            .with_partition_spec(partition_spec)
            .build(&["test".to_owned()], catalog)
            .await
            .expect("Failed to create table");

        let table = Arc::new(DataFusionTable::from(table));

        let ctx = SessionContext::new();

        ctx.register_table("orders", table.clone()).unwrap();

        ctx.sql(
            "INSERT INTO orders (id, customer_id, product_id, created_at, amount) VALUES
                (1, 1, 1, '2020-01-01 00:30:00+01', 1),
                (2, 2, 1, '2020-01-01 00:30:00+01', 1),
                (3, 3, 1, '2020-01-01 00:30:00+01', 3),
                (4, 1, 2, '2020-01-01 01:30:00+01', 1),
                (5, 1, 1, '2020-01-01 01:30:00+01', 2),
                (6, 3, 3, '2020-01-01 01:30:00+01', 3);",
        )
        .await
        .expect("Failed to create query plan for insert")
        .collect()
        .await
        .expect("Failed to insert values into table");

        let batches = ctx
            .sql("select product_id, sum(amount) from orders where customer_id = 1 group by product_id;")
            .await
            .expect("Failed to create plan for select")
            .collect()
            .await
            .expect("Failed to execute select query");

        for batch in batches {
            if batch.num_rows() != 0 {
                let (product_ids, amounts) = (
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap(),
                    batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap(),
                );
                for (product_id, amount) in product_ids.iter().zip(amounts) {
                    if product_id.unwrap() == 1 {
                        assert_eq!(amount.unwrap(), 3)
                    } else if product_id.unwrap() == 2 {
                        assert_eq!(amount.unwrap(), 1)
                    } else if product_id.unwrap() == 3 {
                        assert_eq!(amount.unwrap(), 0)
                    } else {
                        panic!("Unexpected order id")
                    }
                }
            }
        }

        ctx.sql(
            "INSERT INTO orders (id, customer_id, product_id, created_at, amount) VALUES
                (7,  1, 3, '2020-01-01 02:00:00+01', 1),
                (8,  2, 1, '2020-01-01 02:00:00+01', 2),
                (9,  2, 2, '2020-01-01 02:00:00+01', 1),
                (10, 1, 2, '2020-01-01 03:00:00+01', 3),
                (11, 3, 1, '2020-01-01 03:00:00+01', 2),
                (12, 2, 3, '2020-01-01 03:00:00+01', 1),
                (13, 1, 1, '2020-01-01 04:00:00+01', 4),
                (14, 3, 2, '2020-01-01 04:00:00+01', 2),
                (15, 2, 3, '2020-01-01 04:00:00+01', 3),
                (16, 2, 3, '2020-01-01 04:00:00+01', 3),
                (17, 1, 3, '2020-01-01 05:00:00+01', 1),
                (18, 2, 1, '2020-01-01 05:00:00+01', 2),
                (19, 2, 2, '2020-01-01 05:00:00+01', 1),
                (20, 1, 2, '2020-01-01 06:00:00+01', 3),
                (21, 3, 1, '2020-01-01 06:00:00+01', 2),
                (22, 2, 3, '2020-01-01 06:00:00+01', 1),
                (23, 1, 1, '2020-01-01 07:00:00+01', 4),
                (24, 3, 2, '2020-01-01 07:00:00+01', 2),
                (25, 2, 3, '2020-01-01 07:00:00+01', 3);",
        )
        .await
        .expect("Failed to create query plan for insert")
        .collect()
        .await
        .expect("Failed to insert values into table");

        let batches = ctx
            .sql("select product_id, sum(amount) from orders where customer_id = 1 group by product_id;")
            .await
            .expect("Failed to create plan for select")
            .collect()
            .await
            .expect("Failed to execute select query");

        for batch in batches {
            if batch.num_rows() != 0 {
                let (product_ids, amounts) = (
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap(),
                    batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap(),
                );
                for (product_id, amount) in product_ids.iter().zip(amounts) {
                    match product_id.unwrap() {
                        1 => assert_eq!(amount.unwrap(), 11),
                        2 => assert_eq!(amount.unwrap(), 7),
                        3 => assert_eq!(amount.unwrap(), 2),
                        _ => panic!("Unexpected order id"),
                    }
                }
            }
        }

        let table = if let Tabular::Table(table) = table.tabular.read().unwrap().clone() {
            table
        } else {
            panic!();
        };
        assert_eq!(table.manifests(None, None).await.unwrap().len(), 2);
    }

    #[tokio::test]
    pub async fn test_datafusion_table_insert_truncate_partitioned() {
        let object_store = ObjectStoreBuilder::memory();

        let catalog: Arc<dyn Catalog> = Arc::new(
            SqlCatalog::new("sqlite://", "test", object_store)
                .await
                .unwrap(),
        );

        let schema = Schema::builder()
            .with_struct_field(StructField {
                id: 1,
                name: "id".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Long),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .with_struct_field(StructField {
                id: 2,
                name: "customer_id".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Long),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .with_struct_field(StructField {
                id: 3,
                name: "product_id".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Long),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .with_struct_field(StructField {
                id: 4,
                name: "date".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Date),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .with_struct_field(StructField {
                id: 5,
                name: "amount".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Int),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .build()
            .unwrap();

        let partition_spec = PartitionSpec::builder()
            .with_partition_field(PartitionField::new(
                2,
                1000,
                "customer_id_truncate",
                Transform::Truncate(2),
            ))
            .build()
            .expect("Failed to create partition spec");

        let table = Table::builder()
            .with_name("orders")
            .with_location("/test/orders")
            .with_schema(schema)
            .with_partition_spec(partition_spec)
            .build(&["test".to_owned()], catalog)
            .await
            .expect("Failed to create table");

        let table = Arc::new(DataFusionTable::from(table));

        let ctx = SessionContext::new();

        ctx.register_table("orders", table.clone()).unwrap();

        ctx.sql(
            "INSERT INTO orders (id, customer_id, product_id, date, amount) VALUES
                (1, 123, 1, '2020-01-01', 1),
                (2, 234, 1, '2020-01-01', 1),
                (3, 345, 1, '2020-01-01', 3),
                (4, 123, 2, '2020-02-02', 1),
                (5, 123, 1, '2020-02-02', 2),
                (6, 345, 3, '2020-02-02', 3);",
        )
        .await
        .expect("Failed to create query plan for insert")
        .collect()
        .await
        .expect("Failed to insert values into table");

        let batches = ctx
            .sql("select product_id, sum(amount) from orders where customer_id = 123 group by product_id;")
            .await
            .expect("Failed to create plan for select")
            .collect()
            .await
            .expect("Failed to execute select query");

        for batch in batches {
            if batch.num_rows() != 0 {
                let (product_ids, amounts) = (
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap(),
                    batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap(),
                );
                for (product_id, amount) in product_ids.iter().zip(amounts) {
                    if product_id.unwrap() == 1 {
                        assert_eq!(amount.unwrap(), 3)
                    } else if product_id.unwrap() == 2 {
                        assert_eq!(amount.unwrap(), 1)
                    } else if product_id.unwrap() == 3 {
                        assert_eq!(amount.unwrap(), 0)
                    } else {
                        panic!("Unexpected order id")
                    }
                }
            }
        }

        ctx.sql(
            "INSERT INTO orders (id, customer_id, product_id, date, amount) VALUES
                (7, 123, 3, '2020-01-03', 1),
                (8, 234, 1, '2020-01-03', 2),
                (9, 234, 2, '2020-01-03', 1),
                (10, 123, 2, '2020-01-04', 3),
                (11, 345, 1, '2020-01-04', 2),
                (12, 234, 3, '2020-01-04', 1),
                (13, 123, 1, '2020-01-05', 4),
                (14, 345, 2, '2020-01-05', 2),
                (15, 234, 3, '2020-01-05', 3),
                (16, 234, 3, '2020-01-05', 3),
                (17, 123, 3, '2020-01-06', 1),
                (18, 234, 1, '2020-01-06', 2),
                (19, 234, 2, '2020-01-06', 1),
                (20, 123, 2, '2020-01-07', 3),
                (21, 345, 1, '2020-01-07', 2),
                (22, 234, 3, '2020-01-07', 1),
                (23, 123, 1, '2020-01-08', 4),
                (24, 345, 2, '2020-01-08', 2),
                (25, 234, 3, '2020-01-08', 3);",
        )
        .await
        .expect("Failed to create query plan for insert")
        .collect()
        .await
        .expect("Failed to insert values into table");

        let batches = ctx
            .sql("select product_id, sum(amount) from orders where customer_id = 123 group by product_id;")
            .await
            .expect("Failed to create plan for select")
            .collect()
            .await
            .expect("Failed to execute select query");

        for batch in batches {
            if batch.num_rows() != 0 {
                let (product_ids, amounts) = (
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap(),
                    batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap(),
                );
                for (product_id, amount) in product_ids.iter().zip(amounts) {
                    match product_id.unwrap() {
                        1 => assert_eq!(amount.unwrap(), 11),
                        2 => assert_eq!(amount.unwrap(), 7),
                        3 => assert_eq!(amount.unwrap(), 2),
                        _ => panic!("Unexpected order id"),
                    }
                }
            }
        }

        let table = if let Tabular::Table(table) = table.tabular.read().unwrap().clone() {
            table
        } else {
            panic!();
        };
        assert_eq!(table.manifests(None, None).await.unwrap().len(), 2);
    }

    #[tokio::test]
    pub async fn test_datafusion_table_branch_insert() {
        let object_store = ObjectStoreBuilder::memory();

        let catalog: Arc<dyn Catalog> = Arc::new(
            SqlCatalog::new("sqlite://", "iceberg", object_store)
                .await
                .unwrap(),
        );

        catalog
            .create_namespace(&Namespace::try_new(&["test".to_owned()]).unwrap(), None)
            .await
            .unwrap();

        let schema = Schema::builder()
            .with_struct_field(StructField {
                id: 1,
                name: "id".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Long),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .with_struct_field(StructField {
                id: 2,
                name: "customer_id".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Long),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .with_struct_field(StructField {
                id: 3,
                name: "product_id".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Long),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .with_struct_field(StructField {
                id: 4,
                name: "date".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Date),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .with_struct_field(StructField {
                id: 5,
                name: "amount".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Int),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .build()
            .unwrap();

        let partition_spec = PartitionSpec::builder()
            .with_partition_field(PartitionField::new(4, 1000, "day", Transform::Day))
            .build()
            .expect("Failed to create partition spec");

        Table::builder()
            .with_name("orders")
            .with_location("/test/orders")
            .with_schema(schema)
            .with_partition_spec(partition_spec)
            .build(&["test".to_owned()], catalog.clone())
            .await
            .expect("Failed to create table");

        // Datafusion

        let datafusion_catalog = Arc::new(
            IcebergCatalog::new(catalog.clone(), Some("dev"))
                .await
                .expect("Failed to create datafusion catalog"),
        );

        let ctx = SessionContext::new();

        ctx.register_catalog("iceberg", datafusion_catalog);

        ctx.sql(
            "INSERT INTO iceberg.test.orders (id, customer_id, product_id, date, amount) VALUES
                (1, 1, 1, '2020-01-01', 1),
                (2, 2, 1, '2020-01-01', 1),
                (3, 3, 1, '2020-01-01', 3),
                (4, 1, 2, '2020-02-02', 1),
                (5, 1, 1, '2020-02-02', 2),
                (6, 3, 3, '2020-02-02', 3);",
        )
        .await
        .expect("Failed to create query plan for insert")
        .collect()
        .await
        .expect("Failed to insert values into table");

        let batches = ctx
            .sql("select product_id, sum(amount) from iceberg.test.orders group by product_id;")
            .await
            .expect("Failed to create plan for select")
            .collect()
            .await
            .expect("Failed to execute select query");

        for batch in batches {
            if batch.num_rows() != 0 {
                let (product_ids, amounts) = (
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap(),
                    batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap(),
                );
                for (product_id, amount) in product_ids.iter().zip(amounts) {
                    if product_id.unwrap() == 1 {
                        assert_eq!(amount.unwrap(), 7)
                    } else if product_id.unwrap() == 2 {
                        assert_eq!(amount.unwrap(), 1)
                    } else if product_id.unwrap() == 3 {
                        assert_eq!(amount.unwrap(), 3)
                    } else {
                        panic!("Unexpected order id")
                    }
                }
            }
        }

        ctx.sql(
            "INSERT INTO iceberg.test.orders (id, customer_id, product_id, date, amount) VALUES
                (7, 1, 3, '2020-01-03', 1),
                (8, 2, 1, '2020-01-03', 2),
                (9, 2, 2, '2020-01-03', 1);",
        )
        .await
        .expect("Failed to create query plan for insert")
        .collect()
        .await
        .expect("Failed to insert values into table");

        let batches = ctx
            .sql("select product_id, sum(amount) from iceberg.test.orders group by product_id;")
            .await
            .expect("Failed to create plan for select")
            .collect()
            .await
            .expect("Failed to execute select query");

        for batch in batches {
            if batch.num_rows() != 0 {
                let (product_ids, amounts) = (
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap(),
                    batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap(),
                );
                for (product_id, amount) in product_ids.iter().zip(amounts) {
                    if product_id.unwrap() == 1 {
                        assert_eq!(amount.unwrap(), 9)
                    } else if product_id.unwrap() == 2 {
                        assert_eq!(amount.unwrap(), 2)
                    } else if product_id.unwrap() == 3 {
                        assert_eq!(amount.unwrap(), 4)
                    } else {
                        panic!("Unexpected order id")
                    }
                }
            }
        }
    }

    #[tokio::test]
    pub async fn test_datafusion_view_scan() {
        let object_store = ObjectStoreBuilder::memory();

        let catalog: Arc<dyn Catalog> = Arc::new(
            SqlCatalog::new("sqlite://", "test", object_store)
                .await
                .unwrap(),
        );

        let schema = Schema::builder()
            .with_struct_field(StructField {
                id: 1,
                name: "id".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Long),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .with_struct_field(StructField {
                id: 2,
                name: "customer_id".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Long),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .with_struct_field(StructField {
                id: 3,
                name: "product_id".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Long),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .with_struct_field(StructField {
                id: 4,
                name: "date".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Date),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .with_struct_field(StructField {
                id: 5,
                name: "amount".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Int),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .build()
            .unwrap();
        let partition_spec = PartitionSpec::builder()
            .with_partition_field(PartitionField::new(4, 1000, "day", Transform::Day))
            .build()
            .expect("Failed to create partition spec");

        let table = Table::builder()
            .with_name("orders")
            .with_location("/test/orders")
            .with_schema(schema)
            .with_partition_spec(partition_spec)
            .build(&["schema".to_owned()], catalog.clone())
            .await
            .expect("Failed to create table");

        let table = Arc::new(DataFusionTable::from(table));

        let ctx = SessionContext::new();

        ctx.register_table("orders", table).unwrap();

        ctx.sql(
            "INSERT INTO orders (id, customer_id, product_id, date, amount) VALUES
                (1, 1, 1, '2020-01-01', 1),
                (2, 2, 1, '2020-01-01', 1),
                (3, 3, 1, '2020-01-01', 3),
                (4, 1, 2, '2020-02-02', 1),
                (5, 1, 1, '2020-02-02', 2),
                (6, 3, 3, '2020-02-02', 3),
                (7, 1, 3, '2020-01-03', 1),
                (8, 2, 1, '2020-01-03', 2),
                (9, 2, 2, '2020-01-03', 1);",
        )
        .await
        .expect("Failed to create query plan for insert")
        .collect()
        .await
        .expect("Failed to insert values into table");

        let view_schema = Schema::builder()
            .with_struct_field(StructField {
                id: 3,
                name: "product_id".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Long),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .with_struct_field(StructField {
                id: 5,
                name: "amount".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Int),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .build()
            .unwrap();

        let view = View::builder()
            .with_name("orders_view")
            .with_location("test/orders_view")
            .with_schema(view_schema)
            .with_view_version(
                Version::builder()
                    .with_representation(ViewRepresentation::sql(
                        "select product_id, amount from orders where product_id < 3;",
                        None,
                    ))
                    .build()
                    .unwrap(),
            )
            .build(&["test".to_owned()], catalog)
            .await
            .expect("Failed to build view");

        let view = Arc::new(DataFusionTable::from(view));

        ctx.register_table("orders_view", view).unwrap();

        let batches = ctx
            .sql("select product_id, sum(amount) from orders_view group by product_id;")
            .await
            .expect("Failed to create plan for select")
            .collect()
            .await
            .expect("Failed to execute select query");

        for batch in batches {
            if batch.num_rows() != 0 {
                let (product_ids, amounts) = (
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap(),
                    batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap(),
                );
                for (product_id, amount) in product_ids.iter().zip(amounts) {
                    if product_id.unwrap() == 1 {
                        assert_eq!(amount.unwrap(), 9)
                    } else if product_id.unwrap() == 2 {
                        assert_eq!(amount.unwrap(), 2)
                    } else {
                        panic!("Unexpected order id")
                    }
                }
            }
        }
    }

    #[tokio::test]
    pub async fn test_datafusion_table_insert_with_data_file_path() {
        let object_store = ObjectStoreBuilder::memory();

        let catalog: Arc<dyn Catalog> = Arc::new(
            SqlCatalog::new("sqlite://", "test", object_store)
                .await
                .unwrap(),
        );

        let schema = Schema::builder()
            .with_struct_field(StructField {
                id: 1,
                name: "id".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Long),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .with_struct_field(StructField {
                id: 2,
                name: "customer_id".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Long),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .with_struct_field(StructField {
                id: 3,
                name: "product_id".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Long),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .with_struct_field(StructField {
                id: 4,
                name: "date".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Date),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .with_struct_field(StructField {
                id: 5,
                name: "amount".to_string(),
                required: true,
                field_type: Type::Primitive(PrimitiveType::Int),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .build()
            .unwrap();

        let table = Table::builder()
            .with_name("orders")
            .with_location("/test/orders")
            .with_schema(schema)
            .build(&["test".to_owned()], catalog)
            .await
            .expect("Failed to create table");

        let config = crate::table::DataFusionTableConfigBuilder::default()
            .enable_data_file_path_column(true)
            .enable_manifest_file_path_column(true)
            .build()
            .unwrap();

        let table = Arc::new(DataFusionTable::new_with_config(
            Tabular::Table(table),
            None,
            None,
            None,
            Some(config),
        ));

        let ctx = SessionContext::new();

        ctx.register_table("orders", table.clone()).unwrap();

        ctx.sql(
            "INSERT INTO orders (id, customer_id, product_id, date, amount) VALUES
                (1, 1, 1, '2020-01-01', 1),
                (2, 2, 1, '2020-01-01', 1),
                (3, 3, 1, '2020-01-01', 3);",
        )
        .await
        .expect("Failed to create query plan for insert")
        .collect()
        .await
        .expect("Failed to insert values into table");

        let batches = ctx
            .sql("select * from orders;")
            .await
            .expect("Failed to create plan for select")
            .collect()
            .await
            .expect("Failed to execute select query");

        for batch in batches {
            if batch.num_rows() != 0 {
                assert!(batch
                    .schema()
                    .column_with_name("__data_file_path")
                    .is_some());
                assert!(batch
                    .schema()
                    .column_with_name("__manifest_file_path")
                    .is_some());

                let data_file_path_column = batch
                    .column_by_name("__data_file_path")
                    .expect("Data file path column should exist");

                let manifest_file_path_column = batch
                    .column_by_name("__manifest_file_path")
                    .expect("Data file path column should exist");

                for i in 0..batch.num_rows() {
                    let value = data_file_path_column
                        .as_any()
                        .downcast_ref::<datafusion::arrow::array::StringArray>()
                        .unwrap()
                        .value(i);
                    assert!(!value.is_empty(), "Data file path should not be empty");
                    assert!(
                        value.contains(".parquet"),
                        "Data file path should contain .parquet"
                    );
                    let value = manifest_file_path_column
                        .as_any()
                        .downcast_ref::<datafusion::arrow::array::StringArray>()
                        .unwrap()
                        .value(i);
                    assert!(!value.is_empty(), "Manifest file path should not be empty");
                    assert!(
                        value.contains(".avro"),
                        "Manifest file path should contain .avro"
                    );
                }
            }
        }
    }

    #[test]
    fn test_fake_object_store_url() {
        assert_eq!(
            fake_object_store_url("s3://a"),
            ObjectStoreUrl::parse("iceberg-rust://s3-3A-2F-2Fa").unwrap(),
        );
        assert_eq!(
            fake_object_store_url("s3://a/b"),
            ObjectStoreUrl::parse("iceberg-rust://s3-3A-2F-2Fa-2Fb").unwrap(),
        );
        assert_eq!(
            fake_object_store_url("/warehouse/tpch/lineitem"),
            ObjectStoreUrl::parse("iceberg-rust://-2Fwarehouse-2Ftpch-2Flineitem").unwrap()
        );
        assert_ne!(
            fake_object_store_url("s3://a/-/--"),
            fake_object_store_url("s3://a/--/-"),
        );
        assert_ne!(
            fake_object_store_url("s3://a/table-2Fpath"),
            fake_object_store_url("s3://a/table/path"),
        );
    }

    // `scan_snapshot` scans an older snapshot's files and `restrict_data_files` keeps only the
    // listed data files; both leave the table schema alone.
    #[tokio::test]
    async fn test_long_in_list_prunes_files_with_raised_cap() {
        use datafusion::prelude::{col, lit, SessionConfig};

        let catalog: Arc<dyn Catalog> = Arc::new(
            SqlCatalog::new("sqlite://", "test", ObjectStoreBuilder::memory())
                .await
                .unwrap(),
        );
        let schema = Schema::builder()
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
        let table = Table::builder()
            .with_name("t")
            .with_location("/test/t")
            .with_schema(schema)
            .build(&["test".to_owned()], catalog)
            .await
            .unwrap();
        let provider = Arc::new(DataFusionTable::from(table));
        let ctx = SessionContext::new();
        ctx.register_table("t", provider.clone()).unwrap();
        for base in [0, 1000, 2000] {
            ctx.sql(&format!(
                "INSERT INTO t (id) VALUES ({base}), ({})",
                base + 1
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        }

        // Every key lies in the id range of the first file
        let files_scanned = |ctx: SessionContext| {
            let provider = provider.clone();
            async move {
                let keys = (0..30i64).map(lit).collect();
                let plan = ctx
                    .read_table(provider)
                    .unwrap()
                    .filter(col("id").in_list(keys, false))
                    .unwrap()
                    .create_physical_plan()
                    .await
                    .unwrap();
                let display = datafusion::physical_plan::displayable(plan.as_ref())
                    .indent(true)
                    .to_string();
                display.matches(".parquet").count()
            }
        };
        // DataFusion only prunes by statistics up to `max_in_list_size` values (20 by default)
        assert_eq!(files_scanned(SessionContext::new()).await, 3);
        let mut config = SessionConfig::new();
        config.options_mut().execution.parquet.max_in_list_size = 100;
        let raised = SessionContext::new_with_config(config);
        assert_eq!(files_scanned(raised).await, 1);
    }

    #[tokio::test]
    async fn test_scan_snapshot_and_restrict_data_files() {
        let catalog: Arc<dyn Catalog> = Arc::new(
            SqlCatalog::new("sqlite://", "test", ObjectStoreBuilder::memory())
                .await
                .unwrap(),
        );
        let schema = Schema::builder()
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
        let table = Table::builder()
            .with_name("t")
            .with_location("/test/t")
            .with_schema(schema)
            .build(&["test".to_owned()], catalog)
            .await
            .unwrap();
        let provider = |config: crate::table::DataFusionTableConfigBuilder, table: Table| {
            Arc::new(DataFusionTable::new_with_config(
                Tabular::Table(table),
                None,
                None,
                None,
                Some(config.build().unwrap()),
            ))
        };
        let with_paths = || {
            let mut b = crate::table::DataFusionTableConfigBuilder::default();
            b.enable_data_file_path_column(true)
                .enable_manifest_file_path_column(false);
            b
        };

        let live = provider(with_paths(), table);
        let current = || {
            let Tabular::Table(t) = live.tabular.read().unwrap().clone() else {
                unreachable!()
            };
            t
        };
        let ctx = SessionContext::new();
        ctx.register_table("t", live.clone()).unwrap();
        ctx.sql("INSERT INTO t (id) VALUES (1), (2)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let first_snapshot = *current()
            .metadata()
            .current_snapshot(None)
            .unwrap()
            .unwrap()
            .snapshot_id();
        ctx.sql("INSERT INTO t (id) VALUES (3)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let table = current();

        let count = |config: crate::table::DataFusionTableConfigBuilder, table: Table| async move {
            let ctx = SessionContext::new();
            ctx.register_table("t", provider(config, table)).unwrap();
            ctx.sql("select id from t")
                .await
                .unwrap()
                .count()
                .await
                .unwrap()
        };
        assert_eq!(count(with_paths(), table.clone()).await, 3);

        let mut config = with_paths();
        config.scan_snapshot(Some(first_snapshot));
        assert_eq!(count(config, table.clone()).await, 2);

        // Keep only the file written by the first insert
        let batches = ctx
            .sql("select distinct __data_file_path from t where id = 1")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let first_file =
            datafusion::arrow::util::display::array_value_to_string(batches[0].column(0), 0)
                .unwrap();
        let mut config = with_paths();
        config.restrict_data_files(Some(Arc::new(std::collections::HashSet::from([
            iceberg_rust::spec::util::strip_prefix(&first_file),
        ]))));
        assert_eq!(count(config, table).await, 2);
    }
}
