//! A scan resolves the columns of data files written under an older schema by field id, not by name.

use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::assert_batches_eq;
use datafusion::physical_plan::{collect, ExecutionPlan};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_iceberg::DataFusionTable;
use futures::stream;
use iceberg_rust::arrow::write::{
    write_equality_deletes_parquet_partitioned, write_parquet_partitioned,
    write_sorted_parquet_partitioned,
};
use iceberg_rust::catalog::tabular::Tabular;
use iceberg_rust::catalog::Catalog;
use iceberg_rust::object_store::ObjectStoreBuilder;
use iceberg_rust::spec::partition::Transform;
use iceberg_rust::spec::schema::Schema;
use iceberg_rust::spec::sort::{NullOrder, SortDirection, SortField, SortOrderBuilder};
use iceberg_rust::spec::types::{PrimitiveType, StructField, Type};
use iceberg_rust::table::Table;
use iceberg_sql_catalog::SqlCatalog;

fn field(id: i32, name: &str, t: PrimitiveType) -> StructField {
    StructField {
        id,
        name: name.to_string(),
        required: false,
        field_type: Type::Primitive(t),
        doc: None,
        initial_default: None,
        write_default: None,
    }
}

fn schema(schema_id: i32, fields: Vec<StructField>) -> Schema {
    let mut b = Schema::builder();
    b.with_schema_id(schema_id);
    for f in fields {
        b.with_struct_field(f);
    }
    b.build().unwrap()
}

async fn evolve(table: &mut Table, s: Schema) {
    let id = *s.schema_id();
    table
        .new_transaction(None)
        .add_schema(s)
        .set_current_schema(id)
        .commit()
        .await
        .unwrap();
}

async fn scan(table: &Table, sql: &str) -> Vec<RecordBatch> {
    let ctx = SessionContext::new();
    ctx.register_table(
        "t",
        Arc::new(DataFusionTable::from(Tabular::Table(table.clone()))),
    )
    .unwrap();
    ctx.sql(sql).await.unwrap().collect().await.unwrap()
}

fn arrow_schema(value: &str) -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, true)
            .with_metadata([("PARQUET:field_id".to_string(), "1".to_string())]),
        Field::new(value, DataType::Utf8, true)
            .with_metadata([("PARQUET:field_id".to_string(), "2".to_string())]),
    ]))
}

/// Rows of `(id, value)` as a batch whose second column is named `value`.
fn batch(value: &str, rows: &[(i64, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        arrow_schema(value),
        vec![
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.0).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.1).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

async fn new_table(sorted: bool) -> Table {
    let catalog: Arc<dyn Catalog> = Arc::new(
        SqlCatalog::new("sqlite://", "warehouse", ObjectStoreBuilder::memory())
            .await
            .unwrap(),
    );
    let mut builder = Table::builder();
    builder
        .with_name("t")
        .with_location("/test/t")
        .with_schema(schema(
            0,
            vec![
                field(1, "id", PrimitiveType::Long),
                field(2, "value", PrimitiveType::String),
            ],
        ));
    if sorted {
        builder.with_sort_order(
            SortOrderBuilder::default()
                .with_order_id(1)
                .with_sort_field(SortField {
                    source_id: 1,
                    transform: Transform::Identity,
                    direction: SortDirection::Ascending,
                    null_order: NullOrder::First,
                })
                .build()
                .unwrap(),
        );
    }
    builder.build(&["test".to_owned()], catalog).await.unwrap()
}

async fn append(table: &mut Table, sorted: bool, b: RecordBatch) {
    let batches = stream::iter(vec![Ok(b)]);
    let files = if sorted {
        write_sorted_parquet_partitioned(table, batches, None).await
    } else {
        write_parquet_partitioned(table, batches, None).await
    }
    .unwrap();
    table
        .new_transaction(None)
        .append_data(files)
        .commit()
        .await
        .unwrap();
}

/// Deletes the rows whose column of field id 2 (named `value` in the batch) is in `values`.
async fn delete_values(table: &mut Table, value: &str, values: &[&str]) {
    let arrow = Arc::new(ArrowSchema::new(vec![Field::new(
        value,
        DataType::Utf8,
        true,
    )
    .with_metadata([("PARQUET:field_id".to_string(), "2".to_string())])]));
    let b =
        RecordBatch::try_new(arrow, vec![Arc::new(StringArray::from(values.to_vec()))]).unwrap();
    let files =
        write_equality_deletes_parquet_partitioned(table, stream::iter(vec![Ok(b)]), None, &[2])
            .await
            .unwrap();
    table
        .new_transaction(None)
        .append_delete(files)
        .commit()
        .await
        .unwrap();
}

fn id_value_schema(schema_id: i32, value: &str) -> Schema {
    schema(
        schema_id,
        vec![
            field(1, "id", PrimitiveType::Long),
            field(2, value, PrimitiveType::String),
        ],
    )
}

#[tokio::test]
async fn scan_after_schema_changes() {
    let mut table = new_table(false).await;
    append(&mut table, false, batch("value", &[(1, "a"), (2, "b")])).await;

    let batches = scan(&table, "SELECT * FROM t ORDER BY id").await;
    assert_batches_eq!(
        [
            "+----+-------+",
            "| id | value |",
            "+----+-------+",
            "| 1  | a     |",
            "| 2  | b     |",
            "+----+-------+",
        ],
        &batches
    );

    // ADD COLUMN: old files lack field id 3
    evolve(
        &mut table,
        schema(
            1,
            vec![
                field(1, "id", PrimitiveType::Long),
                field(2, "value", PrimitiveType::String),
                field(3, "added", PrimitiveType::Long),
            ],
        ),
    )
    .await;
    let batches = scan(&table, "SELECT * FROM t ORDER BY id").await;
    assert_batches_eq!(
        [
            "+----+-------+-------+",
            "| id | value | added |",
            "+----+-------+-------+",
            "| 1  | a     |       |",
            "| 2  | b     |       |",
            "+----+-------+-------+",
        ],
        &batches
    );

    // RENAME value -> val (same field id 2)
    evolve(
        &mut table,
        schema(
            2,
            vec![
                field(1, "id", PrimitiveType::Long),
                field(2, "val", PrimitiveType::String),
                field(3, "added", PrimitiveType::Long),
            ],
        ),
    )
    .await;
    let batches = scan(&table, "SELECT * FROM t ORDER BY id").await;
    assert_batches_eq!(
        [
            "+----+-----+-------+",
            "| id | val | added |",
            "+----+-----+-------+",
            "| 1  | a   |       |",
            "| 2  | b   |       |",
            "+----+-----+-------+",
        ],
        &batches
    );

    // DROP val (id 2), then ADD a new column named `val` with a new id 4
    evolve(
        &mut table,
        schema(
            3,
            vec![
                field(1, "id", PrimitiveType::Long),
                field(3, "added", PrimitiveType::Long),
                field(4, "val", PrimitiveType::String),
            ],
        ),
    )
    .await;
    let batches = scan(&table, "SELECT * FROM t ORDER BY id").await;
    assert_batches_eq!(
        [
            "+----+-------+-----+",
            "| id | added | val |",
            "+----+-------+-----+",
            "| 1  |       |     |",
            "| 2  |       |     |",
            "+----+-------+-----+",
        ],
        &batches
    );

    // DROP val(4), then ADD a new column named `value` with a new id 5: the data files still
    // carry a `value` column (field id 2), which belongs to a different, dropped column.
    evolve(
        &mut table,
        schema(
            4,
            vec![
                field(1, "id", PrimitiveType::Long),
                field(3, "added", PrimitiveType::Long),
                field(5, "value", PrimitiveType::String),
            ],
        ),
    )
    .await;
    let batches = scan(&table, "SELECT * FROM t ORDER BY id").await;
    assert_batches_eq!(
        [
            "+----+-------+-------+",
            "| id | added | value |",
            "+----+-------+-------+",
            "| 1  |       |       |",
            "| 2  |       |       |",
            "+----+-------+-------+",
        ],
        &batches
    );
}

/// Old files carry `value`, new ones `val`, both with field id 2.
async fn renamed_table(sorted: bool) -> Table {
    let mut table = new_table(sorted).await;
    append(&mut table, sorted, batch("value", &[(1, "a"), (2, "b")])).await;
    evolve(&mut table, id_value_schema(1, "val")).await;
    append(&mut table, sorted, batch("val", &[(3, "c"), (4, "a")])).await;
    table
}

#[tokio::test]
async fn filters_and_limits_after_a_rename() {
    let table = renamed_table(false).await;

    let batches = scan(&table, "SELECT id, val FROM t WHERE val = 'a' ORDER BY id").await;
    assert_batches_eq!(
        [
            "+----+-----+",
            "| id | val |",
            "+----+-----+",
            "| 1  | a   |",
            "| 4  | a   |",
            "+----+-----+",
        ],
        &batches
    );

    // The predicate column is not projected
    let batches = scan(
        &table,
        "SELECT id FROM t WHERE val IN ('b', 'c') ORDER BY id",
    )
    .await;
    assert_batches_eq!(
        ["+----+", "| id |", "+----+", "| 2  |", "| 3  |", "+----+"],
        &batches
    );

    let batches = scan(&table, "SELECT id FROM t WHERE val IS NULL").await;
    assert!(batches.iter().all(|b| b.num_rows() == 0));

    let batches = scan(&table, "SELECT id, val FROM t LIMIT 3").await;
    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows, 3);
    let nulls: usize = batches.iter().map(|b| b.column(1).null_count()).sum();
    assert_eq!(nulls, 0);
}

#[tokio::test]
async fn a_dropped_column_is_not_matched_by_name_in_filters() {
    let mut table = renamed_table(false).await;
    // DROP val (id 2), ADD another `val` (id 3)
    evolve(
        &mut table,
        schema(
            2,
            vec![
                field(1, "id", PrimitiveType::Long),
                field(3, "val", PrimitiveType::String),
            ],
        ),
    )
    .await;

    let batches = scan(&table, "SELECT id FROM t WHERE val = 'a'").await;
    assert!(batches.iter().all(|b| b.num_rows() == 0));
    let batches = scan(&table, "SELECT count(*) AS n FROM t WHERE val IS NULL").await;
    assert_batches_eq!(["+---+", "| n |", "+---+", "| 4 |", "+---+"], &batches);
}

#[tokio::test]
async fn sorted_scan_after_a_rename() {
    let table = renamed_table(true).await;

    let batches = scan(&table, "SELECT id, val FROM t ORDER BY id").await;
    assert_batches_eq!(
        [
            "+----+-----+",
            "| id | val |",
            "+----+-----+",
            "| 1  | a   |",
            "| 2  | b   |",
            "| 3  | c   |",
            "| 4  | a   |",
            "+----+-----+",
        ],
        &batches
    );

    let batches = scan(
        &table,
        "SELECT id, val FROM t WHERE val = 'a' ORDER BY id LIMIT 1",
    )
    .await;
    assert_batches_eq!(
        [
            "+----+-----+",
            "| id | val |",
            "+----+-----+",
            "| 1  | a   |",
            "+----+-----+"
        ],
        &batches
    );
}

#[tokio::test]
async fn equality_deletes_after_a_rename() {
    // The delete file names the column `val`, the data file `value`
    let mut table = renamed_table(false).await;
    delete_values(&mut table, "val", &["b"]).await;
    let batches = scan(&table, "SELECT id, val FROM t ORDER BY id").await;
    assert_batches_eq!(
        [
            "+----+-----+",
            "| id | val |",
            "+----+-----+",
            "| 1  | a   |",
            "| 3  | c   |",
            "| 4  | a   |",
            "+----+-----+",
        ],
        &batches
    );

    // The delete file keeps the old name, the table has moved on. Row 4 is newer than the
    // delete, so it stays.
    let mut table = new_table(false).await;
    append(&mut table, false, batch("value", &[(1, "a"), (2, "b")])).await;
    delete_values(&mut table, "value", &["a"]).await;
    evolve(&mut table, id_value_schema(1, "val")).await;
    append(&mut table, false, batch("val", &[(3, "c"), (4, "a")])).await;
    let batches = scan(&table, "SELECT id, val FROM t ORDER BY id").await;
    assert_batches_eq!(
        [
            "+----+-----+",
            "| id | val |",
            "+----+-----+",
            "| 2  | b   |",
            "| 3  | c   |",
            "| 4  | a   |",
            "+----+-----+",
        ],
        &batches
    );

    // With a filter and a limit on top
    let batches = scan(&table, "SELECT id FROM t WHERE val = 'c' LIMIT 1").await;
    assert_batches_eq!(["+----+", "| id |", "+----+", "| 3  |", "+----+"], &batches);
}

/// The sum of a pruning metric (`pruned` rows or row groups) over the plan's scans.
fn pruned(plan: &Arc<dyn ExecutionPlan>, name: &str) -> usize {
    use datafusion::physical_plan::metrics::MetricValue;
    let own = plan
        .metrics()
        .map(|m| {
            m.iter()
                .map(|metric| match metric.value() {
                    MetricValue::PruningMetrics {
                        name: n,
                        pruning_metrics,
                    } if n == name => pruning_metrics.pruned(),
                    MetricValue::Count { name: n, count } if n == name => count.value(),
                    _ => 0,
                })
                .sum::<usize>()
        })
        .unwrap_or(0);
    own + plan
        .children()
        .iter()
        .map(|c| pruned(c, name))
        .sum::<usize>()
}

async fn run_with_metrics(
    table: &Table,
    sql: &str,
    pushdown: bool,
) -> (Vec<RecordBatch>, Arc<dyn ExecutionPlan>) {
    let mut config = SessionConfig::new();
    config.options_mut().execution.parquet.pushdown_filters = pushdown;
    config.options_mut().execution.parquet.reorder_filters = pushdown;
    let ctx = SessionContext::new_with_config(config);
    ctx.register_table(
        "t",
        Arc::new(DataFusionTable::from(Tabular::Table(table.clone()))),
    )
    .unwrap();
    let plan = ctx
        .sql(sql)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let batches = collect(plan.clone(), ctx.task_ctx()).await.unwrap();
    (batches, plan)
}

#[tokio::test]
async fn statistics_follow_columns_whose_names_were_swapped() {
    // Statistics are looked up by the (aligned) column name: with `a` and `b` swapped by the
    // table, a lookup that went by the file's names would prune on the other column's range.
    let mut table = new_table(false).await;
    // Old names: value (id 2) = a..b; a new column `other` (id 3) is added and gets z.
    append(&mut table, false, batch("value", &[(1, "a"), (2, "b")])).await;
    evolve(
        &mut table,
        schema(
            1,
            vec![
                field(1, "id", PrimitiveType::Long),
                field(2, "other", PrimitiveType::String),
                field(3, "value", PrimitiveType::String),
            ],
        ),
    )
    .await;

    // `value` is now the new, always NULL column; the old data is under `other`
    let batches = scan(&table, "SELECT id FROM t WHERE other = 'b'").await;
    assert_batches_eq!(["+----+", "| id |", "+----+", "| 2  |", "+----+"], &batches);
    let batches = scan(&table, "SELECT id FROM t WHERE value = 'b'").await;
    assert!(batches.iter().all(|b| b.num_rows() == 0));
}

#[tokio::test]
async fn filter_pushdown_evaluates_in_the_reader_after_a_rename() {
    let mut table = new_table(false).await;
    append(
        &mut table,
        false,
        batch("value", &[(1, "a"), (2, "b"), (3, "a"), (4, "c")]),
    )
    .await;
    evolve(&mut table, id_value_schema(1, "val")).await;

    let (batches, plan) =
        run_with_metrics(&table, "SELECT id FROM t WHERE val = 'a' ORDER BY id", true).await;
    assert_batches_eq!(
        ["+----+", "| id |", "+----+", "| 1  |", "| 3  |", "+----+"],
        &batches
    );
    // Rows were dropped inside the reader (late materialization), not by a filter above it
    assert!(
        pruned(&plan, "pushdown_rows_pruned") >= 1,
        "the reader pruned no rows:\n{}",
        datafusion::physical_plan::displayable(plan.as_ref()).indent(true)
    );
}

fn struct_schema(schema_id: i32, members: Vec<StructField>) -> Schema {
    use iceberg_rust::spec::types::StructType;
    let mut b = Schema::builder();
    b.with_schema_id(schema_id);
    b.with_struct_field(field(1, "id", PrimitiveType::Long));
    b.with_struct_field(StructField {
        id: 2,
        name: "s".to_string(),
        required: false,
        field_type: Type::Struct(StructType::new(members)),
        doc: None,
        initial_default: None,
        write_default: None,
    });
    b.build().unwrap()
}

#[tokio::test]
async fn nested_fields_follow_their_ids() {
    use datafusion::arrow::array::{ArrayRef, StructArray};

    let catalog: Arc<dyn Catalog> = Arc::new(
        SqlCatalog::new("sqlite://", "warehouse", ObjectStoreBuilder::memory())
            .await
            .unwrap(),
    );
    let members = |a: StructField| vec![field(3, "k", PrimitiveType::String), a];
    let mut builder = Table::builder();
    builder
        .with_name("t")
        .with_location("/test/t")
        .with_schema(struct_schema(
            0,
            members(field(4, "a", PrimitiveType::String)),
        ));
    let mut table = builder.build(&["test".to_owned()], catalog).await.unwrap();

    let id = |n: &str| [("PARQUET:field_id".to_string(), n.to_string())];
    let k = Field::new("k", DataType::Utf8, true).with_metadata(id("3"));
    let a = Field::new("a", DataType::Utf8, true).with_metadata(id("4"));
    let outer = Field::new(
        "s",
        DataType::Struct(vec![k.clone(), a.clone()].into()),
        true,
    )
    .with_metadata(id("2"));
    let b = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, true).with_metadata(id("1")),
            outer,
        ])),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StructArray::from(vec![
                (
                    Arc::new(k),
                    Arc::new(StringArray::from(vec!["k1", "k2"])) as ArrayRef,
                ),
                (
                    Arc::new(a),
                    Arc::new(StringArray::from(vec!["x", "y"])) as ArrayRef,
                ),
            ])),
        ],
    )
    .unwrap();
    let files = write_parquet_partitioned(&table, stream::iter(vec![Ok(b)]), None)
        .await
        .unwrap();
    table
        .new_transaction(None)
        .append_data(files)
        .commit()
        .await
        .unwrap();

    // Rename the member a -> b (same id)
    evolve(
        &mut table,
        struct_schema(1, members(field(4, "b", PrimitiveType::String))),
    )
    .await;
    let batches = scan(
        &table,
        "SELECT id, s['k'] AS k, s['b'] AS b FROM t ORDER BY id",
    )
    .await;
    assert_batches_eq!(
        [
            "+----+----+---+",
            "| id | k  | b |",
            "+----+----+---+",
            "| 1  | k1 | x |",
            "| 2  | k2 | y |",
            "+----+----+---+",
        ],
        &batches
    );

    // Drop the member and add another one under the old name, with a new id
    evolve(
        &mut table,
        struct_schema(2, members(field(5, "a", PrimitiveType::String))),
    )
    .await;
    let batches = scan(
        &table,
        "SELECT id, s['k'] AS k, s['a'] AS a FROM t ORDER BY id",
    )
    .await;
    assert_batches_eq!(
        [
            "+----+----+---+",
            "| id | k  | a |",
            "+----+----+---+",
            "| 1  | k1 |   |",
            "| 2  | k2 |   |",
            "+----+----+---+",
        ],
        &batches
    );
}
