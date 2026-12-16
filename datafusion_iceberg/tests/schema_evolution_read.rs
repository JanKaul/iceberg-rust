//! A scan resolves the columns of data files written under an older schema by field id, not by name.

use std::sync::Arc;

use datafusion::arrow::array::{Int32Array, Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::assert_batches_eq;
use datafusion::prelude::SessionContext;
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
    new_table_with(
        sorted,
        schema(
            0,
            vec![
                field(1, "id", PrimitiveType::Long),
                field(2, "value", PrimitiveType::String),
            ],
        ),
    )
    .await
}

async fn new_table_with(sorted: bool, initial: Schema) -> Table {
    let catalog: Arc<dyn Catalog> = Arc::new(
        SqlCatalog::new("sqlite://", "warehouse", ObjectStoreBuilder::memory())
            .await
            .unwrap(),
    );
    let mut builder = Table::builder();
    builder
        .with_name("t")
        .with_location("/test/t")
        .with_schema(initial);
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

fn with_id(f: Field, id: i32) -> Field {
    f.with_metadata([("PARQUET:field_id".to_string(), id.to_string())])
}

#[tokio::test]
async fn swapped_names_are_resolved_by_id() {
    let mut table = new_table_with(
        false,
        schema(
            0,
            vec![
                field(1, "id", PrimitiveType::Long),
                field(2, "a", PrimitiveType::String),
                field(3, "b", PrimitiveType::String),
            ],
        ),
    )
    .await;
    let arrow = Arc::new(ArrowSchema::new(vec![
        with_id(Field::new("id", DataType::Int64, true), 1),
        with_id(Field::new("a", DataType::Utf8, true), 2),
        with_id(Field::new("b", DataType::Utf8, true), 3),
    ]));
    let b = RecordBatch::try_new(
        arrow,
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringArray::from(vec!["a1", "a2"])),
            Arc::new(StringArray::from(vec!["b1", "b2"])),
        ],
    )
    .unwrap();
    append(&mut table, false, b).await;

    // RENAME a -> b and b -> a in one change: every name the file has now belongs to the
    // other column.
    evolve(
        &mut table,
        schema(
            1,
            vec![
                field(1, "id", PrimitiveType::Long),
                field(2, "b", PrimitiveType::String),
                field(3, "a", PrimitiveType::String),
            ],
        ),
    )
    .await;

    let batches = scan(&table, "SELECT id, a, b FROM t ORDER BY id").await;
    assert_batches_eq!(
        [
            "+----+----+----+",
            "| id | a  | b  |",
            "+----+----+----+",
            "| 1  | b1 | a1 |",
            "| 2  | b2 | a2 |",
            "+----+----+----+",
        ],
        &batches
    );

    // One column projected, the other filtered on
    let batches = scan(&table, "SELECT a FROM t WHERE b = 'a2'").await;
    assert_batches_eq!(["+----+", "| a  |", "+----+", "| b2 |", "+----+"], &batches);
}

#[tokio::test]
async fn a_promoted_and_renamed_column_is_cast() {
    let mut table = new_table_with(
        false,
        schema(
            0,
            vec![
                field(1, "id", PrimitiveType::Long),
                field(2, "n", PrimitiveType::Int),
            ],
        ),
    )
    .await;
    let arrow = Arc::new(ArrowSchema::new(vec![
        with_id(Field::new("id", DataType::Int64, true), 1),
        with_id(Field::new("n", DataType::Int32, true), 2),
    ]));
    let b = RecordBatch::try_new(
        arrow,
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(Int32Array::from(vec![10, 20, 30])),
        ],
    )
    .unwrap();
    append(&mut table, false, b).await;

    // Promote int -> long and rename n -> m (same field id 2)
    evolve(
        &mut table,
        schema(
            1,
            vec![
                field(1, "id", PrimitiveType::Long),
                field(2, "m", PrimitiveType::Long),
            ],
        ),
    )
    .await;

    let batches = scan(&table, "SELECT id, m FROM t WHERE m >= 20 ORDER BY id").await;
    assert_eq!(batches[0].schema().field(1).data_type(), &DataType::Int64);
    assert_batches_eq!(
        [
            "+----+----+",
            "| id | m  |",
            "+----+----+",
            "| 2  | 20 |",
            "| 3  | 30 |",
            "+----+----+",
        ],
        &batches
    );
}

/// The old files' `value` (id 2) is renamed to `val`, and a new column takes the name `value`.
#[tokio::test]
async fn a_renamed_column_and_a_new_one_under_its_old_name() {
    let mut table = new_table(false).await;
    append(&mut table, false, batch("value", &[(1, "a"), (2, "b")])).await;
    evolve(
        &mut table,
        schema(
            1,
            vec![
                field(1, "id", PrimitiveType::Long),
                field(5, "value", PrimitiveType::Long),
                field(2, "val", PrimitiveType::String),
            ],
        ),
    )
    .await;

    let batches = scan(&table, "SELECT id, val, value FROM t ORDER BY id").await;
    assert_batches_eq!(
        [
            "+----+-----+-------+",
            "| id | val | value |",
            "+----+-----+-------+",
            "| 1  | a   |       |",
            "| 2  | b   |       |",
            "+----+-----+-------+",
        ],
        &batches
    );
}
