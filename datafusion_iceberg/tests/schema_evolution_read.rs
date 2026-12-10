//! A scan resolves the columns of data files written under an older schema by field id, not by name.

use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::prelude::SessionContext;
use datafusion_iceberg::DataFusionTable;
use futures::stream;
use iceberg_rust::arrow::write::write_parquet_partitioned;
use iceberg_rust::catalog::tabular::Tabular;
use iceberg_rust::catalog::Catalog;
use iceberg_rust::object_store::ObjectStoreBuilder;
use iceberg_rust::spec::schema::Schema;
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

async fn scan(table: &Table, sql: &str) -> String {
    let ctx = SessionContext::new();
    ctx.register_table(
        "t",
        Arc::new(DataFusionTable::from(Tabular::Table(table.clone()))),
    )
    .unwrap();
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    datafusion::arrow::util::pretty::pretty_format_batches(&batches)
        .unwrap()
        .to_string()
}

#[tokio::test]
async fn scan_after_schema_changes() {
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
    let mut table = builder.build(&["test".to_owned()], catalog).await.unwrap();

    let arrow = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, true)
            .with_metadata([("PARQUET:field_id".to_string(), "1".to_string())]),
        Field::new("value", DataType::Utf8, true)
            .with_metadata([("PARQUET:field_id".to_string(), "2".to_string())]),
    ]));
    let batch = RecordBatch::try_new(
        arrow,
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringArray::from(vec!["a", "b"])),
        ],
    )
    .unwrap();
    let files = write_parquet_partitioned(&table, stream::iter(vec![Ok(batch)]), None)
        .await
        .unwrap();
    table
        .new_transaction(None)
        .append_data(files)
        .commit()
        .await
        .unwrap();

    println!(
        "== baseline\n{}",
        scan(&table, "SELECT * FROM t ORDER BY id").await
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
    println!(
        "== after ADD added(3)\n{}",
        scan(&table, "SELECT * FROM t ORDER BY id").await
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
    println!(
        "== after RENAME value->val (id 2)\n{}",
        scan(&table, "SELECT * FROM t ORDER BY id").await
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
    println!(
        "== after DROP val(2) + ADD val(4)\n{}",
        scan(&table, "SELECT * FROM t ORDER BY id").await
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
    println!(
        "== after DROP val(4) + ADD value(5) (same name as the file column of id 2)\n{}",
        scan(&table, "SELECT * FROM t ORDER BY id").await
    );
}
