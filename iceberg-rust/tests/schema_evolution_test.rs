//! Evolving a table's schema through a transaction: add a schema, make it current, and keep
//! the table's last column id monotonic.

use std::sync::Arc;

use iceberg_rust::catalog::Catalog;
use iceberg_rust::object_store::ObjectStoreBuilder;
use iceberg_rust::table::Table;
use iceberg_rust_spec::spec::schema::Schema;
use iceberg_rust_spec::spec::types::{ListType, PrimitiveType, StructField, Type};
use iceberg_sql_catalog::SqlCatalog;

fn field(id: i32, name: &str, field_type: Type) -> StructField {
    StructField {
        id,
        name: name.to_string(),
        required: false,
        field_type,
        doc: None,
        initial_default: None,
        write_default: None,
    }
}

fn long() -> Type {
    Type::Primitive(PrimitiveType::Long)
}

// Fields: id=1, tags=2 (list, element id 3), value=4
fn schema(schema_id: i32, fields: Vec<StructField>) -> Schema {
    let mut builder = Schema::builder();
    builder.with_schema_id(schema_id);
    for f in fields {
        builder.with_struct_field(f);
    }
    builder.build().unwrap()
}

fn initial_fields() -> Vec<StructField> {
    vec![
        field(1, "id", long()),
        field(
            2,
            "tags",
            Type::List(ListType {
                element_id: 3,
                element_required: false,
                element: Box::new(Type::Primitive(PrimitiveType::String)),
            }),
        ),
        field(4, "value", long()),
    ]
}

async fn create_table(name: &str) -> Table {
    let catalog: Arc<dyn Catalog> = Arc::new(
        SqlCatalog::new("sqlite://", "warehouse", ObjectStoreBuilder::memory())
            .await
            .unwrap(),
    );
    let mut builder = Table::builder();
    builder
        .with_name(name)
        .with_location(format!("/test/{name}"))
        .with_schema(schema(0, initial_fields()));
    builder
        .build(&["test".to_owned()], catalog)
        .await
        .expect("Failed to create table")
}

#[tokio::test]
async fn add_schema_with_set_current_schema_makes_it_current() {
    let mut table = create_table("evolve").await;
    assert_eq!(table.metadata().current_schema_id, 0);

    let mut fields = initial_fields();
    fields.push(field(5, "added", long()));
    table
        .new_transaction(None)
        .add_schema(schema(1, fields))
        .set_current_schema(1)
        .commit()
        .await
        .unwrap();

    let metadata = table.metadata();
    assert_eq!(metadata.current_schema_id, 1);
    assert_eq!(metadata.schemas.len(), 2);
    assert!(metadata.current_schema().unwrap().get(5).is_some());
    assert_eq!(metadata.last_column_id, 5);
}

#[tokio::test]
async fn add_schema_alone_keeps_the_current_schema() {
    let mut table = create_table("add_only").await;

    table
        .new_transaction(None)
        .add_schema(schema(1, initial_fields()))
        .commit()
        .await
        .unwrap();

    assert_eq!(table.metadata().current_schema_id, 0);
    assert_eq!(table.metadata().schemas.len(), 2);
}

#[tokio::test]
async fn last_column_id_counts_nested_ids_and_never_decreases() {
    let mut table = create_table("monotonic").await;
    // The nested list element (id 3) is below the root id 4, so the starting point is 4.
    assert_eq!(table.metadata().last_column_id, 4);

    // Drop the root column with the highest id: the last column id must not fall back.
    table
        .new_transaction(None)
        .add_schema(schema(1, initial_fields()[..2].to_vec()))
        .set_current_schema(1)
        .commit()
        .await
        .unwrap();
    assert_eq!(table.metadata().last_column_id, 4);

    // A list whose element id is the highest id of the schema raises it.
    table
        .new_transaction(None)
        .add_schema(schema(
            2,
            vec![
                field(1, "id", long()),
                field(
                    6,
                    "nested",
                    Type::List(ListType {
                        element_id: 9,
                        element_required: false,
                        element: Box::new(long()),
                    }),
                ),
            ],
        ))
        .set_current_schema(2)
        .commit()
        .await
        .unwrap();
    assert_eq!(table.metadata().last_column_id, 9);
}

#[tokio::test]
async fn set_current_schema_of_an_unknown_schema_fails() {
    let mut table = create_table("unknown").await;

    let result = table
        .new_transaction(None)
        .set_current_schema(7)
        .commit()
        .await;

    assert!(result.is_err());
    assert_eq!(table.metadata().current_schema_id, 0);
}
