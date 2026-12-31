use std::{collections::HashMap, fs::File, sync::Arc};

use datafusion::{
    arrow::{
        array::{Int32Array, Int64Array, StringArray},
        datatypes::{DataType, Field, Schema as ArrowSchema},
        record_batch::RecordBatch,
    },
    assert_batches_eq,
    parquet::{
        arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY},
        file::properties::WriterProperties,
    },
    prelude::SessionContext,
};
use datafusion_iceberg::catalog::catalog::IcebergCatalog;
use futures::TryStreamExt;
use iceberg_rust::{
    catalog::{identifier::Identifier, tabular::Tabular, Catalog},
    object_store::ObjectStoreBuilder,
    spec::{
        manifest::{Content, DataFile, FileFormat, Status},
        namespace::Namespace,
        partition::{PartitionField, PartitionSpec, Transform},
        schema::Schema,
        types::{PrimitiveType, StructField, Type},
        values::Struct,
    },
    table::Table,
};
use iceberg_sql_catalog::SqlCatalog;
use object_store::local::LocalFileSystem;
use tempfile::TempDir;

const FILE_PATH_FIELD_ID: i32 = i32::MAX - 101;
const POS_FIELD_ID: i32 = i32::MAX - 102;

async fn run_query(query: &str, ctx: &SessionContext) -> Vec<RecordBatch> {
    ctx.sql(query)
        .await
        .expect("query planning failed")
        .collect()
        .await
        .expect("query execution failed")
}

fn write_position_delete_file(
    path: &str,
    data_file_path: &str,
    partition: Struct,
    positions: &[i64],
) -> DataFile {
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("extra", DataType::Int32, false),
        Field::new("renamed_position", DataType::Int64, false).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            POS_FIELD_ID.to_string(),
        )])),
        Field::new("renamed_path", DataType::Utf8, false).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            FILE_PATH_FIELD_ID.to_string(),
        )])),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int32Array::from(vec![42; positions.len()])),
            Arc::new(Int64Array::from(positions.to_vec())),
            Arc::new(StringArray::from(vec![data_file_path; positions.len()])),
        ],
    )
    .unwrap();

    let file = File::create(path).unwrap();
    let mut writer =
        ArrowWriter::try_new(file, schema, Some(WriterProperties::builder().build())).unwrap();
    writer.write(&batch).unwrap();
    let metadata = writer.close().unwrap();
    let file_size = std::fs::metadata(path).unwrap().len();

    DataFile::builder()
        .with_content(Content::PositionDeletes)
        .with_file_path(path.to_string())
        .with_file_format(FileFormat::Parquet)
        .with_partition(partition)
        .with_record_count(metadata.file_metadata().num_rows())
        .with_file_size_in_bytes(i64::try_from(file_size).unwrap())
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

#[tokio::test]
async fn applies_v2_position_deletes() {
    let temp_dir = TempDir::new().unwrap();
    let table_dir = format!("{}/test/orders", temp_dir.path().display());
    let object_store = ObjectStoreBuilder::Filesystem(Arc::new(LocalFileSystem::new()));
    let catalog: Arc<dyn Catalog> = Arc::new(
        SqlCatalog::new("sqlite://", "warehouse", object_store)
            .await
            .unwrap(),
    );

    catalog
        .create_namespace(&Namespace::try_new(&["test".to_string()]).unwrap(), None)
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
            name: "payload".to_string(),
            required: true,
            field_type: Type::Primitive(PrimitiveType::String),
            doc: None,
            initial_default: None,
            write_default: None,
        })
        .with_struct_field(StructField {
            id: 3,
            name: "__data_file_path".to_string(),
            required: true,
            field_type: Type::Primitive(PrimitiveType::Long),
            doc: None,
            initial_default: None,
            write_default: None,
        })
        .with_struct_field(StructField {
            id: 4,
            name: "__iceberg_file_row_position".to_string(),
            required: true,
            field_type: Type::Primitive(PrimitiveType::String),
            doc: None,
            initial_default: None,
            write_default: None,
        })
        .with_struct_field(StructField {
            id: 5,
            name: "__iceberg_data_sequence_number".to_string(),
            required: true,
            field_type: Type::Primitive(PrimitiveType::String),
            doc: None,
            initial_default: None,
            write_default: None,
        })
        .with_struct_field(StructField {
            id: 6,
            name: "category".to_string(),
            required: true,
            field_type: Type::Primitive(PrimitiveType::String),
            doc: None,
            initial_default: None,
            write_default: None,
        })
        .build()
        .unwrap();

    let partition_spec = PartitionSpec::builder()
        .with_partition_field(PartitionField::new(
            6,
            1000,
            "category",
            Transform::Identity,
        ))
        .build()
        .unwrap();

    Table::builder()
        .with_name("orders")
        .with_location(&table_dir)
        .with_schema(schema)
        .with_partition_spec(partition_spec)
        .build(&["test".to_owned()], catalog.clone())
        .await
        .unwrap();

    let ctx = SessionContext::new();
    ctx.register_catalog(
        "warehouse",
        Arc::new(IcebergCatalog::new(catalog.clone(), None).await.unwrap()),
    );

    run_query(
        "INSERT INTO warehouse.test.orders VALUES
            (1, 'one', 101, 'row-one', 'seq-one', 'a'),
            (2, 'two', 102, 'row-two', 'seq-two', 'a'),
            (3, 'three', 103, 'row-three', 'seq-three', 'a'),
            (4, 'four', 104, 'row-four', 'seq-four', 'a'),
            (5, 'five', 105, 'row-five', 'seq-five', 'a'),
            (6, 'six', 106, 'row-six', 'seq-six', 'a')",
        &ctx,
    )
    .await;

    let identifier = Identifier::new(&["test".to_string()], "orders");
    let Tabular::Table(mut table) = catalog.clone().load_tabular(&identifier).await.unwrap() else {
        panic!("orders should be an Iceberg table");
    };
    let manifests = table.manifests(None, None).await.unwrap();
    let data_files = table
        .datafiles(&manifests, None, (None, None))
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let (_, data_manifest_entry) = data_files
        .iter()
        .find(|(_, entry)| {
            entry.status() != &Status::Deleted && entry.data_file().content() == &Content::Data
        })
        .unwrap();
    let data_file_path = data_manifest_entry.data_file().file_path().clone();
    let partition = data_manifest_entry.data_file().partition().clone();

    let delete_dir = format!("{table_dir}/data");
    std::fs::create_dir_all(&delete_dir).unwrap();
    let delete_files = vec![
        write_position_delete_file(
            &format!("{delete_dir}/position-delete-1.parquet"),
            &data_file_path,
            partition.clone(),
            &[1, 4],
        ),
        write_position_delete_file(
            &format!("{delete_dir}/position-delete-2.parquet"),
            &data_file_path,
            partition,
            &[4, 5],
        ),
    ];

    table
        .new_transaction(None)
        .append_delete(delete_files)
        .commit()
        .await
        .unwrap();

    let batches = run_query(
        "SELECT id, payload FROM warehouse.test.orders ORDER BY id",
        &ctx,
    )
    .await;
    assert_batches_eq!(
        [
            "+----+---------+",
            "| id | payload |",
            "+----+---------+",
            "| 1  | one     |",
            "| 3  | three   |",
            "| 4  | four    |",
            "+----+---------+",
        ],
        &batches
    );

    let batches = run_query(
        "SELECT __iceberg_data_sequence_number, id, __data_file_path,
                __iceberg_file_row_position
         FROM warehouse.test.orders ORDER BY id",
        &ctx,
    )
    .await;
    assert_batches_eq!(
        [
            "+--------------------------------+----+------------------+-----------------------------+",
            "| __iceberg_data_sequence_number | id | __data_file_path | __iceberg_file_row_position |",
            "+--------------------------------+----+------------------+-----------------------------+",
            "| seq-one                        | 1  | 101              | row-one                     |",
            "| seq-three                      | 3  | 103              | row-three                   |",
            "| seq-four                       | 4  | 104              | row-four                    |",
            "+--------------------------------+----+------------------+-----------------------------+",
        ],
        &batches
    );

    let batches = run_query(
        "SELECT id FROM warehouse.test.orders WHERE id IN (2, 3, 5) ORDER BY id",
        &ctx,
    )
    .await;
    assert_batches_eq!(
        ["+----+", "| id |", "+----+", "| 3  |", "+----+",],
        &batches
    );

    run_query(
        "INSERT INTO warehouse.test.orders VALUES
            (7, 'seven', 107, 'row-seven', 'seq-seven', 'a'),
            (8, 'eight', 108, 'row-eight', 'seq-eight', 'a')",
        &ctx,
    )
    .await;
    let batches = run_query(
        "SELECT id FROM warehouse.test.orders WHERE id >= 5 ORDER BY id",
        &ctx,
    )
    .await;
    assert_batches_eq!(
        ["+----+", "| id |", "+----+", "| 7  |", "| 8  |", "+----+",],
        &batches
    );
}

#[tokio::test]
async fn exposes_row_positions_for_position_deletes() {
    use datafusion_iceberg::table::{DataFusionTable, DataFusionTableConfigBuilder};

    let temp_dir = TempDir::new().unwrap();
    let table_dir = format!("{}/test/items", temp_dir.path().display());
    let object_store = ObjectStoreBuilder::Filesystem(Arc::new(LocalFileSystem::new()));
    let catalog: Arc<dyn Catalog> = Arc::new(
        SqlCatalog::new("sqlite://", "warehouse", object_store)
            .await
            .unwrap(),
    );
    catalog
        .create_namespace(&Namespace::try_new(&["test".to_string()]).unwrap(), None)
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
        .build()
        .unwrap();
    Table::builder()
        .with_name("items")
        .with_location(&table_dir)
        .with_schema(schema)
        .build(&["test".to_owned()], catalog.clone())
        .await
        .unwrap();
    let ctx = SessionContext::new();
    ctx.register_catalog(
        "warehouse",
        Arc::new(IcebergCatalog::new(catalog.clone(), None).await.unwrap()),
    );
    run_query(
        "INSERT INTO warehouse.test.items VALUES (10), (11), (12)",
        &ctx,
    )
    .await;
    run_query("INSERT INTO warehouse.test.items VALUES (20), (21)", &ctx).await;

    let identifier = Identifier::new(&["test".to_string()], "items");
    let Tabular::Table(mut table) = catalog.clone().load_tabular(&identifier).await.unwrap() else {
        panic!("items should be an Iceberg table");
    };
    // The positions as (id, position) of the first data file, read through the provider
    let positions = |table: Table, filter: &'static str| async move {
        let config = DataFusionTableConfigBuilder::default()
            .enable_data_file_path_column(true)
            .enable_manifest_file_path_column(false)
            .enable_row_position_column(true)
            .build()
            .unwrap();
        let provider = Arc::new(DataFusionTable::new_with_config(
            Tabular::Table(table),
            None,
            None,
            None,
            Some(config),
        ));
        let ctx = SessionContext::new();
        ctx.register_table("t", provider).unwrap();
        run_query(
            &format!("SELECT id, __row_position FROM t {filter} ORDER BY id"),
            &ctx,
        )
        .await
    };
    let all = positions(table.clone(), "").await;
    assert_batches_eq!(
        [
            "+----+----------------+",
            "| id | __row_position |",
            "+----+----------------+",
            "| 10 | 0              |",
            "| 11 | 1              |",
            "| 12 | 2              |",
            "| 20 | 0              |",
            "| 21 | 1              |",
            "+----+----------------+",
        ],
        &all
    );

    let manifests = table.manifests(None, None).await.unwrap();
    let entries = table
        .datafiles(&manifests, None, (None, None))
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    // The file holding 10, 11 and 12 is the one with three rows
    let (_, entry) = entries
        .iter()
        .find(|(_, e)| e.data_file().record_count() == &3)
        .unwrap();
    let delete_dir = format!("{table_dir}/data");
    std::fs::create_dir_all(&delete_dir).unwrap();
    let delete = write_position_delete_file(
        &format!("{delete_dir}/position-delete.parquet"),
        entry.data_file().file_path(),
        entry.data_file().partition().clone(),
        &[1],
    );
    table
        .new_transaction(None)
        .append_delete(vec![delete])
        .commit()
        .await
        .unwrap();

    // The deleted row is gone, the others keep their position in the file, also under a filter
    let after = positions(table.clone(), "WHERE id >= 12").await;
    assert_batches_eq!(
        [
            "+----+----------------+",
            "| id | __row_position |",
            "+----+----------------+",
            "| 12 | 2              |",
            "| 20 | 0              |",
            "| 21 | 1              |",
            "+----+----------------+",
        ],
        &after
    );
    let all = positions(table, "").await;
    assert_eq!(all.iter().map(|b| b.num_rows()).sum::<usize>(), 4);
}
