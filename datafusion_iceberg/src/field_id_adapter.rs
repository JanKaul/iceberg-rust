//! Resolves the columns of a data file by Iceberg field id instead of by name.
//!
//! DataFusion's default adapter matches file columns to table columns by name, which is wrong
//! once the table schema evolves: after a rename the old files' column is not found (NULLs),
//! and after a drop followed by an add of a column with the same name the old files' dropped
//! column is read as the new one. Parquet files written for Iceberg carry the field id of each
//! column (`PARQUET:field_id`), so each table column is resolved to the file column with its id.
//!
//! The resolution happens once per file, when the file is opened, and costs nothing per batch.
//! A table column the file has no column for is read as NULL, and the default adapter keeps
//! doing the casts. Files without field ids keep being matched by name.
//!
//! Only top-level columns are resolved by id: the columns inside a struct are still matched by
//! name, as DataFusion does.
//!
//! The table's name mapping (`schema.name-mapping.default`) is not applied to files without
//! field ids.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::common::exec_err;
use datafusion::common::metadata::FieldMetadata;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::ScalarValue;
use datafusion::error::Result;
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr_adapter::{
    DefaultPhysicalExprAdapterFactory, PhysicalExprAdapter, PhysicalExprAdapterFactory,
};
use iceberg_rust::spec::arrow::schema::parquet_field_id as field_id;

/// The file column (its position and field) of a table column, if the file has one.
fn resolve<'a>(
    table_field: &Field,
    file: &'a Schema,
    file_ids: &HashMap<i32, (usize, &'a Field)>,
) -> Option<(usize, &'a Field)> {
    match field_id(table_field) {
        Some(id) => file_ids.get(&id).copied().or_else(|| {
            // A file column without an id (a file not written for Iceberg) is matched by name.
            file.column_with_name(table_field.name())
                .filter(|(_, f)| field_id(f).is_none())
        }),
        None => file.column_with_name(table_field.name()),
    }
}

/// The adapter factory for scans of Iceberg data and delete files, to pass to
/// `FileScanConfigBuilder::with_expr_adapter`.
pub(crate) fn field_id_expr_adapter() -> Option<Arc<dyn PhysicalExprAdapterFactory>> {
    Some(Arc::new(FieldIdPhysicalExprAdapterFactory))
}

/// Creates adapters that resolve file columns by field id.
#[derive(Debug)]
struct FieldIdPhysicalExprAdapterFactory;

impl PhysicalExprAdapterFactory for FieldIdPhysicalExprAdapterFactory {
    fn create(
        &self,
        logical_file_schema: SchemaRef,
        physical_file_schema: SchemaRef,
    ) -> Result<Arc<dyn PhysicalExprAdapter>> {
        let file_ids: HashMap<i32, (usize, &Field)> = physical_file_schema
            .fields()
            .iter()
            .enumerate()
            .filter_map(|(idx, f)| field_id(f).map(|id| (id, (idx, f.as_ref()))))
            .collect();

        // The table columns the file has, named as the file names them, and the ones it lacks.
        let mut known = Vec::new();
        let mut file_columns = HashMap::new();
        let mut missing = HashMap::new();
        for field in logical_file_schema.fields() {
            match resolve(field, &physical_file_schema, &file_ids) {
                Some((file_index, file_field)) => {
                    file_columns.insert(
                        field.name().clone(),
                        Column::new(file_field.name(), file_index),
                    );
                    known.push(Arc::new(
                        field.as_ref().clone().with_name(file_field.name()),
                    ));
                }
                None => {
                    missing.insert(field.name().clone(), Arc::clone(field));
                }
            }
        }
        // What the default adapter sees is the table as if it used the file's names.
        let inner = DefaultPhysicalExprAdapterFactory.create(
            Arc::new(Schema::new_with_metadata(
                known,
                logical_file_schema.metadata().clone(),
            )),
            physical_file_schema,
        )?;
        Ok(Arc::new(FieldIdPhysicalExprAdapter {
            inner,
            file_columns,
            missing,
        }))
    }
}

#[derive(Debug)]
struct FieldIdPhysicalExprAdapter {
    inner: Arc<dyn PhysicalExprAdapter>,
    // Table column name to its column in the file.
    file_columns: HashMap<String, Column>,
    // The table columns the file has no column for.
    missing: HashMap<String, Arc<Field>>,
}

impl PhysicalExprAdapter for FieldIdPhysicalExprAdapter {
    fn rewrite(&self, expr: Arc<dyn PhysicalExpr>) -> Result<Arc<dyn PhysicalExpr>> {
        let expr = expr
            .transform(|node| {
                let Some(column) = node.downcast_ref::<Column>() else {
                    return Ok(Transformed::no(node));
                };
                if let Some(file_column) = self.file_columns.get(column.name()) {
                    return Ok(if file_column == column {
                        Transformed::no(node)
                    } else {
                        Transformed::yes(Arc::new(file_column.clone()) as _)
                    });
                }
                match self.missing.get(column.name()) {
                    Some(field) if !field.is_nullable() => {
                        exec_err!(
                            "Non-nullable column '{}' is missing from the file",
                            field.name()
                        )
                    }
                    Some(field) => Ok(Transformed::yes(Arc::new(Literal::new_with_metadata(
                        ScalarValue::Null.cast_to(field.data_type())?,
                        Some(FieldMetadata::from(field.as_ref())),
                    )) as _)),
                    // Not a table column: not ours to resolve.
                    None => Ok(Transformed::no(node)),
                }
            })?
            .data;
        self.inner.rewrite(expr)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::DataType;
    use datafusion::parquet::arrow::PARQUET_FIELD_ID_META_KEY;

    fn col(name: &str, id: Option<i32>) -> Field {
        let f = Field::new(name, DataType::Int64, true);
        match id {
            Some(id) => f.with_metadata([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())]),
            None => f,
        }
    }

    fn rewrite(logical: Schema, physical: Schema, name: &str, index: usize) -> String {
        FieldIdPhysicalExprAdapterFactory
            .create(Arc::new(logical), Arc::new(physical))
            .unwrap()
            .rewrite(Arc::new(Column::new(name, index)))
            .unwrap()
            .to_string()
    }

    #[test]
    fn a_table_schema_without_ids_matches_by_name() {
        let logical = Schema::new(vec![col("id", None), col("value", None)]);
        let physical = Schema::new(vec![col("id", Some(1)), col("value", Some(2))]);
        // The default adapter may add a no-op cast for the differing field metadata.
        assert!(rewrite(logical, physical, "value", 1).contains("value@1"));
    }

    #[test]
    fn a_renamed_column_resolves_by_id_and_a_reused_name_does_not() {
        let physical = Schema::new(vec![col("id", Some(1)), col("value", Some(2))]);
        // RENAME value -> val
        let logical = Schema::new(vec![col("id", Some(1)), col("val", Some(2))]);
        assert_eq!(rewrite(logical, physical.clone(), "val", 1), "value@1");
        // DROP value, ADD another `value` with a new id
        let logical = Schema::new(vec![col("id", Some(1)), col("value", Some(5))]);
        assert_eq!(rewrite(logical, physical, "value", 1), "NULL");
    }
}
