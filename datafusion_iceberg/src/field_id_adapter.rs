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

/// Creates adapters that resolve file columns by field id.
#[derive(Debug)]
pub(crate) struct FieldIdPhysicalExprAdapterFactory;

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
