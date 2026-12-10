//! Resolves the columns of a data file by Iceberg field id instead of by name.
//!
//! DataFusion's default adapter matches file columns to table columns by name, which is wrong
//! once the table schema evolves: after a rename the old files' column is not found (NULLs),
//! and after a drop followed by an add of a column with the same name the old files' dropped
//! column is read as the new one. Parquet files written for Iceberg carry the field id of each
//! column (`PARQUET:field_id`), so the physical schema is aligned to the table schema by id
//! before the default adapter (casts, missing columns as NULL) does its work.
//!
//! Files without field ids keep being matched by name.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::error::Result;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr_adapter::{
    DefaultPhysicalExprAdapterFactory, PhysicalExprAdapter, PhysicalExprAdapterFactory,
};
use iceberg_rust::spec::arrow::schema::PARQUET_FIELD_ID_META_KEY;

fn field_id(field: &Field) -> Option<i32> {
    field
        .metadata()
        .get(PARQUET_FIELD_ID_META_KEY)
        .and_then(|id| id.parse().ok())
}

/// Aligns the file's schema to the table's by field id: a file column takes the name of the
/// table column with its id, and a file column no table column has the id of (dropped, or
/// shadowed by a different column of the same name) gets a name nothing can match.
fn align_physical_schema(logical: &Schema, physical: &Schema) -> Schema {
    let names_by_id: HashMap<i32, &str> = logical
        .fields()
        .iter()
        .filter_map(|f| field_id(f).map(|id| (id, f.name().as_str())))
        .collect();
    // The names the file's columns with a known id take, so that columns without one can't clash.
    let taken: HashSet<&str> = physical
        .fields()
        .iter()
        .filter_map(|f| field_id(f).and_then(|id| names_by_id.get(&id).copied()))
        .collect();

    // A second column with an id already seen can't be told apart from the first: leave it out.
    let mut seen = HashSet::new();
    let fields: Vec<Arc<Field>> = physical
        .fields()
        .iter()
        .enumerate()
        .map(|(idx, f)| match field_id(f).filter(|id| seen.insert(*id)) {
            Some(id) => match names_by_id.get(&id) {
                Some(name) if *name == f.name() => f.clone(),
                Some(name) => Arc::new(f.as_ref().clone().with_name(*name)),
                None => Arc::new(
                    f.as_ref()
                        .clone()
                        .with_name(format!("__iceberg_unmatched_{idx}")),
                ),
            },
            None if field_id(f).is_some() || taken.contains(f.name().as_str()) => Arc::new(
                f.as_ref()
                    .clone()
                    .with_name(format!("__iceberg_unmatched_{idx}")),
            ),
            None => f.clone(),
        })
        .collect();
    Schema::new_with_metadata(fields, physical.metadata().clone())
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
        let aligned = Arc::new(align_physical_schema(
            &logical_file_schema,
            &physical_file_schema,
        ));
        let inner =
            DefaultPhysicalExprAdapterFactory.create(logical_file_schema, Arc::clone(&aligned))?;
        Ok(Arc::new(FieldIdPhysicalExprAdapter {
            inner,
            aligned_file_schema: aligned,
            physical_file_schema,
        }))
    }
}

#[derive(Debug)]
struct FieldIdPhysicalExprAdapter {
    inner: Arc<dyn PhysicalExprAdapter>,
    aligned_file_schema: SchemaRef,
    // The file's schema as it is, whose names the reader looks columns up by.
    physical_file_schema: SchemaRef,
}

impl PhysicalExprAdapter for FieldIdPhysicalExprAdapter {
    fn rewrite(&self, expr: Arc<dyn PhysicalExpr>) -> Result<Arc<dyn PhysicalExpr>> {
        // The inner adapter saw the aligned names, in the file's column order: put the file's own
        // names back on the columns it resolved.
        self.inner
            .rewrite(expr)?
            .transform(|node| {
                // Only a column that is the aligned file column at its index is a file column.
                if let Some(column) = node.downcast_ref::<Column>() {
                    let aligned = self.aligned_file_schema.fields().get(column.index());
                    let physical = self.physical_file_schema.fields().get(column.index());
                    if let (Some(aligned), Some(field)) = (aligned, physical) {
                        if aligned.name() == column.name() && field.name() != column.name() {
                            return Ok(Transformed::yes(Arc::new(Column::new(
                                field.name(),
                                column.index(),
                            )) as _));
                        }
                    }
                }
                Ok(Transformed::no(node))
            })
            .map(|t| t.data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::DataType;

    fn col(name: &str, id: Option<i32>) -> Field {
        let f = Field::new(name, DataType::Int64, true);
        match id {
            Some(id) => f.with_metadata([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())]),
            None => f,
        }
    }

    #[test]
    fn duplicate_ids_resolve_to_one_column() {
        let logical = Schema::new(vec![col("new", Some(1))]);
        let physical = Schema::new(vec![col("a", Some(1)), col("b", Some(1))]);
        let names: Vec<String> = align_physical_schema(&logical, &physical)
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(names, ["new", "__iceberg_unmatched_1"]);
    }

    #[test]
    fn renames_and_drops_by_id() {
        let logical = Schema::new(vec![
            col("id", Some(1)),
            col("val", Some(2)),
            col("value", Some(5)),
        ]);
        let physical = Schema::new(vec![
            col("id", Some(1)),
            col("value", Some(2)),
            col("x", None),
        ]);
        let names: Vec<String> = align_physical_schema(&logical, &physical)
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(names, ["id", "val", "x"]);
    }
}
