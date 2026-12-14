//! Resolves the columns of a data file by Iceberg field id, at any nesting depth.
//!
//! DataFusion's Parquet reader matches file columns to table columns by name, which is wrong
//! once the table schema evolves (renames read as NULL, a dropped column's data resurfaces under
//! a new column of the same name). This reader factory rewrites each file's footer metadata so
//! that every column, nested ones included, carries the name of the table column with the same
//! field id. The reader, statistics pruning, page and bloom filters, filter pushdown and the
//! default adapter then all see names that line up with the table, so they work unchanged.
//!
//! Files without field ids are resolved through the table's name mapping
//! (`schema.name-mapping.default`) and, failing that, by name.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};
use datafusion::error::{DataFusionError, Result};
use std::ops::Range;

use bytes::Bytes;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::ParquetFileReaderFactory;
use datafusion::parquet::arrow::arrow_reader::ArrowReaderOptions;
use datafusion::parquet::arrow::async_reader::AsyncFileReader;
use datafusion::parquet::arrow::{encode_arrow_schema, parquet_to_arrow_schema};
use datafusion::parquet::errors::Result as ParquetResult;
use datafusion::parquet::file::metadata::{
    FileMetaData, KeyValue, ParquetMetaData, ParquetMetaDataBuilder,
};
use datafusion::parquet::schema::types::{SchemaDescriptor, Type, TypePtr};
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use futures::future::BoxFuture;
use futures::FutureExt;
use iceberg_rust::spec::arrow::schema::PARQUET_FIELD_ID_META_KEY;
use serde::Deserialize;

/// Table property holding the default name mapping.
pub(crate) const NAME_MAPPING_PROPERTY: &str = "schema.name-mapping.default";

/// A node of the table's name mapping: names that stood for a field id in files without ids.
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct NameMapping {
    #[serde(rename = "field-id")]
    field_id: Option<i32>,
    #[serde(default)]
    names: Vec<String>,
    #[serde(default)]
    fields: Vec<NameMapping>,
}

impl NameMapping {
    pub(crate) fn parse(json: &str) -> Result<Vec<NameMapping>> {
        serde_json::from_str(json)
            .map_err(|e| DataFusionError::External(format!("invalid name mapping: {e}").into()))
    }

    fn named<'a>(mapping: Option<&'a [NameMapping]>, name: &str) -> Option<&'a NameMapping> {
        mapping?.iter().find(|m| m.names.iter().any(|n| n == name))
    }
}

fn field_id(field: &Field) -> Option<i32> {
    field
        .metadata()
        .get(PARQUET_FIELD_ID_META_KEY)
        .and_then(|id| id.parse().ok())
}

fn unmatched(idx: usize) -> String {
    format!("__iceberg_unmatched_{idx}")
}

/// Wraps a Parquet reader factory so the footers it returns name columns like the table does.
#[derive(Debug)]
pub(crate) struct FieldIdReaderFactory {
    inner: Arc<dyn ParquetFileReaderFactory>,
    /// The table's schema, minus partition columns, with `PARQUET:field_id` on its fields.
    logical: SchemaRef,
    name_mapping: Option<Arc<Vec<NameMapping>>>,
}

impl FieldIdReaderFactory {
    pub(crate) fn new(
        inner: Arc<dyn ParquetFileReaderFactory>,
        logical: SchemaRef,
        name_mapping: Option<Vec<NameMapping>>,
    ) -> Self {
        Self {
            inner,
            logical,
            name_mapping: name_mapping.map(Arc::new),
        }
    }
}

impl ParquetFileReaderFactory for FieldIdReaderFactory {
    fn create_reader(
        &self,
        partition_index: usize,
        partitioned_file: PartitionedFile,
        metadata_size_hint: Option<usize>,
        metrics: &ExecutionPlanMetricsSet,
    ) -> Result<Box<dyn AsyncFileReader + Send>> {
        let inner = self.inner.create_reader(
            partition_index,
            partitioned_file,
            metadata_size_hint,
            metrics,
        )?;
        Ok(Box::new(FieldIdFileReader {
            inner,
            logical: self.logical.clone(),
            name_mapping: self.name_mapping.clone(),
        }))
    }
}

struct FieldIdFileReader {
    inner: Box<dyn AsyncFileReader + Send>,
    logical: SchemaRef,
    name_mapping: Option<Arc<Vec<NameMapping>>>,
}

impl AsyncFileReader for FieldIdFileReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, ParquetResult<Bytes>> {
        self.inner.get_bytes(range)
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, ParquetResult<Vec<Bytes>>> {
        self.inner.get_byte_ranges(ranges)
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, ParquetResult<Arc<ParquetMetaData>>> {
        async move {
            let metadata = self.inner.get_metadata(options).await?;
            align_metadata(
                &metadata,
                &self.logical,
                self.name_mapping.as_deref().map(|m| m.as_slice()),
            )
        }
        .boxed()
    }
}

const ARROW_SCHEMA_KEY: &str = "ARROW:schema";

/// The footer with every column renamed to the table column of its field id. The row groups and
/// the page index are shared with the original: only the schema (and the Arrow schema hint
/// derived from it) changes, and the data pages don't depend on names.
fn align_metadata(
    metadata: &Arc<ParquetMetaData>,
    logical: &Schema,
    mapping: Option<&[NameMapping]>,
) -> ParquetResult<Arc<ParquetMetaData>> {
    let file = metadata.file_metadata();
    let physical = parquet_to_arrow_schema(file.schema_descr(), file.key_value_metadata())?;
    let aligned = Schema::new_with_metadata(
        align_fields(physical.fields(), logical.fields(), mapping),
        physical.metadata().clone(),
    );
    if aligned.fields() == physical.fields() {
        return Ok(metadata.clone());
    }

    let root = file.schema_descr().root_schema();
    let children = root
        .get_fields()
        .iter()
        .zip(aligned.fields())
        .map(|(t, f)| rename_like(t, f))
        .collect::<ParquetResult<Vec<_>>>()?;
    let root = Type::group_type_builder(root.name())
        .with_fields(children)
        .build()?;
    let kv = file.key_value_metadata().map(|kv| {
        kv.iter()
            .map(|e| {
                if e.key == ARROW_SCHEMA_KEY {
                    KeyValue::new(ARROW_SCHEMA_KEY.to_string(), encode_arrow_schema(&aligned))
                } else {
                    e.clone()
                }
            })
            .collect()
    });
    let file = FileMetaData::new(
        file.version(),
        file.num_rows(),
        file.created_by().map(str::to_string),
        kv,
        Arc::new(SchemaDescriptor::new(Arc::new(root))),
        file.column_orders().cloned(),
    );

    let mut builder = (**metadata).clone().into_builder();
    let row_groups = builder.take_row_groups();
    let page_index = builder.take_page_index();
    Ok(Arc::new(
        ParquetMetaDataBuilder::new(file)
            .set_row_groups(row_groups)
            .set_page_index(page_index)
            .build(),
    ))
}

/// `t` under the name of `f`, with the fields nested in it renamed like those of `f`.
fn rename_like(t: &Type, f: &Field) -> ParquetResult<TypePtr> {
    rebuild(t, f.name(), nested_like(t, f.data_type())?).map(Arc::new)
}

/// The renamed children of a group, positional against the Arrow type. List elements and map
/// entries keep their (spec-mandated) names, the fields nested in them are renamed.
fn nested_like(t: &Type, dt: &DataType) -> ParquetResult<Option<Vec<TypePtr>>> {
    if !t.is_group() {
        return Ok(None);
    }
    let keep = |t: &Type, dt: &DataType| rebuild(t, t.name(), nested_like(t, dt)?).map(Arc::new);
    Ok(match dt {
        DataType::Struct(fields) if fields.len() == t.get_fields().len() => Some(
            t.get_fields()
                .iter()
                .zip(fields)
                .map(|(t, f)| rename_like(t, f))
                .collect::<ParquetResult<_>>()?,
        ),
        // group (LIST) { repeated group list { element } }
        DataType::List(item) | DataType::LargeList(item) => match t.get_fields() {
            [repeated] if repeated.is_group() && repeated.get_fields().len() == 1 => {
                let element = keep(&repeated.get_fields()[0], item.data_type())?;
                Some(vec![Arc::new(rebuild(
                    repeated,
                    repeated.name(),
                    Some(vec![element]),
                )?)])
            }
            _ => None,
        },
        // group (MAP) { repeated group key_value { key, value } }
        DataType::Map(entries, _) => match (t.get_fields(), entries.data_type()) {
            ([repeated], DataType::Struct(kv))
                if repeated.is_group() && repeated.get_fields().len() == kv.len() =>
            {
                let kv = repeated
                    .get_fields()
                    .iter()
                    .zip(kv)
                    .map(|(t, f)| keep(t, f.data_type()))
                    .collect::<ParquetResult<Vec<_>>>()?;
                Some(vec![Arc::new(rebuild(
                    repeated,
                    repeated.name(),
                    Some(kv),
                )?)])
            }
            _ => None,
        },
        _ => None,
    })
}

/// A copy of `t` under another name and, for a group, other children.
fn rebuild(t: &Type, name: &str, children: Option<Vec<TypePtr>>) -> ParquetResult<Type> {
    let info = t.get_basic_info();
    let id = info.has_id().then(|| info.id());
    match t {
        Type::PrimitiveType {
            physical_type,
            type_length,
            scale,
            precision,
            ..
        } => Type::primitive_type_builder(name, *physical_type)
            .with_repetition(info.repetition())
            .with_converted_type(info.converted_type())
            .with_logical_type(info.logical_type_ref().cloned())
            .with_length(*type_length)
            .with_precision(*precision)
            .with_scale(*scale)
            .with_id(id)
            .build(),
        Type::GroupType { fields, .. } => {
            let mut b = Type::group_type_builder(name)
                .with_converted_type(info.converted_type())
                .with_logical_type(info.logical_type_ref().cloned())
                .with_fields(children.unwrap_or_else(|| fields.clone()))
                .with_id(id);
            if info.has_repetition() {
                b = b.with_repetition(info.repetition());
            }
            b.build()
        }
    }
}

/// Aligns the fields of one level of the file to the table's by id. A file field takes the
/// name of the table field with its id; one no table field has the id of (dropped, shadowed by
/// another column of the same name, or a duplicate id) gets a name nothing can match.
fn align_fields(file: &Fields, logical: &Fields, mapping: Option<&[NameMapping]>) -> Vec<FieldRef> {
    let by_id: HashMap<i32, &FieldRef> = logical
        .iter()
        .filter_map(|f| field_id(f).map(|id| (id, f)))
        .collect();
    // The id of a file field: its own, else the one the name mapping gives its name. The first
    // field with an id wins, later ones can't be told apart from it.
    let mut seen = HashSet::new();
    let ids: Vec<Option<i32>> = file
        .iter()
        .map(|f| {
            field_id(f)
                .or_else(|| NameMapping::named(mapping, f.name()).and_then(|m| m.field_id))
                .filter(|id| seen.insert(*id))
        })
        .collect();
    // Names taken by columns resolved by id, which columns without one can't clash with.
    let taken: HashSet<&str> = ids
        .iter()
        .flatten()
        .filter_map(|id| by_id.get(id).map(|f| f.name().as_str()))
        .collect();

    file.iter()
        .zip(&ids)
        .enumerate()
        .map(|(idx, (f, id))| {
            let children = NameMapping::named(mapping, f.name()).map(|m| m.fields.as_slice());
            match id {
                Some(id) => match by_id.get(id) {
                    Some(l) => Arc::new(
                        f.as_ref()
                            .clone()
                            .with_name(l.name())
                            .with_data_type(align_type(f.data_type(), l.data_type(), children)),
                    ),
                    None => Arc::new(f.as_ref().clone().with_name(unmatched(idx))),
                },
                None if field_id(f).is_some() || taken.contains(f.name().as_str()) => {
                    Arc::new(f.as_ref().clone().with_name(unmatched(idx)))
                }
                // No id and no mapping: matched by name, nested fields included.
                None => match logical.iter().find(|l| l.name() == f.name()) {
                    Some(l) => Arc::new(f.as_ref().clone().with_data_type(align_type(
                        f.data_type(),
                        l.data_type(),
                        children,
                    ))),
                    None => f.clone(),
                },
            }
        })
        .collect()
}

/// Aligns the fields nested in a type. List elements and map entries are positional.
fn align_type(file: &DataType, logical: &DataType, mapping: Option<&[NameMapping]>) -> DataType {
    match (file, logical) {
        (DataType::Struct(f), DataType::Struct(l)) => {
            DataType::Struct(Fields::from(align_fields(f, l, mapping)))
        }
        (DataType::List(f), DataType::List(l)) => DataType::List(align_item(f, l, mapping)),
        (DataType::LargeList(f), DataType::LargeList(l)) => {
            DataType::LargeList(align_item(f, l, mapping))
        }
        (DataType::Map(f, sorted), DataType::Map(l, _)) => {
            DataType::Map(align_item(f, l, mapping), *sorted)
        }
        _ => file.clone(),
    }
}

/// A list element or map entry: keeps its name, the fields nested in it are aligned.
fn align_item(file: &FieldRef, logical: &FieldRef, mapping: Option<&[NameMapping]>) -> FieldRef {
    let children = NameMapping::named(mapping, "element").map(|m| m.fields.as_slice());
    Arc::new(file.as_ref().clone().with_data_type(align_type(
        file.data_type(),
        logical.data_type(),
        children,
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(name: &str, id: Option<i32>, t: DataType) -> Field {
        let f = Field::new(name, t, true);
        match id {
            Some(id) => f.with_metadata([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())]),
            None => f,
        }
    }

    fn names(fields: &[FieldRef]) -> Vec<String> {
        fields.iter().map(|f| f.name().clone()).collect()
    }

    fn flat(names: &[&str], ids: &[Option<i32>]) -> Fields {
        Fields::from(
            names
                .iter()
                .zip(ids)
                .map(|(n, i)| col(n, *i, DataType::Int64))
                .collect::<Vec<_>>(),
        )
    }

    #[test]
    fn renames_and_drops_by_id() {
        let logical = flat(&["id", "val", "value"], &[Some(1), Some(2), Some(5)]);
        let file = flat(&["id", "value", "x"], &[Some(1), Some(2), None]);
        assert_eq!(
            names(&align_fields(&file, &logical, None)),
            ["id", "val", "x"]
        );
    }

    #[test]
    fn duplicate_ids_resolve_to_one_column() {
        let logical = flat(&["new"], &[Some(1)]);
        let file = flat(&["a", "b"], &[Some(1), Some(1)]);
        assert_eq!(
            names(&align_fields(&file, &logical, None)),
            ["new", "__iceberg_unmatched_1"]
        );
    }

    #[test]
    fn nested_fields_follow_their_ids() {
        let logical = Fields::from(vec![col(
            "s",
            Some(1),
            DataType::Struct(flat(&["b", "c"], &[Some(2), Some(4)])),
        )]);
        let file = Fields::from(vec![col(
            "s",
            Some(1),
            DataType::Struct(flat(&["a", "c"], &[Some(2), Some(3)])),
        )]);
        let aligned = align_fields(&file, &logical, None);
        let DataType::Struct(inner) = aligned[0].data_type() else {
            panic!("struct")
        };
        // `a` is renamed to `b`; `c` is a different column (id 3) than the table's `c` (id 4)
        let inner: Vec<_> = inner.iter().cloned().collect();
        assert_eq!(names(&inner), ["b", "__iceberg_unmatched_1"]);
    }

    #[test]
    fn name_mapping_gives_ids_to_files_without() {
        let logical = flat(&["val"], &[Some(2)]);
        let file = flat(&["value"], &[None]);
        let mapping =
            NameMapping::parse(r#"[{"field-id": 2, "names": ["value", "val"]}]"#).unwrap();
        assert_eq!(
            names(&align_fields(&file, &logical, Some(&mapping))),
            ["val"]
        );
    }
}
