//! Manifest file handling and data file tracking for Iceberg tables.
//!
//! This module provides the core types and implementations for working with manifest files,
//! which track the data files that comprise an Iceberg table. Key components include:
//!
//! - [`ManifestEntry`] - Entries tracking data file additions and deletions
//! - [`DataFile`] - Metadata about data files including statistics and metrics
//! - [`Content`] - Types of content stored in data files (data vs deletes)
//! - [`Status`] - Tracking additions and deletions of files
//! - [`FileFormat`] - Supported file formats (Avro, ORC, Parquet)
//!
//! Manifest files are a key part of Iceberg's architecture, providing metadata about
//! data files and enabling efficient file pruning during queries.

use std::collections::HashMap;

use apache_avro::Schema as AvroSchema;
use derive_builder::Builder;
use derive_getters::Getters;
use serde::{de::DeserializeOwned, ser::SerializeSeq, Deserialize, Serialize};
use serde_bytes::ByteBuf;
use serde_repr::{Deserialize_repr, Serialize_repr};

use crate::{error::Error, partition::BoundPartitionField};

use super::{
    decimal::decimal_scale,
    partition::PartitionSpec,
    schema::Schema,
    table_metadata::FormatVersion,
    types::{PrimitiveType, StructType, Type},
    values::{Struct, Value},
};

/// Entry in manifest with the iceberg spec version 2.
#[derive(Debug, Serialize, PartialEq, Clone, Getters, Builder)]
#[serde(into = "ManifestEntryEnum")]
#[builder(build_fn(error = "Error"), setter(prefix = "with"))]
pub struct ManifestEntry {
    /// Table format version
    format_version: FormatVersion,
    /// Used to track additions and deletions
    status: Status,
    /// Snapshot id where the file was added, or deleted if status is 2.
    /// Inherited when null.
    #[builder(setter(strip_option), default)]
    snapshot_id: Option<i64>,
    /// Sequence number when the file was added. Inherited when null.
    #[builder(setter(strip_option), default)]
    sequence_number: Option<i64>,
    /// File path, partition tuple, metrics, …
    data_file: DataFile,
}

impl ManifestEntry {
    /// Creates a new builder for constructing a ManifestEntry.
    ///
    /// The builder provides a fluent interface for setting all the fields of a ManifestEntry.
    /// Use this when you need to create a new manifest entry with custom values.
    ///
    /// # Returns
    /// * A new ManifestEntryBuilder instance with default values
    pub fn builder() -> ManifestEntryBuilder {
        ManifestEntryBuilder::default()
    }

    /// Returns a mutable reference to the status field of this manifest entry.
    ///
    /// This allows modifying the status to track additions and deletions of data files.
    pub fn status_mut(&mut self) -> &mut Status {
        &mut self.status
    }

    /// Returns a mutable reference to the sequence number field of this manifest entry.
    ///
    /// The sequence number tracks the order of changes to a table. Modifying this allows
    /// updating the sequence number when new changes are made.
    pub fn sequence_number_mut(&mut self) -> &mut Option<i64> {
        &mut self.sequence_number
    }

    /// Returns a mutable reference to the snapshot ID field of this manifest entry.
    ///
    /// The snapshot ID identifies which snapshot added or deleted this data file.
    /// Modifying this allows updating which snapshot this manifest entry belongs to.
    pub fn snapshot_id_mut(&mut self) -> &mut Option<i64> {
        &mut self.snapshot_id
    }

    /// Casts this entry's partition tuple to the output types of `partition_spec` under `schema`.
    pub fn cast_partition(
        mut self,
        schema: &Schema,
        partition_spec: &PartitionSpec,
    ) -> Result<Self, Error> {
        self.data_file.promote_bounds_to_schema(schema);
        let partition = std::mem::replace(
            &mut self.data_file.partition,
            Struct::from_iter(Vec::<(String, Option<Value>)>::new()),
        );
        self.data_file.partition = partition.cast(schema.fields(), partition_spec.fields())?;
        Ok(self)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FirstRowIdInheritanceMode {
    Assign(i64),
    Clear,
    Preserve,
}

/// Applies Iceberg v3 first-row-ID inheritance while reading manifest entries.
///
/// A committed data manifest with a manifest-level first row ID assigns that ID
/// to live data files that do not already carry one, advancing by each assigned
/// file's record count. A committed manifest without an ID predates row lineage,
/// so per-file IDs are cleared. Uncommitted manifests without an ID preserve
/// their entries because manifest-list assignment has not happened yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FirstRowIdInheritance {
    mode: FirstRowIdInheritanceMode,
}

impl FirstRowIdInheritance {
    /// Creates inheritance state for a manifest read from a committed manifest list.
    pub fn for_committed_manifest(first_row_id: Option<i64>) -> Self {
        Self {
            mode: first_row_id.map_or(
                FirstRowIdInheritanceMode::Clear,
                FirstRowIdInheritanceMode::Assign,
            ),
        }
    }

    /// Creates inheritance state for a manifest that has not been committed yet.
    pub fn for_uncommitted_manifest(first_row_id: Option<i64>) -> Self {
        Self {
            mode: first_row_id.map_or(
                FirstRowIdInheritanceMode::Preserve,
                FirstRowIdInheritanceMode::Assign,
            ),
        }
    }

    /// Applies inheritance to one entry in manifest order.
    pub fn apply(&mut self, entry: &mut ManifestEntry) -> Result<(), Error> {
        match &mut self.mode {
            FirstRowIdInheritanceMode::Clear => {
                entry.data_file.first_row_id = None;
            }
            FirstRowIdInheritanceMode::Preserve => {}
            FirstRowIdInheritanceMode::Assign(next_row_id) => {
                if entry.status == Status::Deleted
                    || entry.data_file.content != Content::Data
                    || entry.data_file.first_row_id.is_some()
                {
                    return Ok(());
                }

                let record_count = entry.data_file.record_count;
                if record_count < 0 {
                    return Err(Error::InvalidFormat(
                        "data file record count must be non-negative".to_string(),
                    ));
                }

                let first_row_id = *next_row_id;
                *next_row_id = first_row_id.checked_add(record_count).ok_or_else(|| {
                    Error::InvalidFormat("first row id inheritance overflow".to_string())
                })?;
                entry.data_file.first_row_id = Some(first_row_id);
            }
        }
        Ok(())
    }
}

impl ManifestEntry {
    pub fn try_from_v3(
        value: ManifestEntryV3,
        schema: &Schema,
        partition_spec: &PartitionSpec,
    ) -> Result<Self, Error> {
        Ok(ManifestEntry {
            format_version: FormatVersion::V3,
            status: value.status,
            snapshot_id: value.snapshot_id,
            sequence_number: value.sequence_number,
            data_file: DataFile::try_from_v3(value.data_file, schema, partition_spec)?,
        })
    }

    pub fn try_from_v2(
        value: ManifestEntryV2,
        schema: &Schema,
        partition_spec: &PartitionSpec,
    ) -> Result<Self, Error> {
        Ok(ManifestEntry {
            format_version: FormatVersion::V2,
            status: value.status,
            snapshot_id: value.snapshot_id,
            sequence_number: value.sequence_number,
            data_file: DataFile::try_from_v2(value.data_file, schema, partition_spec)?,
        })
    }

    pub fn try_from_v1(
        value: ManifestEntryV1,
        schema: &Schema,
        partition_spec: &PartitionSpec,
    ) -> Result<Self, Error> {
        Ok(ManifestEntry {
            format_version: FormatVersion::V2,
            status: value.status,
            snapshot_id: Some(value.snapshot_id),
            sequence_number: None,
            data_file: DataFile::try_from_v1(value.data_file, schema, partition_spec)?,
        })
    }
}

/// Entry in manifest
#[derive(Debug, Serialize, Deserialize, PartialEq, Clone)]
#[serde(untagged)]
pub enum ManifestEntryEnum {
    /// Manifest entry version 3
    V3(ManifestEntryV3),
    /// Manifest entry version 2
    V2(ManifestEntryV2),
    /// Manifest entry version 1
    V1(ManifestEntryV1),
}

/// Entry in manifest with the iceberg spec version 3.
#[derive(Debug, Serialize, Deserialize, PartialEq, Clone)]
pub struct ManifestEntryV3 {
    /// Used to track additions and deletions
    pub status: Status,
    /// Snapshot id where the file was added, or deleted if status is 2.
    /// Inherited when null.
    pub snapshot_id: Option<i64>,
    /// Sequence number when the file was added. Inherited when null.
    pub sequence_number: Option<i64>,
    /// File path, partition tuple, metrics, …
    pub data_file: DataFileV3,
}

/// Entry in manifest with the iceberg spec version 2.
#[derive(Debug, Serialize, Deserialize, PartialEq, Clone)]
pub struct ManifestEntryV2 {
    /// Used to track additions and deletions
    pub status: Status,
    /// Snapshot id where the file was added, or deleted if status is 2.
    /// Inherited when null.
    pub snapshot_id: Option<i64>,
    /// Sequence number when the file was added. Inherited when null.
    pub sequence_number: Option<i64>,
    /// File path, partition tuple, metrics, …
    pub data_file: DataFileV2,
}

/// Entry in manifest with the iceberg spec version 1.
#[derive(Debug, Serialize, Deserialize, PartialEq, Clone)]
pub struct ManifestEntryV1 {
    /// Used to track additions and deletions
    pub status: Status,
    /// Snapshot id where the file was added, or deleted if status is 2.
    /// Inherited when null.
    pub snapshot_id: i64,
    /// File path, partition tuple, metrics, …
    pub data_file: DataFileV1,
}

impl From<ManifestEntry> for ManifestEntryEnum {
    fn from(value: ManifestEntry) -> Self {
        match value.format_version {
            FormatVersion::V3 => ManifestEntryEnum::V3(value.into()),
            FormatVersion::V2 => ManifestEntryEnum::V2(value.into()),
            FormatVersion::V1 => ManifestEntryEnum::V1(value.into()),
        }
    }
}

impl From<ManifestEntry> for ManifestEntryV3 {
    fn from(value: ManifestEntry) -> Self {
        ManifestEntryV3 {
            status: value.status,
            snapshot_id: value.snapshot_id,
            sequence_number: value.sequence_number,
            data_file: value.data_file.into(),
        }
    }
}

impl From<ManifestEntry> for ManifestEntryV2 {
    fn from(value: ManifestEntry) -> Self {
        ManifestEntryV2 {
            status: value.status,
            snapshot_id: value.snapshot_id,
            sequence_number: value.sequence_number,
            data_file: value.data_file.into(),
        }
    }
}

impl From<ManifestEntry> for ManifestEntryV1 {
    fn from(v1: ManifestEntry) -> Self {
        ManifestEntryV1 {
            status: v1.status,
            snapshot_id: v1.snapshot_id.unwrap_or(0),
            data_file: v1.data_file.into(),
        }
    }
}

impl From<ManifestEntryV1> for ManifestEntryV2 {
    fn from(v1: ManifestEntryV1) -> Self {
        ManifestEntryV2 {
            status: v1.status,
            snapshot_id: Some(v1.snapshot_id),
            sequence_number: Some(0),
            data_file: v1.data_file.into(),
        }
    }
}

impl ManifestEntry {
    /// Get schema of manifest entry.
    pub fn schema(
        partition_schema: &str,
        format_version: &FormatVersion,
    ) -> Result<AvroSchema, Error> {
        let schema = match format_version {
            FormatVersion::V1 => {
                let datafile_schema = DataFileV1::schema(partition_schema);
                r#"{
            "type": "record",
            "name": "manifest_entry",
            "fields": [
                {
                    "name": "status",
                    "type": "int",
                    "field-id": 0
                },
                {
                    "name": "snapshot_id",
                    "type": "long",
                    "field-id": 1
                },
                {
                    "name": "data_file",
                    "type": "#
                    .to_owned()
                    + &datafile_schema
                    + r#",
                    "field-id": 2
                }
            ]
        }"#
            }
            FormatVersion::V2 => {
                let datafile_schema = DataFileV2::schema(partition_schema);
                r#"{
            "type": "record",
            "name": "manifest_entry",
            "fields": [
                {
                    "name": "status",
                    "type": "int",
                    "field-id": 0
                },
                {
                    "name": "snapshot_id",
                    "type": [
                        "null",
                        "long"
                    ],
                    "default": null,
                    "field-id": 1
                },
                {
                    "name": "sequence_number",
                    "type": [
                        "null",
                        "long"
                    ],
                    "default": null,
                    "field-id": 3
                },
                {
                    "name": "data_file",
                    "type": "#
                    .to_owned()
                    + &datafile_schema
                    + r#",
                    "field-id": 2
                }
            ]
        }"#
            }
            FormatVersion::V3 => {
                let datafile_schema = DataFileV3::schema(partition_schema);
                r#"{
            "type": "record",
            "name": "manifest_entry",
            "fields": [
                {
                    "name": "status",
                    "type": "int",
                    "field-id": 0
                },
                {
                    "name": "snapshot_id",
                    "type": [
                        "null",
                        "long"
                    ],
                    "default": null,
                    "field-id": 1
                },
                {
                    "name": "sequence_number",
                    "type": [
                        "null",
                        "long"
                    ],
                    "default": null,
                    "field-id": 3
                },
                {
                    "name": "data_file",
                    "type": "#
                    .to_owned()
                    + &datafile_schema
                    + r#",
                    "field-id": 2
                }
            ]
        }"#
            }
        };
        AvroSchema::parse_str(&schema).map_err(Into::into)
    }
}

#[derive(Debug, Serialize_repr, Deserialize_repr, PartialEq, Eq, Clone, Copy)]
#[repr(u8)]
/// Used to track additions and deletions
pub enum Status {
    /// Existing files
    Existing = 0,
    /// Added files
    Added = 1,
    /// Deleted files
    Deleted = 2,
}

#[derive(Debug, Serialize_repr, Deserialize_repr, PartialEq, Eq, Clone)]
#[repr(u8)]
/// Type of content stored by the data file.
pub enum Content {
    /// Data.
    Data = 0,
    /// Deletes at position.
    PositionDeletes = 1,
    /// Delete by equality.
    EqualityDeletes = 2,
}

impl TryFrom<Vec<u8>> for Content {
    type Error = Error;
    fn try_from(value: Vec<u8>) -> Result<Self, Self::Error> {
        match String::from_utf8(value)?.to_uppercase().as_str() {
            "DATA" => Ok(Content::Data),
            "POSITION DELETES" => Ok(Content::PositionDeletes),
            "EQUALITY DELETES" => Ok(Content::EqualityDeletes),
            _ => Err(Error::Conversion(
                "string".to_string(),
                "content".to_string(),
            )),
        }
    }
}

impl From<Content> for Vec<u8> {
    fn from(value: Content) -> Self {
        match value {
            Content::Data => "DATA".as_bytes().to_owned(),
            Content::PositionDeletes => "POSITION DELETES".as_bytes().to_owned(),
            Content::EqualityDeletes => "EQUALITY DELETES".as_bytes().to_owned(),
        }
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
#[repr(u8)]
/// Name of file format
pub enum FileFormat {
    /// Avro file
    Avro = 0,
    /// Orc file
    Orc = 1,
    /// Parquet file
    Parquet = 2,
    /// Puffin file, the format of the deletion vectors of Iceberg v3
    Puffin = 3,
}

/// Serialize for PrimitiveType wit special handling for
/// Decimal and Fixed types.
impl Serialize for FileFormat {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use FileFormat::*;
        match self {
            Avro => serializer.serialize_str("AVRO"),
            Orc => serializer.serialize_str("ORC"),
            Parquet => serializer.serialize_str("PARQUET"),
            Puffin => serializer.serialize_str("PUFFIN"),
        }
    }
}

/// Serialize for PrimitiveType wit special handling for
/// Decimal and Fixed types.
impl<'de> Deserialize<'de> for FileFormat {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        // Writers differ in casing (e.g. ClickHouse writes "Parquet"), so match case-insensitively.
        match s.to_uppercase().as_str() {
            "AVRO" => Ok(FileFormat::Avro),
            "ORC" => Ok(FileFormat::Orc),
            "PARQUET" => Ok(FileFormat::Parquet),
            "PUFFIN" => Ok(FileFormat::Puffin),
            _ => Err(serde::de::Error::custom(format!(
                "Invalid data file format: {s}."
            ))),
        }
    }
}

/// Get schema for partition values depending on partition spec and table schema
pub fn partition_value_schema(spec: &[BoundPartitionField<'_>]) -> Result<String, Error> {
    Ok(spec
        .iter()
        .map(|field| {
            let data_type = avro_schema_datatype(field.field_type());
            Ok::<_, Error>(
                r#"
                {
                    "name": ""#
                    .to_owned()
                    + field.name()
                    + r#"", 
                    "type":  ["null",""#
                    + &format!("{}", data_type)
                    + r#""],
                    "field-id": "#
                    + &field.field_id().to_string()
                    + r#",
                    "default": null
                },"#,
            )
        })
        .try_fold(
            r#"{"type": "record","name": "r102","fields": ["#.to_owned(),
            |acc, x| {
                let result = acc + &x?;
                Ok::<_, Error>(result)
            },
        )?
        .trim_end_matches(',')
        .to_owned()
        + r#"]}"#)
}

fn avro_schema_datatype(data_type: &Type) -> Type {
    match data_type {
        Type::Primitive(prim) => match prim {
            PrimitiveType::Date => Type::Primitive(PrimitiveType::Int),
            PrimitiveType::Time => Type::Primitive(PrimitiveType::Long),
            PrimitiveType::Timestamp => Type::Primitive(PrimitiveType::Long),
            PrimitiveType::Timestamptz => Type::Primitive(PrimitiveType::Long),
            p => Type::Primitive(p.clone()),
        },
        t => t.clone(),
    }
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq, Clone)]
struct KeyValue<T: Serialize + Clone> {
    key: i32,
    value: T,
}

/// Utility struct to convert avro maps to rust hashmaps. Derefences to a Hashmap.
#[derive(Debug, PartialEq, Eq, Clone)]
pub struct AvroMap<T: Serialize + Clone>(pub HashMap<i32, T>);

impl<T: Serialize + Clone> core::ops::Deref for AvroMap<T> {
    type Target = HashMap<i32, T>;

    fn deref(self: &'_ AvroMap<T>) -> &'_ Self::Target {
        &self.0
    }
}

impl<T: Serialize + Clone> core::ops::DerefMut for AvroMap<T> {
    fn deref_mut(self: &'_ mut AvroMap<T>) -> &'_ mut Self::Target {
        &mut self.0
    }
}

impl<T: Serialize + Clone> Serialize for AvroMap<T> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let entries = self
            .0
            .iter()
            .map(|(key, value)| KeyValue {
                key: *key,
                value: (*value).clone(),
            })
            .collect::<Vec<KeyValue<T>>>();
        let mut seq = serializer.serialize_seq(Some(entries.len()))?;
        for element in entries {
            seq.serialize_element(&element)?;
        }
        seq.end()
    }
}

impl<'de, T: Serialize + DeserializeOwned + Clone> Deserialize<'de> for AvroMap<T> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let vec: Vec<KeyValue<T>> = Vec::deserialize(deserializer)?;
        Ok(AvroMap(HashMap::from_iter(
            vec.into_iter().map(|x| (x.key, x.value)),
        )))
    }
}

impl AvroMap<ByteBuf> {
    /// Converts a map of byte buffers into a map of typed Iceberg values using the provided schema.
    ///
    /// # Arguments
    /// * `schema` - The struct type schema used to determine the correct type for each value
    ///
    /// # Returns
    /// * `Result<HashMap<i32, Value>, Error>` - A map of field IDs to their typed values, or an error if conversion fails.
    ///   Field IDs not found in the top-level schema (e.g. nested struct fields) are skipped,
    ///   since bounds are optional pruning statistics that are safe to discard.
    fn into_value_map(self, schema: &StructType) -> Result<HashMap<i32, Value>, Error> {
        self.0
            .into_iter()
            .filter_map(|(k, v)| {
                let field = schema.get(k as usize)?;
                Some(decode_bound(&v, &field.field_type).map(|val| (k, val)))
            })
            .collect()
    }
}

/// Decodes a manifest bound from its single-value-serialized bytes against the current field type.
///
/// Type promotion does not rewrite existing bounds, so a bound may be encoded at a narrower
/// write-time type than the current schema reports. Per the Iceberg spec, the write-time type is
/// inferred from the byte length: a 4-byte bound for a current `long`/`double`/`timestamp` was
/// written as `int`/`float`/`date` and is promoted here. All other cases (including decimals, which
/// decode at any width from the scale in `data_type`) fall through to the plain single-value
/// decoding.
pub(crate) fn decode_bound(bytes: &[u8], data_type: &Type) -> Result<Value, Error> {
    match (data_type, bytes.len()) {
        (Type::Primitive(PrimitiveType::Long), 4) => Ok(Value::LongInt(i64::from(
            i32::from_le_bytes(bytes.try_into()?),
        ))),
        (Type::Primitive(PrimitiveType::Double), 4) => Ok(Value::Double(
            ordered_float::OrderedFloat(f64::from(f32::from_le_bytes(bytes.try_into()?))),
        )),
        (Type::Primitive(PrimitiveType::Timestamp), 4) => {
            Value::Date(i32::from_le_bytes(bytes.try_into()?)).cast(data_type)
        }
        _ => Value::try_from_bytes(bytes, data_type),
    }
}

impl From<HashMap<i32, Value>> for AvroMap<ByteBuf> {
    fn from(value: HashMap<i32, Value>) -> Self {
        AvroMap(HashMap::from_iter(
            value.into_iter().map(|(k, v)| (k, v.into())),
        ))
    }
}

#[derive(Debug, PartialEq, Clone, Getters, Builder)]
#[builder(build_fn(error = "Error"), setter(prefix = "with"))]
/// DataFile found in Manifest.
pub struct DataFile {
    ///Type of content in data file.
    content: Content,
    /// Full URI for the file with a FS scheme.
    file_path: String,
    /// String file format name, avro, orc or parquet
    file_format: FileFormat,
    /// Partition data tuple, schema based on the partition spec output using partition field ids for the struct field ids
    partition: Struct,
    /// Number of records in this file
    record_count: i64,
    /// Total file size in bytes
    file_size_in_bytes: i64,
    /// Map from column id to total size on disk
    column_sizes: Option<AvroMap<i64>>,
    /// Map from column id to number of values in the column (including null and NaN values)
    value_counts: Option<AvroMap<i64>>,
    /// Map from column id to number of null values
    null_value_counts: Option<AvroMap<i64>>,
    /// Map from column id to number of NaN values
    nan_value_counts: Option<AvroMap<i64>>,
    /// Map from column id to number of distinct values in the column.
    distinct_counts: Option<AvroMap<i64>>,
    /// Map from column id to lower bound in the column
    lower_bounds: Option<HashMap<i32, Value>>,
    /// Map from column id to upper bound in the column
    upper_bounds: Option<HashMap<i32, Value>>,
    /// Implementation specific key metadata for encryption
    #[builder(default)]
    key_metadata: Option<ByteBuf>,
    /// Split offsets for the data file.
    #[builder(default)]
    split_offsets: Option<Vec<i64>>,
    /// Field ids used to determine row equality in equality delete files.
    #[builder(default)]
    equality_ids: Option<Vec<i32>>,
    /// ID representing sort order for this file
    #[builder(default)]
    sort_order_id: Option<i32>,
    /// First row ID stored directly on this data file, if not inherited from its manifest.
    #[builder(default)]
    first_row_id: Option<i64>,
    /// V3 deletion-vector pointer: location of the data file the DV applies to.
    #[builder(default)]
    referenced_data_file: Option<String>,
    /// V3 deletion-vector pointer: byte offset of the DV blob inside the Puffin file.
    #[builder(default)]
    content_offset: Option<i64>,
    /// V3 deletion-vector pointer: length of the DV blob (compressed if applicable).
    #[builder(default)]
    content_size_in_bytes: Option<i64>,
}

impl DataFile {
    pub fn builder() -> DataFileBuilder {
        DataFileBuilder::default()
    }

    /// Promotes column bounds to a rewritten manifest's schema.
    ///
    /// Incompatible metrics are discarded because bounds are optional pruning metadata.
    pub fn promote_bounds_to_schema(&mut self, schema: &Schema) {
        for bounds in [&mut self.lower_bounds, &mut self.upper_bounds]
            .into_iter()
            .flatten()
        {
            bounds.retain(|field_id, value| {
                let Some(field_type) = field_type_by_id(schema.fields(), *field_id) else {
                    return true;
                };
                let source_type = value.datatype();
                if source_type == *field_type
                    || matches!(
                        (&*value, field_type),
                        (
                            Value::Decimal(decimal),
                            Type::Primitive(PrimitiveType::Decimal { scale, .. })
                        ) if decimal_scale(decimal) == *scale
                    )
                {
                    return true;
                }
                match value.clone().promote_iceberg(&source_type, field_type) {
                    Ok(promoted) => {
                        *value = promoted;
                        true
                    }
                    Err(_) => false,
                }
            });
        }
    }
}

fn field_type_by_id(fields: &StructType, field_id: i32) -> Option<&Type> {
    if let Ok(field_id) = usize::try_from(field_id) {
        if let Some(field) = fields.get(field_id) {
            return Some(&field.field_type);
        }
    }

    fields
        .iter()
        .find_map(|field| nested_type_by_id(&field.field_type, field_id))
}

fn nested_type_by_id(data_type: &Type, field_id: i32) -> Option<&Type> {
    match data_type {
        Type::Primitive(_) => None,
        Type::Struct(fields) => field_type_by_id(fields, field_id),
        Type::List(list) => {
            if list.element_id == field_id {
                Some(&list.element)
            } else {
                nested_type_by_id(&list.element, field_id)
            }
        }
        Type::Map(map) => {
            if map.key_id == field_id {
                Some(&map.key)
            } else if map.value_id == field_id {
                Some(&map.value)
            } else {
                nested_type_by_id(&map.key, field_id)
                    .or_else(|| nested_type_by_id(&map.value, field_id))
            }
        }
    }
}

impl DataFile {
    pub(crate) fn try_from_v3(
        value: DataFileV3,
        schema: &Schema,
        partition_spec: &PartitionSpec,
    ) -> Result<Self, Error> {
        Ok(DataFile {
            content: value.content,
            file_path: value.file_path,
            file_format: value.file_format,
            partition: value
                .partition
                .cast(schema.fields(), partition_spec.fields())?,
            record_count: value.record_count,
            file_size_in_bytes: value.file_size_in_bytes,
            column_sizes: value.column_sizes,
            value_counts: value.value_counts,
            null_value_counts: value.null_value_counts,
            nan_value_counts: value.nan_value_counts,
            distinct_counts: None,
            lower_bounds: value
                .lower_bounds
                .map(|map| map.into_value_map(schema.fields()))
                .transpose()?,
            upper_bounds: value
                .upper_bounds
                .map(|map| map.into_value_map(schema.fields()))
                .transpose()?,
            key_metadata: value.key_metadata,
            split_offsets: value.split_offsets,
            equality_ids: value.equality_ids,
            sort_order_id: value.sort_order_id,
            first_row_id: value.first_row_id,
            referenced_data_file: value.referenced_data_file,
            content_offset: value.content_offset,
            content_size_in_bytes: value.content_size_in_bytes,
        })
    }

    pub(crate) fn try_from_v2(
        value: DataFileV2,
        schema: &Schema,
        partition_spec: &PartitionSpec,
    ) -> Result<Self, Error> {
        Ok(DataFile {
            content: value.content,
            file_path: value.file_path,
            file_format: value.file_format,
            partition: value
                .partition
                .cast(schema.fields(), partition_spec.fields())?,
            record_count: value.record_count,
            file_size_in_bytes: value.file_size_in_bytes,
            column_sizes: value.column_sizes,
            value_counts: value.value_counts,
            null_value_counts: value.null_value_counts,
            nan_value_counts: value.nan_value_counts,
            distinct_counts: value.distinct_counts,
            lower_bounds: value
                .lower_bounds
                .map(|map| map.into_value_map(schema.fields()))
                .transpose()?,
            upper_bounds: value
                .upper_bounds
                .map(|map| map.into_value_map(schema.fields()))
                .transpose()?,
            key_metadata: value.key_metadata,
            split_offsets: value.split_offsets,
            equality_ids: value.equality_ids,
            sort_order_id: value.sort_order_id,
            first_row_id: None,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        })
    }

    pub(crate) fn try_from_v1(
        value: DataFileV1,
        schema: &Schema,
        partition_spec: &PartitionSpec,
    ) -> Result<Self, Error> {
        Ok(DataFile {
            content: Content::Data,
            file_path: value.file_path,
            file_format: value.file_format,
            partition: value
                .partition
                .cast(schema.fields(), partition_spec.fields())?,
            record_count: value.record_count,
            file_size_in_bytes: value.file_size_in_bytes,
            column_sizes: value.column_sizes,
            value_counts: value.value_counts,
            null_value_counts: value.null_value_counts,
            nan_value_counts: value.nan_value_counts,
            distinct_counts: value.distinct_counts,
            lower_bounds: value
                .lower_bounds
                .map(|map| map.into_value_map(schema.fields()))
                .transpose()?,
            upper_bounds: value
                .upper_bounds
                .map(|map| map.into_value_map(schema.fields()))
                .transpose()?,
            key_metadata: value.key_metadata,
            split_offsets: value.split_offsets,
            equality_ids: None,
            sort_order_id: value.sort_order_id,
            first_row_id: None,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        })
    }
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Clone)]
/// DataFile found in Manifest with the iceberg spec version 3.
pub struct DataFileV3 {
    ///Type of content in data file.
    pub content: Content,
    /// Full URI for the file with a FS scheme.
    pub file_path: String,
    /// String file format name, avro, orc or parquet
    pub file_format: FileFormat,
    /// Partition data tuple, schema based on the partition spec output using partition field ids for the struct field ids
    pub partition: Struct,
    /// Number of records in this file
    pub record_count: i64,
    /// Total file size in bytes
    pub file_size_in_bytes: i64,
    /// Map from column id to total size on disk
    pub column_sizes: Option<AvroMap<i64>>,
    /// Map from column id to number of values in the column (including null and NaN values)
    pub value_counts: Option<AvroMap<i64>>,
    /// Map from column id to number of null values
    pub null_value_counts: Option<AvroMap<i64>>,
    /// Map from column id to number of NaN values
    pub nan_value_counts: Option<AvroMap<i64>>,
    /// Map from column id to lower bound in the column
    pub lower_bounds: Option<AvroMap<ByteBuf>>,
    /// Map from column id to upper bound in the column
    pub upper_bounds: Option<AvroMap<ByteBuf>>,
    /// Implementation specific key metadata for encryption
    pub key_metadata: Option<ByteBuf>,
    /// Split offsets for the data file.
    pub split_offsets: Option<Vec<i64>>,
    /// Field ids used to determine row equality in equality delete files.
    pub equality_ids: Option<Vec<i32>>,
    /// ID representing sort order for this file
    pub sort_order_id: Option<i32>,
    /// First row ID stored directly on this data file.
    #[serde(default)]
    pub first_row_id: Option<i64>,
    /// Location of the data file the deletion vector applies to.
    #[serde(default)]
    pub referenced_data_file: Option<String>,
    /// Byte offset of the deletion-vector blob inside the Puffin file.
    #[serde(default)]
    pub content_offset: Option<i64>,
    /// Length of the deletion-vector blob (compressed if applicable).
    #[serde(default)]
    pub content_size_in_bytes: Option<i64>,
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Clone)]
/// DataFile found in Manifest.
pub struct DataFileV2 {
    ///Type of content in data file.
    pub content: Content,
    /// Full URI for the file with a FS scheme.
    pub file_path: String,
    /// String file format name, avro, orc or parquet
    pub file_format: FileFormat,
    /// Partition data tuple, schema based on the partition spec output using partition field ids for the struct field ids
    pub partition: Struct,
    /// Number of records in this file
    pub record_count: i64,
    /// Total file size in bytes
    pub file_size_in_bytes: i64,
    /// Map from column id to total size on disk
    pub column_sizes: Option<AvroMap<i64>>,
    /// Map from column id to number of values in the column (including null and NaN values)
    pub value_counts: Option<AvroMap<i64>>,
    /// Map from column id to number of null values
    pub null_value_counts: Option<AvroMap<i64>>,
    /// Map from column id to number of NaN values
    pub nan_value_counts: Option<AvroMap<i64>>,
    /// Map from column id to number of distinct values in the column.
    #[cfg_attr(not(feature = "distinct-counts"), serde(skip_serializing))]
    pub distinct_counts: Option<AvroMap<i64>>,
    /// Map from column id to lower bound in the column
    pub lower_bounds: Option<AvroMap<ByteBuf>>,
    /// Map from column id to upper bound in the column
    pub upper_bounds: Option<AvroMap<ByteBuf>>,
    /// Implementation specific key metadata for encryption
    pub key_metadata: Option<ByteBuf>,
    /// Split offsets for the data file.
    pub split_offsets: Option<Vec<i64>>,
    /// Field ids used to determine row equality in equality delete files.
    pub equality_ids: Option<Vec<i32>>,
    /// ID representing sort order for this file
    pub sort_order_id: Option<i32>,
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Clone)]
/// DataFile found in Manifest.
pub struct DataFileV1 {
    /// Full URI for the file with a FS scheme.
    pub file_path: String,
    /// String file format name, avro, orc or parquet
    pub file_format: FileFormat,
    /// Partition data tuple, schema based on the partition spec output using partition field ids for the struct field ids
    pub partition: Struct,
    /// Number of records in this file
    pub record_count: i64,
    /// Total file size in bytes
    pub file_size_in_bytes: i64,
    /// Block size
    pub block_size_in_bytes: i64,
    /// File ordinal
    pub file_ordinal: Option<i32>,
    /// Columns to sort
    #[serde(skip_serializing)]
    pub sort_columns: Option<Vec<i32>>,
    /// Map from column id to total size on disk
    pub column_sizes: Option<AvroMap<i64>>,
    /// Map from column id to number of values in the column (including null and NaN values)
    pub value_counts: Option<AvroMap<i64>>,
    /// Map from column id to number of null values
    pub null_value_counts: Option<AvroMap<i64>>,
    /// Map from column id to number of NaN values
    pub nan_value_counts: Option<AvroMap<i64>>,
    /// Map from column id to number of distinct values in the column.
    #[cfg_attr(not(feature = "distinct-counts"), serde(skip_serializing))]
    pub distinct_counts: Option<AvroMap<i64>>,
    /// Map from column id to lower bound in the column
    pub lower_bounds: Option<AvroMap<ByteBuf>>,
    /// Map from column id to upper bound in the column
    pub upper_bounds: Option<AvroMap<ByteBuf>>,
    /// Implementation specific key metadata for encryption
    pub key_metadata: Option<ByteBuf>,
    /// Split offsets for the data file.
    pub split_offsets: Option<Vec<i64>>,
    /// ID representing sort order for this file
    pub sort_order_id: Option<i32>,
}

impl From<DataFile> for DataFileV3 {
    fn from(value: DataFile) -> Self {
        DataFileV3 {
            content: value.content,
            file_path: value.file_path,
            file_format: value.file_format,
            partition: value.partition,
            record_count: value.record_count,
            file_size_in_bytes: value.file_size_in_bytes,
            column_sizes: value.column_sizes,
            value_counts: value.value_counts,
            null_value_counts: value.null_value_counts,
            nan_value_counts: value.nan_value_counts,
            lower_bounds: value.lower_bounds.map(Into::into),
            upper_bounds: value.upper_bounds.map(Into::into),
            key_metadata: value.key_metadata,
            split_offsets: value.split_offsets,
            equality_ids: value.equality_ids,
            sort_order_id: value.sort_order_id,
            first_row_id: value.first_row_id,
            referenced_data_file: value.referenced_data_file,
            content_offset: value.content_offset,
            content_size_in_bytes: value.content_size_in_bytes,
        }
    }
}

impl From<DataFile> for DataFileV2 {
    fn from(value: DataFile) -> Self {
        DataFileV2 {
            content: value.content,
            file_path: value.file_path,
            file_format: value.file_format,
            partition: value.partition,
            record_count: value.record_count,
            file_size_in_bytes: value.file_size_in_bytes,
            column_sizes: value.column_sizes,
            value_counts: value.value_counts,
            null_value_counts: value.null_value_counts,
            nan_value_counts: value.nan_value_counts,
            distinct_counts: value.distinct_counts,
            lower_bounds: value.lower_bounds.map(Into::into),
            upper_bounds: value.upper_bounds.map(Into::into),
            key_metadata: value.key_metadata,
            split_offsets: value.split_offsets,
            equality_ids: value.equality_ids,
            sort_order_id: value.sort_order_id,
        }
    }
}

impl From<DataFile> for DataFileV1 {
    fn from(value: DataFile) -> Self {
        DataFileV1 {
            file_path: value.file_path,
            file_format: value.file_format,
            partition: value.partition,
            record_count: value.record_count,
            file_size_in_bytes: value.file_size_in_bytes,
            column_sizes: value.column_sizes,
            value_counts: value.value_counts,
            null_value_counts: value.null_value_counts,
            nan_value_counts: value.nan_value_counts,
            distinct_counts: value.distinct_counts,
            lower_bounds: value.lower_bounds.map(Into::into),
            upper_bounds: value.upper_bounds.map(Into::into),
            key_metadata: value.key_metadata,
            split_offsets: value.split_offsets,
            sort_order_id: value.sort_order_id,
            block_size_in_bytes: 0,
            file_ordinal: None,
            sort_columns: None,
        }
    }
}

impl From<DataFileV1> for DataFileV2 {
    fn from(v1: DataFileV1) -> Self {
        DataFileV2 {
            content: Content::Data,
            file_path: v1.file_path,
            file_format: v1.file_format,
            partition: v1.partition,
            record_count: v1.record_count,
            file_size_in_bytes: v1.file_size_in_bytes,
            column_sizes: v1.column_sizes,
            value_counts: v1.value_counts,
            null_value_counts: v1.null_value_counts,
            nan_value_counts: v1.nan_value_counts,
            distinct_counts: v1.distinct_counts,
            lower_bounds: v1.lower_bounds,
            upper_bounds: v1.upper_bounds,
            key_metadata: v1.key_metadata,
            split_offsets: v1.split_offsets,
            equality_ids: None,
            sort_order_id: v1.sort_order_id,
        }
    }
}

/// Deprecated `distinct_counts` field of the v1/v2 data file schema. Other readers, like pyiceberg,
/// can't read manifests that have it.
#[cfg(feature = "distinct-counts")]
const DISTINCT_COUNTS_FIELD: &str = r#"                {
                    "name": "distinct_counts",
                    "type": [
                        "null",
                        {
                            "type": "array",
                            "logicalType": "map",
                            "items": {
                                "type": "record",
                                "name": "k123_v124",
                                "fields": [
                                    {
                                        "name": "key",
                                        "type": "int",
                                        "field-id": 123
                                    },
                                    {
                                        "name": "value",
                                        "type": "long",
                                        "field-id": 124
                                    }
                                ]
                            }
                        }
                    ],
                    "default": null,
                    "field-id": 111
                },"#;
#[cfg(not(feature = "distinct-counts"))]
const DISTINCT_COUNTS_FIELD: &str = "";

impl DataFileV1 {
    /// Get schema
    pub fn schema(partition_schema: &str) -> String {
        r#"{
            "type": "record",
            "name": "r2",
            "fields": [
                {
                    "name": "file_path",
                    "type": "string",
                    "field-id": 100
                },
                {
                    "name": "file_format",
                    "type": "string",
                    "field-id": 101
                },
                {
                    "name": "partition",
                    "type": "#
            .to_owned()
            + partition_schema
            + r#",
                    "field-id": 102
                },
                {
                    "name": "record_count",
                    "type": "long",
                    "field-id": 103
                },
                {
                    "name": "file_size_in_bytes",
                    "type": "long",
                    "field-id": 104
                },
                {
                    "name": "block_size_in_bytes",
                    "type": "long",
                    "field-id": 105
                },
                {
                    "name": "file_ordinal",
                    "type": [
                        "null",
                        "int"
                    ],
                    "default": null,
                    "field-id": 106
                },
                {
                    "name": "column_sizes",
                    "type": [
                        "null",
                        {
                            "type": "array",
                            "logicalType": "map",
                            "items": {
                                "type": "record",
                                "name": "k117_v118",
                                "fields": [
                                    {
                                        "name": "key",
                                        "type": "int",
                                        "field-id": 117
                                    },
                                    {
                                        "name": "value",
                                        "type": "long",
                                        "field-id": 118
                                    }
                                ]
                            }
                        }
                    ],
                    "default": null,
                    "field-id": 108
                },
                {
                    "name": "value_counts",
                    "type": [
                        "null",
                        {
                            "type": "array",
                            "logicalType": "map",
                            "items": {
                                "type": "record",
                                "name": "k119_v120",
                                "fields": [
                                    {
                                        "name": "key",
                                        "type": "int",
                                        "field-id": 119
                                    },
                                    {
                                        "name": "value",
                                        "type": "long",
                                        "field-id": 120
                                    }
                                ]
                            }
                        }
                    ],
                    "default": null,
                    "field-id": 109
                },
                {
                    "name": "null_value_counts",
                    "type": [
                        "null",
                        {
                            "type": "array",
                            "logicalType": "map",
                            "items": {
                                "type": "record",
                                "name": "k121_v122",
                                "fields": [
                                    {
                                        "name": "key",
                                        "type": "int",
                                        "field-id": 121
                                    },
                                    {
                                        "name": "value",
                                        "type": "long",
                                        "field-id": 122
                                    }
                                ]
                            }
                        }
                    ],
                    "default": null,
                    "field-id": 110
                },
                {
                    "name": "nan_value_counts",
                    "type": [
                        "null",
                        {
                            "type": "array",
                            "logicalType": "map",
                            "items": {
                                "type": "record",
                                "name": "k138_v139",
                                "fields": [
                                    {
                                        "name": "key",
                                        "type": "int",
                                        "field-id": 138
                                    },
                                    {
                                        "name": "value",
                                        "type": "long",
                                        "field-id": 139
                                    }
                                ]
                            }
                        }
                    ],
                    "default": null,
                    "field-id": 137
                },
"# + DISTINCT_COUNTS_FIELD
            + r#"                {
                    "name": "lower_bounds",
                    "type": [
                        "null",
                        {
                            "type": "array",
                            "logicalType": "map",
                            "items": {
                                "type": "record",
                                "name": "k126_v127",
                                "fields": [
                                    {
                                        "name": "key",
                                        "type": "int",
                                        "field-id": 126
                                    },
                                    {
                                        "name": "value",
                                        "type": "bytes",
                                        "field-id": 127
                                    }
                                ]
                            }
                        }
                    ],
                    "default": null,
                    "field-id": 125
                },
                {
                    "name": "upper_bounds",
                    "type": [
                        "null",
                        {
                            "type": "array",
                            "logicalType": "map",
                            "items": {
                                "type": "record",
                                "name": "k129_v130",
                                "fields": [
                                    {
                                        "name": "key",
                                        "type": "int",
                                        "field-id": 129
                                    },
                                    {
                                        "name": "value",
                                        "type": "bytes",
                                        "field-id": 130
                                    }
                                ]
                            }
                        }
                    ],
                    "default": null,
                    "field-id": 128
                },
                {
                    "name": "key_metadata",
                    "type": [
                        "null",
                        "bytes"
                    ],
                    "default": null,
                    "field-id": 131
                },
                {
                    "name": "split_offsets",
                    "type": [
                        "null",
                        {
                            "type": "array",
                            "items": "long",
                            "element-id": 133
                        }
                    ],
                    "default": null,
                    "field-id": 132
                },
                {
                    "name": "sort_order_id",
                    "type": [
                        "null",
                        "int"
                    ],
                    "default": null,
                    "field-id": 140
                }
            ]
        }"#
    }
}

impl DataFileV3 {
    /// Get schema for the V3 data file Avro encoding.
    ///
    /// V3 drops V2's `distinct_counts` (field-id 111) and adds three optional
    /// deletion-vector pointer fields: `referenced_data_file` (143),
    /// `content_offset` (144), `content_size_in_bytes` (145).
    pub fn schema(partition_schema: &str) -> String {
        r#"{
            "type": "record",
            "name": "r2",
            "fields": [
                {
                    "name": "content",
                    "type": "int",
                    "field-id": 134
                },
                {
                    "name": "file_path",
                    "type": "string",
                    "field-id": 100
                },
                {
                    "name": "file_format",
                    "type": "string",
                    "field-id": 101
                },
                {
                    "name": "partition",
                    "type": "#
            .to_owned()
            + partition_schema
            + r#",
                    "field-id": 102
                },
                {
                    "name": "record_count",
                    "type": "long",
                    "field-id": 103
                },
                {
                    "name": "file_size_in_bytes",
                    "type": "long",
                    "field-id": 104
                },
                {
                    "name": "column_sizes",
                    "type": [
                        "null",
                        {
                            "type": "array",
                            "logicalType": "map",
                            "items": {
                                "type": "record",
                                "name": "k117_v118",
                                "fields": [
                                    {
                                        "name": "key",
                                        "type": "int",
                                        "field-id": 117
                                    },
                                    {
                                        "name": "value",
                                        "type": "long",
                                        "field-id": 118
                                    }
                                ]
                            }
                        }
                    ],
                    "default": null,
                    "field-id": 108
                },
                {
                    "name": "value_counts",
                    "type": [
                        "null",
                        {
                            "type": "array",
                            "logicalType": "map",
                            "items": {
                                "type": "record",
                                "name": "k119_v120",
                                "fields": [
                                    {
                                        "name": "key",
                                        "type": "int",
                                        "field-id": 119
                                    },
                                    {
                                        "name": "value",
                                        "type": "long",
                                        "field-id": 120
                                    }
                                ]
                            }
                        }
                    ],
                    "default": null,
                    "field-id": 109
                },
                {
                    "name": "null_value_counts",
                    "type": [
                        "null",
                        {
                            "type": "array",
                            "logicalType": "map",
                            "items": {
                                "type": "record",
                                "name": "k121_v122",
                                "fields": [
                                    {
                                        "name": "key",
                                        "type": "int",
                                        "field-id": 121
                                    },
                                    {
                                        "name": "value",
                                        "type": "long",
                                        "field-id": 122
                                    }
                                ]
                            }
                        }
                    ],
                    "default": null,
                    "field-id": 110
                },
                {
                    "name": "nan_value_counts",
                    "type": [
                        "null",
                        {
                            "type": "array",
                            "logicalType": "map",
                            "items": {
                                "type": "record",
                                "name": "k138_v139",
                                "fields": [
                                    {
                                        "name": "key",
                                        "type": "int",
                                        "field-id": 138
                                    },
                                    {
                                        "name": "value",
                                        "type": "long",
                                        "field-id": 139
                                    }
                                ]
                            }
                        }
                    ],
                    "default": null,
                    "field-id": 137
                },
                {
                    "name": "lower_bounds",
                    "type": [
                        "null",
                        {
                            "type": "array",
                            "logicalType": "map",
                            "items": {
                                "type": "record",
                                "name": "k126_v127",
                                "fields": [
                                    {
                                        "name": "key",
                                        "type": "int",
                                        "field-id": 126
                                    },
                                    {
                                        "name": "value",
                                        "type": "bytes",
                                        "field-id": 127
                                    }
                                ]
                            }
                        }
                    ],
                    "default": null,
                    "field-id": 125
                },
                {
                    "name": "upper_bounds",
                    "type": [
                        "null",
                        {
                            "type": "array",
                            "logicalType": "map",
                            "items": {
                                "type": "record",
                                "name": "k129_v130",
                                "fields": [
                                    {
                                        "name": "key",
                                        "type": "int",
                                        "field-id": 129
                                    },
                                    {
                                        "name": "value",
                                        "type": "bytes",
                                        "field-id": 130
                                    }
                                ]
                            }
                        }
                    ],
                    "default": null,
                    "field-id": 128
                },
                {
                    "name": "key_metadata",
                    "type": [
                        "null",
                        "bytes"
                    ],
                    "default": null,
                    "field-id": 131
                },
                {
                    "name": "split_offsets",
                    "type": [
                        "null",
                        {
                            "type": "array",
                            "items": "long",
                            "element-id": 133
                        }
                    ],
                    "default": null,
                    "field-id": 132
                },
                {
                    "name": "equality_ids",
                    "type": [
                        "null",
                        {
                            "type": "array",
                            "items": "int",
                            "element-id": 136
                        }
                    ],
                    "default": null,
                    "field-id": 135
                },
                {
                    "name": "sort_order_id",
                    "type": [
                        "null",
                        "int"
                    ],
                    "default": null,
                    "field-id": 140
                },
                {
                    "name": "first_row_id",
                    "type": [
                        "null",
                        "long"
                    ],
                    "default": null,
                    "field-id": 142
                },
                {
                    "name": "referenced_data_file",
                    "type": [
                        "null",
                        "string"
                    ],
                    "default": null,
                    "field-id": 143
                },
                {
                    "name": "content_offset",
                    "type": [
                        "null",
                        "long"
                    ],
                    "default": null,
                    "field-id": 144
                },
                {
                    "name": "content_size_in_bytes",
                    "type": [
                        "null",
                        "long"
                    ],
                    "default": null,
                    "field-id": 145
                }
            ]
        }"#
    }
}

impl DataFileV2 {
    /// Get schema
    pub fn schema(partition_schema: &str) -> String {
        r#"{
            "type": "record",
            "name": "r2",
            "fields": [
                {
                    "name": "content",
                    "type": "int",
                    "field-id": 134
                },
                {
                    "name": "file_path",
                    "type": "string",
                    "field-id": 100
                },
                {
                    "name": "file_format",
                    "type": "string",
                    "field-id": 101
                },
                {
                    "name": "partition",
                    "type": "#
            .to_owned()
            + partition_schema
            + r#",
                    "field-id": 102
                },
                {
                    "name": "record_count",
                    "type": "long",
                    "field-id": 103
                },
                {
                    "name": "file_size_in_bytes",
                    "type": "long",
                    "field-id": 104
                },
                {
                    "name": "column_sizes",
                    "type": [
                        "null",
                        {
                            "type": "array",
                            "logicalType": "map",
                            "items": {
                                "type": "record",
                                "name": "k117_v118",
                                "fields": [
                                    {
                                        "name": "key",
                                        "type": "int",
                                        "field-id": 117
                                    },
                                    {
                                        "name": "value",
                                        "type": "long",
                                        "field-id": 118
                                    }
                                ]
                            }
                        }
                    ],
                    "default": null,
                    "field-id": 108
                },
                {
                    "name": "value_counts",
                    "type": [
                        "null",
                        {
                            "type": "array",
                            "logicalType": "map",
                            "items": {
                                "type": "record",
                                "name": "k119_v120",
                                "fields": [
                                    {
                                        "name": "key",
                                        "type": "int",
                                        "field-id": 119
                                    },
                                    {
                                        "name": "value",
                                        "type": "long",
                                        "field-id": 120
                                    }
                                ]
                            }
                        }
                    ],
                    "default": null,
                    "field-id": 109
                },
                {
                    "name": "null_value_counts",
                    "type": [
                        "null",
                        {
                            "type": "array",
                            "logicalType": "map",
                            "items": {
                                "type": "record",
                                "name": "k121_v122",
                                "fields": [
                                    {
                                        "name": "key",
                                        "type": "int",
                                        "field-id": 121
                                    },
                                    {
                                        "name": "value",
                                        "type": "long",
                                        "field-id": 122
                                    }
                                ]
                            }
                        }
                    ],
                    "default": null,
                    "field-id": 110
                },
                {
                    "name": "nan_value_counts",
                    "type": [
                        "null",
                        {
                            "type": "array",
                            "logicalType": "map",
                            "items": {
                                "type": "record",
                                "name": "k138_v139",
                                "fields": [
                                    {
                                        "name": "key",
                                        "type": "int",
                                        "field-id": 138
                                    },
                                    {
                                        "name": "value",
                                        "type": "long",
                                        "field-id": 139
                                    }
                                ]
                            }
                        }
                    ],
                    "default": null,
                    "field-id": 137
                },
"# + DISTINCT_COUNTS_FIELD
            + r#"                {
                    "name": "lower_bounds",
                    "type": [
                        "null",
                        {
                            "type": "array",
                            "logicalType": "map",
                            "items": {
                                "type": "record",
                                "name": "k126_v127",
                                "fields": [
                                    {
                                        "name": "key",
                                        "type": "int",
                                        "field-id": 126
                                    },
                                    {
                                        "name": "value",
                                        "type": "bytes",
                                        "field-id": 127
                                    }
                                ]
                            }
                        }
                    ],
                    "default": null,
                    "field-id": 125
                },
                {
                    "name": "upper_bounds",
                    "type": [
                        "null",
                        {
                            "type": "array",
                            "logicalType": "map",
                            "items": {
                                "type": "record",
                                "name": "k129_v130",
                                "fields": [
                                    {
                                        "name": "key",
                                        "type": "int",
                                        "field-id": 129
                                    },
                                    {
                                        "name": "value",
                                        "type": "bytes",
                                        "field-id": 130
                                    }
                                ]
                            }
                        }
                    ],
                    "default": null,
                    "field-id": 128
                },
                {
                    "name": "key_metadata",
                    "type": [
                        "null",
                        "bytes"
                    ],
                    "default": null,
                    "field-id": 131
                },
                {
                    "name": "split_offsets",
                    "type": [
                        "null",
                        {
                            "type": "array",
                            "items": "long",
                            "element-id": 133
                        }
                    ],
                    "default": null,
                    "field-id": 132
                },
                {
                    "name": "equality_ids",
                    "type": [
                        "null",
                        {
                            "type": "array",
                            "items": "int",
                            "element-id": 136
                        }
                    ],
                    "default": null,
                    "field-id": 135
                },
                {
                    "name": "sort_order_id",
                    "type": [
                        "null",
                        "int"
                    ],
                    "default": null,
                    "field-id": 140
                }
            ]
        }"#
    }
}

#[cfg(test)]
mod tests {
    use crate::spec::{
        decimal::decimal_from_i128_with_scale,
        partition::{PartitionField, Transform},
        table_metadata::TableMetadataBuilder,
        types::{PrimitiveType, StructField, Type},
        values::{Struct, Value},
    };

    use super::*;
    use apache_avro::{self, types::Value as AvroValue};

    #[test]
    fn test_file_format_case_insensitive() {
        for s in ["PARQUET", "Parquet", "parquet"] {
            let f: FileFormat = serde_json::from_str(&format!("\"{s}\"")).unwrap();
            assert_eq!(f, FileFormat::Parquet);
        }
        let f: FileFormat = serde_json::from_str("\"avro\"").unwrap();
        assert_eq!(f, FileFormat::Avro);
        assert!(serde_json::from_str::<FileFormat>("\"csv\"").is_err());
    }

    const LONG: Type = Type::Primitive(PrimitiveType::Long);
    const DOUBLE: Type = Type::Primitive(PrimitiveType::Double);
    const TIMESTAMP: Type = Type::Primitive(PrimitiveType::Timestamp);

    #[test]
    fn decode_bound_widens_int_written_before_long_promotion() {
        // A negative value also exercises sign extension, which a plain zero-pad would get wrong.
        let decoded = decode_bound(&(-42_i32).to_le_bytes(), &LONG).unwrap();
        assert_eq!(decoded, Value::LongInt(-42));
    }

    #[test]
    fn decode_bound_reads_full_width_long() {
        let decoded = decode_bound(&1_234_567_890_123_i64.to_le_bytes(), &LONG).unwrap();
        assert_eq!(decoded, Value::LongInt(1_234_567_890_123));
    }

    #[test]
    fn decode_bound_widens_float_written_before_double_promotion() {
        let decoded = decode_bound(&2.5_f32.to_le_bytes(), &DOUBLE).unwrap();
        assert_eq!(decoded, Value::Double(ordered_float::OrderedFloat(2.5_f64)));
    }

    #[test]
    fn decode_bound_reads_full_width_double() {
        let decoded = decode_bound(&2.5_f64.to_le_bytes(), &DOUBLE).unwrap();
        assert_eq!(decoded, Value::Double(ordered_float::OrderedFloat(2.5_f64)));
    }

    #[test]
    fn decode_bound_promotes_date_written_before_timestamp_promotion() {
        // 4-byte date is upscaled to microseconds: 3 days * 86_400_000_000 us/day.
        let decoded = decode_bound(&3_i32.to_le_bytes(), &TIMESTAMP).unwrap();
        assert_eq!(decoded, Value::Timestamp(259_200_000_000));
    }

    #[test]
    fn decode_bound_decodes_decimal_at_minimal_width() {
        let data_type = Type::Primitive(PrimitiveType::Decimal {
            precision: 9,
            scale: 2,
        });
        // 1500 unscaled fits in two big-endian bytes.
        let decoded = decode_bound(&[0x05, 0xDC], &data_type).unwrap();
        assert_eq!(
            decoded,
            Value::Decimal(decimal_from_i128_with_scale(1500, 2).unwrap())
        );
    }

    #[test]
    fn decode_bound_rejects_malformed_length() {
        assert!(decode_bound(&[0, 1, 2], &LONG).is_err());
    }

    #[test]
    fn numeric_bounds_decode_against_manifest_schema() {
        let old_schema = StructType::new(vec![
            StructField::new(1, "id", false, Type::Primitive(PrimitiveType::Int), None),
            StructField::new(
                2,
                "score",
                false,
                Type::Primitive(PrimitiveType::Float),
                None,
            ),
        ]);
        let promoted_schema = StructType::new(vec![
            StructField::new(1, "id", false, Type::Primitive(PrimitiveType::Long), None),
            StructField::new(
                2,
                "score",
                false,
                Type::Primitive(PrimitiveType::Double),
                None,
            ),
        ]);
        let bounds: AvroMap<ByteBuf> = HashMap::from([
            (1, Value::Int(-42)),
            (2, Value::Float(ordered_float::OrderedFloat(1.25))),
        ])
        .into();
        assert_eq!(bounds.0[&1].len(), 4);
        assert_eq!(bounds.0[&2].len(), 4);

        let old = bounds.clone().into_value_map(&old_schema).unwrap();
        assert_eq!(old.get(&1), Some(&Value::Int(-42)));
        assert_eq!(
            old.get(&2),
            Some(&Value::Float(ordered_float::OrderedFloat(1.25)))
        );
        let round_trip: AvroMap<ByteBuf> = old.into();
        assert_eq!(round_trip.0, bounds.0);

        let promoted = bounds.into_value_map(&promoted_schema).unwrap();
        assert_eq!(promoted.get(&1), Some(&Value::LongInt(-42)));
        assert_eq!(
            promoted.get(&2),
            Some(&Value::Double(ordered_float::OrderedFloat(1.25)))
        );
    }

    #[test]
    fn numeric_bounds_reject_unknown_width_and_skip_unknown_fields() {
        let schema = StructType::new(vec![StructField::new(
            1,
            "id",
            false,
            Type::Primitive(PrimitiveType::Long),
            None,
        )]);
        let bounds = AvroMap(HashMap::from([
            (1, ByteBuf::from((-7_i32).to_le_bytes())),
            (999, ByteBuf::from([0_u8, 1_u8, 2_u8])),
        ]));
        let decoded = bounds.into_value_map(&schema).unwrap();
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded.get(&1), Some(&Value::LongInt(-7)));
        assert!(decode_bound(&[0, 1, 2], &Type::Primitive(PrimitiveType::Long)).is_err());
        assert!(decode_bound(&[0, 1, 2], &Type::Primitive(PrimitiveType::Double)).is_err());
        assert!(decode_bound(&[0, 1, 2], &Type::Primitive(PrimitiveType::Timestamp)).is_err());
    }

    #[test]
    fn date_bound_promotes_to_microsecond_timestamp() {
        let days = 19_000_i32;
        assert_eq!(
            decode_bound(
                &days.to_le_bytes(),
                &Type::Primitive(PrimitiveType::Timestamp)
            )
            .unwrap(),
            Value::Timestamp(i64::from(days) * 86_400_000_000)
        );
        assert!(decode_bound(
            &i32::MAX.to_le_bytes(),
            &Type::Primitive(PrimitiveType::Timestamp),
        )
        .is_err());
    }

    fn row_id_entry(
        status: Status,
        content: Content,
        record_count: i64,
        first_row_id: Option<i64>,
    ) -> ManifestEntry {
        ManifestEntry {
            format_version: FormatVersion::V3,
            status,
            snapshot_id: Some(1),
            sequence_number: Some(1),
            data_file: DataFile {
                content,
                file_path: "/data.parquet".to_string(),
                file_format: FileFormat::Parquet,
                partition: Struct::from_iter(Vec::<(String, Option<Value>)>::new()),
                record_count,
                file_size_in_bytes: 1,
                column_sizes: None,
                value_counts: None,
                null_value_counts: None,
                nan_value_counts: None,
                distinct_counts: None,
                lower_bounds: None,
                upper_bounds: None,
                key_metadata: None,
                split_offsets: None,
                equality_ids: None,
                sort_order_id: None,
                first_row_id,
                referenced_data_file: None,
                content_offset: None,
                content_size_in_bytes: None,
            },
        }
    }

    #[test]
    fn first_row_id_inheritance_assigns_live_null_data_files_in_manifest_order() {
        let mut entries = [
            row_id_entry(Status::Added, Content::Data, 3, None),
            row_id_entry(Status::Existing, Content::Data, 2, Some(100)),
            row_id_entry(Status::Deleted, Content::Data, 7, None),
            row_id_entry(Status::Added, Content::PositionDeletes, 5, None),
            row_id_entry(Status::Existing, Content::Data, 4, None),
        ];
        let mut inheritance = FirstRowIdInheritance::for_committed_manifest(Some(10));

        for entry in &mut entries {
            inheritance.apply(entry).unwrap();
        }

        assert_eq!(*entries[0].data_file().first_row_id(), Some(10));
        assert_eq!(*entries[1].data_file().first_row_id(), Some(100));
        assert_eq!(*entries[2].data_file().first_row_id(), None);
        assert_eq!(*entries[3].data_file().first_row_id(), None);
        assert_eq!(*entries[4].data_file().first_row_id(), Some(13));
    }

    #[test]
    fn first_row_id_inheritance_clears_committed_pre_upgrade_ids() {
        let mut entry = row_id_entry(Status::Existing, Content::Data, 3, Some(100));
        FirstRowIdInheritance::for_committed_manifest(None)
            .apply(&mut entry)
            .unwrap();
        assert_eq!(*entry.data_file().first_row_id(), None);
    }

    #[test]
    fn first_row_id_inheritance_preserves_uncommitted_ids() {
        let mut explicit = row_id_entry(Status::Existing, Content::Data, 3, Some(100));
        let mut inherited = row_id_entry(Status::Added, Content::Data, 4, None);
        let mut inheritance = FirstRowIdInheritance::for_uncommitted_manifest(None);

        inheritance.apply(&mut explicit).unwrap();
        inheritance.apply(&mut inherited).unwrap();

        assert_eq!(*explicit.data_file().first_row_id(), Some(100));
        assert_eq!(*inherited.data_file().first_row_id(), None);
    }

    #[test]
    fn first_row_id_inheritance_rejects_counter_overflow() {
        let mut entry = row_id_entry(Status::Added, Content::Data, 2, None);
        let error = FirstRowIdInheritance::for_committed_manifest(Some(i64::MAX))
            .apply(&mut entry)
            .unwrap_err();
        assert!(matches!(error, Error::InvalidFormat(_)));
        assert_eq!(*entry.data_file().first_row_id(), None);
    }

    #[test]
    fn data_file_v3_reads_schema_written_before_row_lineage_fields() {
        let partition_schema = partition_value_schema(&[]).unwrap();
        let mut schema_json: serde_json::Value =
            serde_json::from_str(&DataFileV3::schema(&partition_schema)).unwrap();
        let fields = schema_json
            .get_mut("fields")
            .and_then(serde_json::Value::as_array_mut)
            .unwrap();
        fields.retain(|field| {
            !matches!(
                field.get("name").and_then(serde_json::Value::as_str),
                Some(
                    "first_row_id"
                        | "referenced_data_file"
                        | "content_offset"
                        | "content_size_in_bytes"
                )
            )
        });
        let old_schema =
            AvroSchema::parse_str(&serde_json::to_string(&schema_json).unwrap()).unwrap();

        let data_file: DataFileV3 = row_id_entry(Status::Added, Content::Data, 3, None)
            .data_file
            .into();
        let mut value = apache_avro::to_value(data_file).unwrap();
        let AvroValue::Record(fields) = &mut value else {
            panic!("data file must serialize as an Avro record");
        };
        fields.retain(|(name, _)| {
            !matches!(
                name.as_str(),
                "first_row_id"
                    | "referenced_data_file"
                    | "content_offset"
                    | "content_size_in_bytes"
            )
        });

        let mut writer = apache_avro::Writer::new(&old_schema, Vec::new());
        writer.append(value).unwrap();
        let encoded = writer.into_inner().unwrap();
        let value = apache_avro::Reader::new(&encoded[..])
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let restored = apache_avro::from_value::<DataFileV3>(&value).unwrap();

        assert_eq!(restored.first_row_id, None);
        assert_eq!(restored.referenced_data_file, None);
        assert_eq!(restored.content_offset, None);
        assert_eq!(restored.content_size_in_bytes, None);
    }

    #[test]
    fn manifest_entry() {
        let table_metadata = TableMetadataBuilder::default()
            .location("/")
            .current_schema_id(0)
            .schemas(HashMap::from_iter(vec![(
                0,
                Schema::builder()
                    .with_struct_field(StructField {
                        id: 0,
                        name: "date".to_string(),
                        required: true,
                        field_type: Type::Primitive(PrimitiveType::Date),
                        doc: None,
                        initial_default: None,
                        write_default: None,
                    })
                    .build()
                    .unwrap(),
            )]))
            .default_spec_id(0)
            .partition_specs(HashMap::from_iter(vec![(
                0,
                PartitionSpec::builder()
                    .with_partition_field(PartitionField::new(0, 1000, "day", Transform::Day))
                    .build()
                    .unwrap(),
            )]))
            .build()
            .unwrap();

        let manifest_entry = ManifestEntry {
            format_version: FormatVersion::V2,
            status: Status::Added,
            snapshot_id: Some(638933773299822130),
            sequence_number: Some(1),
            data_file: DataFile {
                content: Content::Data,
                file_path: "/".to_string(),
                file_format: FileFormat::Parquet,
                partition: Struct::from_iter(vec![("day".to_owned(), Some(Value::Int(1)))]),
                record_count: 4,
                file_size_in_bytes: 1200,
                column_sizes: None,
                value_counts: None,
                null_value_counts: None,
                nan_value_counts: None,
                distinct_counts: None,
                lower_bounds: Some(HashMap::from_iter(vec![(0, Value::Date(0))])),
                upper_bounds: None,
                key_metadata: None,
                split_offsets: None,
                equality_ids: None,
                sort_order_id: None,
                first_row_id: None,
                referenced_data_file: None,
                content_offset: None,
                content_size_in_bytes: None,
            },
        };

        let partition_schema =
            partition_value_schema(&table_metadata.current_partition_fields().unwrap()).unwrap();

        let schema = ManifestEntry::schema(&partition_schema, &FormatVersion::V2).unwrap();

        // TODO: make this a correct partition spec
        let partition_spec = r#"[{
            "source-id": 4,
            "field-id": 1000,
            "name": "date",
            "transform": "day"
          }]"#;
        let partition_spec_id = "0";
        // TODO: make this a correct schema
        let table_schema = r#"{"schema": "0"}"#;
        let table_schema_id = "1";
        let format_version = FormatVersion::V1;
        let content = "DATA";

        let meta: std::collections::HashMap<String, apache_avro::types::Value> =
            std::collections::HashMap::from_iter(vec![
                ("schema".to_string(), AvroValue::Bytes(table_schema.into())),
                (
                    "schema-id".to_string(),
                    AvroValue::Bytes(table_schema_id.into()),
                ),
                (
                    "partition-spec".to_string(),
                    AvroValue::Bytes(partition_spec.into()),
                ),
                (
                    "partition-spec-id".to_string(),
                    AvroValue::Bytes(partition_spec_id.into()),
                ),
                (
                    "format-version".to_string(),
                    AvroValue::Bytes(vec![u8::from(format_version)]),
                ),
                ("content".to_string(), AvroValue::Bytes(content.into())),
            ]);
        let mut writer = apache_avro::Writer::builder()
            .schema(&schema)
            .writer(vec![])
            .user_metadata(meta)
            .build();
        writer.append_ser(manifest_entry.clone()).unwrap();

        let encoded = writer.into_inner().unwrap();

        let reader = apache_avro::Reader::new(&encoded[..]).unwrap();

        for value in reader {
            let entry = apache_avro::from_value::<ManifestEntryV2>(&value.unwrap()).unwrap();
            assert_eq!(
                manifest_entry,
                ManifestEntry::try_from_v2(
                    entry,
                    table_metadata.current_schema().unwrap(),
                    table_metadata.default_partition_spec().unwrap()
                )
                .unwrap()
            )
        }
    }

    #[test]
    fn manifest_entry_v3() {
        let table_metadata = TableMetadataBuilder::default()
            .format_version(FormatVersion::V3)
            .location("/")
            .current_schema_id(0)
            .schemas(HashMap::from_iter(vec![(
                0,
                Schema::builder()
                    .with_struct_field(StructField {
                        id: 0,
                        name: "date".to_string(),
                        required: true,
                        field_type: Type::Primitive(PrimitiveType::Date),
                        doc: None,
                        initial_default: None,
                        write_default: None,
                    })
                    .build()
                    .unwrap(),
            )]))
            .default_spec_id(0)
            .partition_specs(HashMap::from_iter(vec![(
                0,
                PartitionSpec::builder()
                    .with_partition_field(PartitionField::new(0, 1000, "day", Transform::Day))
                    .build()
                    .unwrap(),
            )]))
            .build()
            .unwrap();

        let manifest_entry = ManifestEntry {
            format_version: FormatVersion::V3,
            status: Status::Added,
            snapshot_id: Some(638933773299822130),
            sequence_number: Some(1),
            data_file: DataFile {
                content: Content::Data,
                file_path: "/".to_string(),
                file_format: FileFormat::Parquet,
                partition: Struct::from_iter(vec![("day".to_owned(), Some(Value::Int(1)))]),
                record_count: 4,
                file_size_in_bytes: 1200,
                column_sizes: None,
                value_counts: None,
                null_value_counts: None,
                nan_value_counts: None,
                distinct_counts: None,
                lower_bounds: Some(HashMap::from_iter(vec![(0, Value::Date(0))])),
                upper_bounds: None,
                key_metadata: None,
                split_offsets: None,
                equality_ids: None,
                sort_order_id: None,
                first_row_id: Some(0),
                referenced_data_file: None,
                content_offset: None,
                content_size_in_bytes: None,
            },
        };

        let partition_schema =
            partition_value_schema(&table_metadata.current_partition_fields().unwrap()).unwrap();

        let schema = ManifestEntry::schema(&partition_schema, &FormatVersion::V3).unwrap();

        let partition_spec = r#"[{
            "source-id": 4,
            "field-id": 1000,
            "name": "date",
            "transform": "day"
          }]"#;
        let partition_spec_id = "0";
        let table_schema = r#"{"schema": "0"}"#;
        let table_schema_id = "1";
        let format_version = FormatVersion::V3;
        let content = "DATA";

        let meta: std::collections::HashMap<String, apache_avro::types::Value> =
            std::collections::HashMap::from_iter(vec![
                ("schema".to_string(), AvroValue::Bytes(table_schema.into())),
                (
                    "schema-id".to_string(),
                    AvroValue::Bytes(table_schema_id.into()),
                ),
                (
                    "partition-spec".to_string(),
                    AvroValue::Bytes(partition_spec.into()),
                ),
                (
                    "partition-spec-id".to_string(),
                    AvroValue::Bytes(partition_spec_id.into()),
                ),
                (
                    "format-version".to_string(),
                    AvroValue::Bytes(vec![u8::from(format_version)]),
                ),
                ("content".to_string(), AvroValue::Bytes(content.into())),
            ]);
        let mut writer = apache_avro::Writer::builder()
            .schema(&schema)
            .writer(vec![])
            .user_metadata(meta)
            .build();
        writer.append_ser(manifest_entry.clone()).unwrap();

        let encoded = writer.into_inner().unwrap();

        let reader = apache_avro::Reader::new(&encoded[..]).unwrap();

        for value in reader {
            let entry = apache_avro::from_value::<ManifestEntryV3>(&value.unwrap()).unwrap();
            assert_eq!(
                manifest_entry,
                ManifestEntry::try_from_v3(
                    entry,
                    table_metadata.current_schema().unwrap(),
                    table_metadata.default_partition_spec().unwrap()
                )
                .unwrap()
            )
        }
    }

    #[test]
    fn manifest_entry_v3_with_deletion_vector_pointer() {
        let table_metadata = TableMetadataBuilder::default()
            .format_version(FormatVersion::V3)
            .location("/")
            .current_schema_id(0)
            .schemas(HashMap::from_iter(vec![(
                0,
                Schema::builder()
                    .with_struct_field(StructField {
                        id: 0,
                        name: "date".to_string(),
                        required: true,
                        field_type: Type::Primitive(PrimitiveType::Date),
                        doc: None,
                        initial_default: None,
                        write_default: None,
                    })
                    .build()
                    .unwrap(),
            )]))
            .default_spec_id(0)
            .partition_specs(HashMap::from_iter(vec![(
                0,
                PartitionSpec::builder()
                    .with_partition_field(PartitionField::new(0, 1000, "day", Transform::Day))
                    .build()
                    .unwrap(),
            )]))
            .build()
            .unwrap();

        let manifest_entry = ManifestEntry {
            format_version: FormatVersion::V3,
            status: Status::Added,
            snapshot_id: Some(638933773299822130),
            sequence_number: Some(1),
            data_file: DataFile {
                content: Content::PositionDeletes,
                file_path: "s3://bucket/dv/uuid.puffin".to_string(),
                file_format: FileFormat::Parquet,
                partition: Struct::from_iter(vec![("day".to_owned(), Some(Value::Int(1)))]),
                record_count: 4,
                file_size_in_bytes: 1200,
                column_sizes: None,
                value_counts: None,
                null_value_counts: None,
                nan_value_counts: None,
                distinct_counts: None,
                lower_bounds: None,
                upper_bounds: None,
                key_metadata: None,
                split_offsets: None,
                equality_ids: None,
                sort_order_id: None,
                first_row_id: None,
                referenced_data_file: Some("s3://bucket/data/file-0001.parquet".to_string()),
                content_offset: Some(64),
                content_size_in_bytes: Some(512),
            },
        };

        let partition_schema =
            partition_value_schema(&table_metadata.current_partition_fields().unwrap()).unwrap();
        let schema = ManifestEntry::schema(&partition_schema, &FormatVersion::V3).unwrap();

        let mut writer = apache_avro::Writer::new(&schema, vec![]);
        writer.append_ser(manifest_entry.clone()).unwrap();
        let encoded = writer.into_inner().unwrap();

        let reader = apache_avro::Reader::new(&encoded[..]).unwrap();
        let mut entries = 0;
        for value in reader {
            let entry = apache_avro::from_value::<ManifestEntryV3>(&value.unwrap()).unwrap();
            let parsed = ManifestEntry::try_from_v3(
                entry,
                table_metadata.current_schema().unwrap(),
                table_metadata.default_partition_spec().unwrap(),
            )
            .unwrap();
            assert_eq!(parsed, manifest_entry);
            assert_eq!(
                parsed.data_file().referenced_data_file().as_deref(),
                Some("s3://bucket/data/file-0001.parquet")
            );
            assert_eq!(*parsed.data_file().content_offset(), Some(64));
            assert_eq!(*parsed.data_file().content_size_in_bytes(), Some(512));
            entries += 1;
        }
        assert_eq!(entries, 1);
    }

    #[test]
    fn test_read_manifest_entry() {
        let table_metadata = TableMetadataBuilder::default()
            .location("/")
            .current_schema_id(0)
            .schemas(HashMap::from_iter(vec![(
                0,
                Schema::builder()
                    .with_struct_field(StructField {
                        id: 0,
                        name: "date".to_string(),
                        required: true,
                        field_type: Type::Primitive(PrimitiveType::Date),
                        doc: None,
                        initial_default: None,
                        write_default: None,
                    })
                    .build()
                    .unwrap(),
            )]))
            .default_spec_id(0)
            .partition_specs(HashMap::from_iter(vec![(
                0,
                PartitionSpec::builder()
                    .with_partition_field(PartitionField::new(0, 1000, "day", Transform::Day))
                    .build()
                    .unwrap(),
            )]))
            .build()
            .unwrap();

        let manifest_entry = ManifestEntry {
            format_version: FormatVersion::V2,
            status: Status::Added,
            snapshot_id: Some(638933773299822130),
            sequence_number: Some(1),
            data_file: DataFile {
                content: Content::Data,
                file_path: "/".to_string(),
                file_format: FileFormat::Parquet,
                partition: Struct::from_iter(vec![("day".to_owned(), Some(Value::Int(1)))]),
                record_count: 4,
                file_size_in_bytes: 1200,
                column_sizes: None,
                value_counts: None,
                null_value_counts: None,
                nan_value_counts: None,
                distinct_counts: None,
                lower_bounds: Some(HashMap::from_iter(vec![(0, Value::Date(0))])),
                upper_bounds: None,
                key_metadata: None,
                split_offsets: None,
                equality_ids: None,
                sort_order_id: None,
                first_row_id: None,
                referenced_data_file: None,
                content_offset: None,
                content_size_in_bytes: None,
            },
        };

        let partition_schema =
            partition_value_schema(&table_metadata.current_partition_fields().unwrap()).unwrap();

        let schema = ManifestEntry::schema(&partition_schema, &FormatVersion::V2).unwrap();

        // TODO: make this a correct partition spec
        let partition_spec = r#"[{
                "source-id": 4,
                "field-id": 1000,
                "name": "date",
                "transform": "day"
              }]"#;
        let partition_spec_id = "0";
        // TODO: make this a correct schema
        let table_schema = r#"{"schema": "0"}"#;
        let table_schema_id = "1";
        let format_version = "1";
        let content = "DATA";

        let meta: std::collections::HashMap<String, apache_avro::types::Value> =
            std::collections::HashMap::from_iter(vec![
                ("schema".to_string(), AvroValue::Bytes(table_schema.into())),
                (
                    "schema-id".to_string(),
                    AvroValue::Bytes(table_schema_id.into()),
                ),
                (
                    "partition-spec".to_string(),
                    AvroValue::Bytes(partition_spec.into()),
                ),
                (
                    "partition-spec-id".to_string(),
                    AvroValue::Bytes(partition_spec_id.into()),
                ),
                (
                    "format-version".to_string(),
                    AvroValue::Bytes(format_version.into()),
                ),
                ("content".to_string(), AvroValue::Bytes(content.into())),
            ]);
        let mut writer = apache_avro::Writer::builder()
            .schema(&schema)
            .writer(vec![])
            .user_metadata(meta)
            .build();
        writer.append_ser(manifest_entry.clone()).unwrap();

        let encoded = writer.into_inner().unwrap();

        let reader = apache_avro::Reader::new(&encoded[..]).unwrap();
        let record = reader.into_iter().next().unwrap().unwrap();

        let metadata_entry = apache_avro::from_value::<ManifestEntryV2>(&record).unwrap();
        assert_eq!(
            manifest_entry,
            ManifestEntry::try_from_v2(
                metadata_entry,
                table_metadata.current_schema().unwrap(),
                table_metadata.default_partition_spec().unwrap()
            )
            .unwrap()
        );
    }

    #[test]
    pub fn test_partition_values() {
        let partition_values = Struct::from_iter(vec![("day".to_owned(), Some(Value::Int(1)))]);

        let part_field = PartitionField::new(4, 1000, "day", Transform::Day);
        let field = StructField {
            id: 4,
            name: "day".to_owned(),
            required: false,
            field_type: Type::Primitive(PrimitiveType::Int),
            doc: None,
            initial_default: None,
            write_default: None,
        };
        let partition_fields = vec![BoundPartitionField::new(&part_field, &field)];

        let raw_schema = partition_value_schema(&partition_fields).unwrap();

        let schema = apache_avro::Schema::parse_str(&raw_schema).unwrap();

        let mut writer = apache_avro::Writer::new(&schema, Vec::new());

        writer.append_ser(partition_values.clone()).unwrap();

        let encoded = writer.into_inner().unwrap();

        let reader = apache_avro::Reader::new(&*encoded).unwrap();

        for record in reader {
            let result = apache_avro::from_value::<Struct>(&record.unwrap()).unwrap();
            assert_eq!(partition_values, result);
        }
    }

    #[test]
    fn distinct_counts_are_only_written_with_the_feature() {
        let counts = || Some(AvroMap(HashMap::from([(1, 3_i64)])));
        for version in [FormatVersion::V1, FormatVersion::V2] {
            let schema =
                ManifestEntry::schema(&partition_value_schema(&[]).unwrap(), &version).unwrap();
            let entry = ManifestEntry::builder()
                .with_format_version(version)
                .with_status(Status::Added)
                .with_snapshot_id(1)
                .with_sequence_number(1)
                .with_data_file(
                    DataFile::builder()
                        .with_content(Content::Data)
                        .with_file_path("s3://bucket/f.parquet".to_string())
                        .with_file_format(FileFormat::Parquet)
                        .with_partition(Struct::from_iter(vec![]))
                        .with_record_count(3)
                        .with_file_size_in_bytes(10)
                        .with_column_sizes(None)
                        .with_value_counts(counts())
                        .with_null_value_counts(None)
                        .with_nan_value_counts(None)
                        .with_distinct_counts(counts())
                        .with_lower_bounds(Some(HashMap::from([(1, Value::Int(7))])))
                        .with_upper_bounds(None)
                        .build()
                        .unwrap(),
                )
                .build()
                .unwrap();
            let mut writer = apache_avro::Writer::new(&schema, vec![]);
            writer.append_ser(entry).unwrap();
            let bytes = writer.into_inner().unwrap();

            let value = apache_avro::Reader::new(&bytes[..])
                .unwrap()
                .next()
                .unwrap()
                .unwrap();
            let has_field = |name: &str| format!("{value:?}").contains(name);
            assert_eq!(
                has_field("distinct_counts"),
                cfg!(feature = "distinct-counts")
            );
            assert!(!has_field("sort_columns"));

            let data_file = match version {
                FormatVersion::V1 => DataFileV2::from(
                    apache_avro::from_value::<ManifestEntryV1>(&value)
                        .unwrap()
                        .data_file,
                ),
                _ => {
                    apache_avro::from_value::<ManifestEntryV2>(&value)
                        .unwrap()
                        .data_file
                }
            };
            let expected = cfg!(feature = "distinct-counts").then(counts).flatten();
            assert_eq!(data_file.distinct_counts, expected);
            // The fields around it are still read from the right position
            assert_eq!(data_file.value_counts, counts());
            assert!(data_file.lower_bounds.is_some());
        }
    }
}
