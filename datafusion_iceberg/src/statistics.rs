use datafusion::{
    common::stats::Precision,
    physical_plan::{ColumnStatistics, Statistics},
    scalar::ScalarValue,
};
use iceberg_rust::error::Error;
use iceberg_rust::file_format::parquet::estimate_distinct_count;
use iceberg_rust::spec::{
    decimal::{decimal_mantissa, decimal_scale},
    manifest::{ManifestEntry, Status},
    schema::Schema,
    types::{PrimitiveType, Type},
    values::Value,
};

pub(crate) fn statistics_from_datafiles(
    schema: &Schema,
    datafiles: &[(String, ManifestEntry)],
) -> Statistics {
    datafiles
        .iter()
        .filter(|(_, manifest)| !matches!(manifest.status(), Status::Deleted))
        .map(|(_, manifest)| {
            let column_stats = column_statistics(schema, manifest);
            Statistics {
                num_rows: Precision::Exact(*manifest.data_file().record_count() as usize),
                total_byte_size: Precision::Exact(
                    *manifest.data_file().file_size_in_bytes() as usize
                ),
                column_statistics: column_stats
                    .into_iter()
                    .map(|x| ColumnStatistics {
                        null_count: x.null_count,
                        max_value: x.max_value,
                        min_value: x.min_value,
                        distinct_count: x.distinct_count,
                        sum_value: x.sum_value,
                        byte_size: x.byte_size,
                    })
                    .collect(),
            }
        })
        .reduce(|acc, x| Statistics {
            num_rows: acc.num_rows.add(&x.num_rows),
            total_byte_size: acc.total_byte_size.add(&x.total_byte_size),
            column_statistics: acc
                .column_statistics
                .into_iter()
                .zip(x.column_statistics)
                .map(|(acc, x)| {
                    let new_distinct_count = new_distinct_count(&acc, &x);

                    ColumnStatistics {
                        null_count: acc.null_count.add(&x.null_count),
                        max_value: acc.max_value.max(&x.max_value),
                        min_value: acc.min_value.min(&x.min_value),
                        distinct_count: new_distinct_count,
                        sum_value: acc.sum_value.add(&x.sum_value),
                        byte_size: acc.byte_size.add(&x.byte_size),
                    }
                })
                .collect(),
        })
        .unwrap_or_default()
}

fn column_statistics<'a>(
    schema: &'a Schema,
    manifest: &'a ManifestEntry,
) -> impl Iterator<Item = ColumnStatistics> + 'a {
    schema.fields().iter().map(|field| {
        let id = field.id;
        let data_file = &manifest.data_file();
        ColumnStatistics {
            null_count: data_file
                .null_value_counts()
                .as_ref()
                .and_then(|x| x.get(&id))
                .map(|x| Precision::Exact(*x as usize))
                .unwrap_or(Precision::Absent),
            max_value: data_file
                .upper_bounds()
                .as_ref()
                .and_then(|x| x.get(&id))
                .and_then(|x| {
                    Some(Precision::Exact(
                        convert_value_to_scalar_value(x.clone(), &field.field_type).ok()?,
                    ))
                })
                .unwrap_or(Precision::Absent),
            min_value: data_file
                .lower_bounds()
                .as_ref()
                .and_then(|x| x.get(&id))
                .and_then(|x| {
                    Some(Precision::Exact(
                        convert_value_to_scalar_value(x.clone(), &field.field_type).ok()?,
                    ))
                })
                .unwrap_or(Precision::Absent),
            distinct_count: data_file
                .distinct_counts()
                .as_ref()
                .and_then(|x| x.get(&id))
                .map(|x| Precision::Exact(*x as usize))
                .unwrap_or(Precision::Absent),
            sum_value: Precision::Absent,
            byte_size: Precision::Absent,
        }
    })
}

pub(crate) fn manifest_statistics(schema: &Schema, manifest: &ManifestEntry) -> Statistics {
    Statistics {
        num_rows: Precision::Exact(*manifest.data_file().record_count() as usize),
        total_byte_size: Precision::Exact(*manifest.data_file().file_size_in_bytes() as usize),
        column_statistics: column_statistics(schema, manifest).collect(),
    }
}

fn convert_value_to_scalar_value(value: Value, field_type: &Type) -> Result<ScalarValue, Error> {
    let value = value.cast(field_type)?;
    match value {
        Value::Boolean(b) => Ok(ScalarValue::Boolean(Some(b))),
        Value::Int(i) => Ok(ScalarValue::Int32(Some(i))),
        Value::LongInt(l) => Ok(ScalarValue::Int64(Some(l))),
        Value::Float(f) => Ok(ScalarValue::Float32(Some(f.0))),
        Value::Double(d) => Ok(ScalarValue::Float64(Some(d.0))),
        Value::Date(d) => Ok(ScalarValue::Date32(Some(d))),
        Value::Time(t) => Ok(ScalarValue::Time64Microsecond(Some(t))),
        Value::Timestamp(ts) => Ok(ScalarValue::TimestampMicrosecond(Some(ts), None)),
        Value::TimestampTZ(ts) => Ok(ScalarValue::TimestampMicrosecond(
            Some(ts),
            Some("UTC".into()),
        )),
        // Strings are Utf8View in the Arrow schema of the table, and statistics must match it
        Value::String(s) => Ok(ScalarValue::Utf8View(Some(s))),
        Value::UUID(u) => Ok(ScalarValue::FixedSizeBinary(
            16,
            Some(u.into_bytes().into()),
        )),
        Value::Fixed(size, data) => Ok(ScalarValue::FixedSizeBinary(size as i32, Some(data))),
        Value::Binary(data) => Ok(ScalarValue::Binary(Some(data))),
        Value::Decimal(decimal) => {
            // Extract precision and scale from the field type
            let (precision, scale) = match field_type {
                Type::Primitive(PrimitiveType::Decimal { precision, scale }) => {
                    (*precision as u8, *scale as i8)
                }
                _ => {
                    // Fallback: use the decimal's own scale and assume max precision
                    // This matches the behavior in Value::datatype()
                    (38, decimal_scale(&decimal) as i8)
                }
            };
            Ok(ScalarValue::Decimal128(
                Some(decimal_mantissa(&decimal)?),
                precision,
                scale,
            ))
        }
        x => Err(Error::Conversion(
            "Iceberg value".to_string(),
            format!("{x:?}"),
        )),
    }
}

fn new_distinct_count(acc: &ColumnStatistics, x: &ColumnStatistics) -> Precision<usize> {
    match (
        &acc.distinct_count,
        &x.distinct_count,
        &acc.min_value,
        &acc.max_value,
        &x.min_value,
        &x.max_value,
    ) {
        (
            Precision::Exact(old_count),
            Precision::Exact(new_count),
            Precision::Exact(ScalarValue::Int32(Some(old_min))),
            Precision::Exact(ScalarValue::Int32(Some(old_max))),
            Precision::Exact(ScalarValue::Int32(Some(new_min))),
            Precision::Exact(ScalarValue::Int32(Some(new_max))),
        ) => {
            let estimated = estimate_distinct_count(
                &[old_min, old_max],
                &[new_min, new_max],
                *old_count as i64,
                *new_count as i64,
            );
            Precision::Inexact(*old_count + estimated as usize)
        }
        (
            Precision::Exact(old_count),
            Precision::Exact(new_count),
            Precision::Exact(ScalarValue::Int64(Some(old_min))),
            Precision::Exact(ScalarValue::Int64(Some(old_max))),
            Precision::Exact(ScalarValue::Int64(Some(new_min))),
            Precision::Exact(ScalarValue::Int64(Some(new_max))),
        ) => {
            let estimated = estimate_distinct_count(
                &[old_min, old_max],
                &[new_min, new_max],
                *old_count as i64,
                *new_count as i64,
            );
            Precision::Inexact(*old_count + estimated as usize)
        }
        (Precision::Absent, Precision::Exact(_), _, _, _, _) => x.distinct_count,
        _ => acc.distinct_count.add(&x.distinct_count),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iceberg_rust::spec::decimal::decimal_from_i128_with_scale;

    #[test]
    fn converts_precision_38_decimal_bound_to_datafusion() {
        let mantissa = 99_999_999_999_999_999_999_999_999_999_999_999_999_i128;
        let field_type = Type::Primitive(PrimitiveType::Decimal {
            precision: 38,
            scale: 0,
        });

        let scalar = convert_value_to_scalar_value(
            Value::Decimal(decimal_from_i128_with_scale(mantissa, 0).unwrap()),
            &field_type,
        )
        .unwrap();

        assert_eq!(scalar, ScalarValue::Decimal128(Some(mantissa), 38, 0));
    }

    #[test]
    fn promotes_numeric_bounds_to_scan_schema() {
        assert_eq!(
            convert_value_to_scalar_value(Value::Int(-42), &Type::Primitive(PrimitiveType::Long))
                .unwrap(),
            ScalarValue::Int64(Some(-42))
        );
        assert_eq!(
            convert_value_to_scalar_value(
                Value::try_from_bytes(
                    &1.25_f32.to_le_bytes(),
                    &Type::Primitive(PrimitiveType::Float),
                )
                .unwrap(),
                &Type::Primitive(PrimitiveType::Double),
            )
            .unwrap(),
            ScalarValue::Float64(Some(1.25))
        );
    }

    // DataFusion trusts column statistics to have the column's type, so a bound must have the type
    // that the table's Arrow schema gives the column (String is Utf8View there).
    #[test]
    fn string_bound_has_scan_schema_type() {
        let field_type = Type::Primitive(PrimitiveType::String);
        let arrow_type: datafusion::arrow::datatypes::DataType = (&field_type).try_into().unwrap();
        let scalar =
            convert_value_to_scalar_value(Value::String("a".to_string()), &field_type).unwrap();
        assert_eq!(scalar.data_type(), arrow_type);
    }

    #[test]
    fn preserves_decimal_bound_with_declared_precision() {
        let field_type = Type::Primitive(PrimitiveType::Decimal {
            precision: 10,
            scale: 2,
        });
        let value = Value::Decimal(decimal_from_i128_with_scale(1234, 2).unwrap());
        assert_eq!(
            convert_value_to_scalar_value(value, &field_type).unwrap(),
            ScalarValue::Decimal128(Some(1234), 10, 2)
        );
    }
}
