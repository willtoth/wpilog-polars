//! Conversion from struct values to Polars types.

use polars::prelude::*;

use super::deserializer::{FieldValue, StructValue};
use super::registry::StructRegistry;
use super::types::*;
use crate::error::{Result, WpilogError};

/// Converter for struct values to Polars types.
pub struct PolarsConverter<'a> {
    registry: &'a StructRegistry,
}

impl<'a> PolarsConverter<'a> {
    /// Create a new converter with the given registry.
    pub fn new(registry: &'a StructRegistry) -> Self {
        Self { registry }
    }

    /// Convert a struct schema to a Polars DataType (Struct).
    pub fn schema_to_dtype(&self, struct_name: &str) -> Result<DataType> {
        let schema = self.registry.get(struct_name).ok_or_else(|| {
            WpilogError::SchemaError(format!("Struct '{}' not found in registry", struct_name))
        })?;

        let mut fields = Vec::new();

        for field in &schema.fields {
            match field {
                StructField::Standard(std_field) => {
                    let dtype = self.field_type_to_dtype(&std_field.field_type)?;
                    fields.push(Field::new(std_field.name.as_str().into(), dtype));
                }
                StructField::BitField(bitfield) => {
                    // Bit-fields are always represented as Int64
                    fields.push(Field::new(bitfield.name.as_str().into(), DataType::Int64));
                }
            }
        }

        Ok(DataType::Struct(fields))
    }

    /// Convert a FieldType to a Polars DataType.
    fn field_type_to_dtype(&self, field_type: &FieldType) -> Result<DataType> {
        match field_type {
            FieldType::Bool => Ok(DataType::Boolean),
            FieldType::Char => Ok(DataType::UInt8),
            FieldType::Int8 => Ok(DataType::Int8),
            FieldType::Int16 => Ok(DataType::Int16),
            FieldType::Int32 => Ok(DataType::Int32),
            FieldType::Int64 => Ok(DataType::Int64),
            FieldType::UInt8 => Ok(DataType::UInt8),
            FieldType::UInt16 => Ok(DataType::UInt16),
            FieldType::UInt32 => Ok(DataType::UInt32),
            FieldType::UInt64 => Ok(DataType::UInt64),
            FieldType::Float32 => Ok(DataType::Float32),
            FieldType::Float64 => Ok(DataType::Float64),
            FieldType::Array { elem_type, .. } => {
                // Use List instead of Array for compatibility
                let elem_dtype = self.field_type_to_dtype(elem_type)?;
                Ok(DataType::List(Box::new(elem_dtype)))
            }
            FieldType::Struct(struct_name) => self.schema_to_dtype(struct_name),
        }
    }

}

/// Builds a Polars `Series` for a struct-typed column directly from the
/// deserialized rows, without ever materializing a one-row `Series` per
/// field per row.
///
/// `rows` holds one entry per output row: `None` for a row where this
/// column wasn't updated (sparse data), `Some(&StructValue)` otherwise. For
/// every leaf (primitive) field we collect a single `Vec<Option<T>>` across
/// *all* rows and build its `Series` once; nested struct fields recurse the
/// same way. This is what makes the conversion columnar: the old
/// implementation built a length-1 `Series` per field per row and then
/// `Series::append`-ed them together, which is O(rows) allocations instead
/// of O(1).
pub fn build_struct_series(
    registry: &StructRegistry,
    struct_name: &str,
    rows: &[Option<&StructValue>],
    name: &str,
) -> Result<Series> {
    let schema = registry.get(struct_name).ok_or_else(|| {
        WpilogError::SchemaError(format!("Struct '{}' not found in registry", struct_name))
    })?;

    if rows.is_empty() {
        let dtype = PolarsConverter::new(registry).schema_to_dtype(struct_name)?;
        return Ok(Series::new_empty(name.into(), &dtype));
    }

    let len = rows.len();
    let mut field_series: Vec<Series> = Vec::with_capacity(schema.fields.len());

    for (index, field) in schema.fields.iter().enumerate() {
        let series = match field {
            StructField::BitField(bf) => {
                // Bit-fields always deserialize to FieldValue::Int64.
                let col: Vec<Option<i64>> = rows
                    .iter()
                    .map(|row| {
                        row.map(|sv| match &sv.fields[index] {
                            FieldValue::Int64(v) => *v,
                            _ => unreachable!("bit-field must deserialize to Int64"),
                        })
                    })
                    .collect();
                Int64Chunked::from_iter_options(bf.name.as_str().into(), col.into_iter())
                    .into_series()
            }
            StructField::Standard(sf) => {
                build_field_series(registry, &sf.field_type, &sf.name, index, rows)?
            }
        };
        field_series.push(series);
    }

    let series_refs: Vec<&Series> = field_series.iter().collect();
    let struct_chunked = StructChunked::from_series(PlSmallStr::from(name), len, series_refs.into_iter())?;
    Ok(struct_chunked.into_series())
}

/// Builds the `Series` for one standard (non-bitfield) struct field across
/// all rows. `field_index` is this field's position in the struct's
/// schema, matching the position of its value in every `StructValue.fields`.
fn build_field_series(
    registry: &StructRegistry,
    field_type: &FieldType,
    field_name: &str,
    field_index: usize,
    rows: &[Option<&StructValue>],
) -> Result<Series> {
    macro_rules! primitive_column {
        ($chunked:ty, $variant:ident) => {{
            let col: Vec<Option<_>> = rows
                .iter()
                .map(|row| {
                    row.map(|sv| match &sv.fields[field_index] {
                        FieldValue::$variant(v) => *v,
                        _ => unreachable!("field/schema type mismatch"),
                    })
                })
                .collect();
            <$chunked>::from_iter_options(field_name.into(), col.into_iter()).into_series()
        }};
    }

    let series = match field_type {
        FieldType::Bool => primitive_column!(BooleanChunked, Bool),
        FieldType::Char => {
            let col: Vec<Option<u8>> = rows
                .iter()
                .map(|row| {
                    row.map(|sv| match &sv.fields[field_index] {
                        FieldValue::Char(c) => *c as u8,
                        _ => unreachable!("field/schema type mismatch"),
                    })
                })
                .collect();
            UInt8Chunked::from_iter_options(field_name.into(), col.into_iter()).into_series()
        }
        FieldType::Int8 => primitive_column!(Int8Chunked, Int8),
        FieldType::Int16 => primitive_column!(Int16Chunked, Int16),
        FieldType::Int32 => primitive_column!(Int32Chunked, Int32),
        FieldType::Int64 => primitive_column!(Int64Chunked, Int64),
        FieldType::UInt8 => primitive_column!(UInt8Chunked, UInt8),
        FieldType::UInt16 => primitive_column!(UInt16Chunked, UInt16),
        FieldType::UInt32 => primitive_column!(UInt32Chunked, UInt32),
        FieldType::UInt64 => primitive_column!(UInt64Chunked, UInt64),
        FieldType::Float32 => primitive_column!(Float32Chunked, Float32),
        FieldType::Float64 => primitive_column!(Float64Chunked, Float64),
        FieldType::Struct(nested_name) => {
            let nested_rows: Vec<Option<&StructValue>> = rows
                .iter()
                .map(|row| {
                    row.map(|sv| match &sv.fields[field_index] {
                        FieldValue::Struct(nested) => nested.as_ref(),
                        _ => unreachable!("field/schema type mismatch"),
                    })
                })
                .collect();
            build_struct_series(registry, nested_name, &nested_rows, field_name)?
        }
        FieldType::Array { .. } => {
            // Each row owns its own small, fixed-length array, so unlike the
            // primitive/struct cases there's no single global Vec<T> to
            // collect into. Instead build one inner Series per row (cheap:
            // array lengths here are small, schema-fixed sizes, not the
            // file's row count) and assemble them into a List column in one
            // shot, with no intermediate per-row "list of 1" + append.
            let col: Vec<Option<Series>> = rows
                .iter()
                .map(|row| {
                    row.map(|sv| match &sv.fields[field_index] {
                        FieldValue::Array(elems) => array_elements_to_series("", elems),
                        _ => unreachable!("field/schema type mismatch"),
                    })
                    .transpose()
                })
                .collect::<Result<_>>()?;
            Series::new(field_name.into(), col)
        }
    };

    Ok(series)
}

/// Converts one row's worth of array elements (a fixed-size array field
/// within a struct) into a flat Series, e.g. `double values[4]` -> a
/// length-4 Float64 Series.
fn array_elements_to_series(name: &str, elems: &[FieldValue]) -> Result<Series> {
    if elems.is_empty() {
        return Err(WpilogError::ParseError("Empty array".to_string()));
    }

    macro_rules! primitive_elems {
        ($chunked:ty, $variant:ident) => {{
            let vals: Vec<_> = elems
                .iter()
                .map(|v| match v {
                    FieldValue::$variant(x) => *x,
                    _ => panic!("Inconsistent array types"),
                })
                .collect();
            <$chunked>::from_iter_values(name.into(), vals.into_iter()).into_series()
        }};
    }

    let series = match &elems[0] {
        FieldValue::Bool(_) => primitive_elems!(BooleanChunked, Bool),
        FieldValue::Int8(_) => primitive_elems!(Int8Chunked, Int8),
        FieldValue::Int16(_) => primitive_elems!(Int16Chunked, Int16),
        FieldValue::Int32(_) => primitive_elems!(Int32Chunked, Int32),
        FieldValue::Int64(_) => primitive_elems!(Int64Chunked, Int64),
        FieldValue::UInt8(_) => primitive_elems!(UInt8Chunked, UInt8),
        FieldValue::UInt16(_) => primitive_elems!(UInt16Chunked, UInt16),
        FieldValue::UInt32(_) => primitive_elems!(UInt32Chunked, UInt32),
        FieldValue::UInt64(_) => primitive_elems!(UInt64Chunked, UInt64),
        FieldValue::Float32(_) => primitive_elems!(Float32Chunked, Float32),
        FieldValue::Float64(_) => primitive_elems!(Float64Chunked, Float64),
        FieldValue::Struct(_) => {
            return Err(WpilogError::ParseError(
                "Arrays of structs not yet supported in Polars conversion".to_string(),
            ));
        }
        _ => {
            return Err(WpilogError::ParseError(
                "Unsupported array element type".to_string(),
            ));
        }
    };

    Ok(series)
}

#[cfg(test)]
mod tests {
    use super::super::deserializer::StructDeserializer;
    use super::*;
    use byteorder::{ByteOrder, LittleEndian};

    #[test]
    fn test_schema_to_dtype() {
        let mut registry = StructRegistry::new();
        registry
            .register("Translation2d".to_string(), "double x; double y")
            .unwrap();

        let converter = PolarsConverter::new(&registry);
        let dtype = converter.schema_to_dtype("Translation2d").unwrap();

        match dtype {
            DataType::Struct(fields) => {
                assert_eq!(fields.len(), 2);
                assert_eq!(fields[0].name().as_str(), "x");
                assert_eq!(fields[0].dtype(), &DataType::Float64);
                assert_eq!(fields[1].name().as_str(), "y");
                assert_eq!(fields[1].dtype(), &DataType::Float64);
            }
            _ => panic!("Expected Struct type"),
        }
    }

    #[test]
    fn test_value_to_series() {
        let mut registry = StructRegistry::new();
        registry
            .register("Translation2d".to_string(), "double x; double y")
            .unwrap();

        let deserializer = StructDeserializer::new(&registry);

        // Create binary data: x=1.5, y=2.5
        let mut data = vec![0u8; 16];
        LittleEndian::write_f64(&mut data[0..8], 1.5);
        LittleEndian::write_f64(&mut data[8..16], 2.5);

        let value = deserializer.deserialize("Translation2d", &data).unwrap();
        let series = build_struct_series(&registry, "Translation2d", &[Some(&value)], "").unwrap();

        assert_eq!(series.len(), 1);
        assert_eq!(
            series.dtype(),
            &DataType::Struct(vec![
                Field::new("x".into(), DataType::Float64),
                Field::new("y".into(), DataType::Float64),
            ])
        );
    }

    #[test]
    fn test_values_to_series() {
        let mut registry = StructRegistry::new();
        registry
            .register("Translation2d".to_string(), "double x; double y")
            .unwrap();

        let deserializer = StructDeserializer::new(&registry);

        // Create two struct values
        let mut data1 = vec![0u8; 16];
        LittleEndian::write_f64(&mut data1[0..8], 1.0);
        LittleEndian::write_f64(&mut data1[8..16], 2.0);
        let value1 = deserializer.deserialize("Translation2d", &data1).unwrap();

        let mut data2 = vec![0u8; 16];
        LittleEndian::write_f64(&mut data2[0..8], 3.0);
        LittleEndian::write_f64(&mut data2[8..16], 4.0);
        let value2 = deserializer.deserialize("Translation2d", &data2).unwrap();

        let series = build_struct_series(
            &registry,
            "Translation2d",
            &[Some(&value1), Some(&value2)],
            "",
        )
        .unwrap();

        assert_eq!(series.len(), 2);
    }

    #[test]
    fn test_optional_values_to_series() {
        // Test converting optional struct values (for sparse data)
        let mut registry = StructRegistry::new();
        registry
            .register("Point".to_string(), "double x; double y")
            .unwrap();

        let deserializer = StructDeserializer::new(&registry);

        // Create struct values with some None values
        let mut data1 = vec![0u8; 16];
        LittleEndian::write_f64(&mut data1[0..8], 1.0);
        LittleEndian::write_f64(&mut data1[8..16], 2.0);
        let value1 = deserializer.deserialize("Point", &data1).unwrap();

        let mut data2 = vec![0u8; 16];
        LittleEndian::write_f64(&mut data2[0..8], 3.0);
        LittleEndian::write_f64(&mut data2[8..16], 4.0);
        let value2 = deserializer.deserialize("Point", &data2).unwrap();

        // Create optional rows: Some, None, Some
        let rows = [Some(&value1), None, Some(&value2)];

        let series = build_struct_series(&registry, "Point", &rows, "").unwrap();

        assert_eq!(series.len(), 3);

        // For structs, Polars represents None by having null values in the fields
        // Get the struct fields using field_by_name
        let struct_chunked = series.struct_().unwrap();

        // Check the x field
        let x_field = struct_chunked.field_by_name("x").unwrap();
        let x_null = x_field.is_null();
        assert!(!x_null.get(0).unwrap()); // First x should not be null
        assert!(x_null.get(1).unwrap()); // Second x should be null (from None value)
        assert!(!x_null.get(2).unwrap()); // Third x should not be null

        // Check the y field
        let y_field = struct_chunked.field_by_name("y").unwrap();
        let y_null = y_field.is_null();
        assert!(!y_null.get(0).unwrap()); // First y should not be null
        assert!(y_null.get(1).unwrap()); // Second y should be null (from None value)
        assert!(!y_null.get(2).unwrap()); // Third y should not be null
    }

    #[test]
    fn test_struct_array_to_list_series() {
        // Test converting struct arrays to Polars List(Struct) series
        let mut registry = StructRegistry::new();
        registry
            .register("Velocity".to_string(), "double vx; double vy")
            .unwrap();

        let deserializer = StructDeserializer::new(&registry);

        // Create two arrays of structs
        // Array 1: [(1.0, 2.0), (3.0, 4.0)]
        let mut data1_1 = vec![0u8; 16];
        LittleEndian::write_f64(&mut data1_1[0..8], 1.0);
        LittleEndian::write_f64(&mut data1_1[8..16], 2.0);
        let value1_1 = deserializer.deserialize("Velocity", &data1_1).unwrap();

        let mut data1_2 = vec![0u8; 16];
        LittleEndian::write_f64(&mut data1_2[0..8], 3.0);
        LittleEndian::write_f64(&mut data1_2[8..16], 4.0);
        let value1_2 = deserializer.deserialize("Velocity", &data1_2).unwrap();

        let array1 = vec![value1_1, value1_2];

        // Array 2: [(5.0, 6.0)]
        let mut data2_1 = vec![0u8; 16];
        LittleEndian::write_f64(&mut data2_1[0..8], 5.0);
        LittleEndian::write_f64(&mut data2_1[8..16], 6.0);
        let value2_1 = deserializer.deserialize("Velocity", &data2_1).unwrap();

        let array2 = vec![value2_1];

        // Convert each array to a series
        let rows1: Vec<Option<&StructValue>> = array1.iter().map(Some).collect();
        let rows2: Vec<Option<&StructValue>> = array2.iter().map(Some).collect();
        let series1 = build_struct_series(&registry, "Velocity", &rows1, "").unwrap();
        let series2 = build_struct_series(&registry, "Velocity", &rows2, "").unwrap();

        // Create a List series from these
        let list_series = Series::new("velocities".into(), vec![series1, series2]);

        assert_eq!(list_series.len(), 2);

        // Verify the dtype is List(Struct)
        match list_series.dtype() {
            DataType::List(inner) => {
                match inner.as_ref() {
                    DataType::Struct(_) => {} // Success
                    _ => panic!("Expected List(Struct), got List({})", inner),
                }
            }
            _ => panic!("Expected List type, got {}", list_series.dtype()),
        }
    }

    #[test]
    fn test_empty_struct_array() {
        // Test converting empty struct arrays
        let mut registry = StructRegistry::new();
        registry
            .register("Point".to_string(), "double x; double y")
            .unwrap();

        let converter = PolarsConverter::new(&registry);

        // Create empty struct array and verify the dtype
        let struct_dtype = converter.schema_to_dtype("Point").unwrap();
        let empty_series = Series::new_empty("".into(), &struct_dtype);

        assert_eq!(empty_series.len(), 0);

        // Verify the dtype is correct
        match empty_series.dtype() {
            DataType::Struct(_) => {} // Success
            _ => panic!("Expected Struct type, got {}", empty_series.dtype()),
        }
    }

    #[test]
    fn test_nested_struct_in_array() {
        // Test struct arrays where each element contains nested structs
        let mut registry = StructRegistry::new();

        // Register nested struct
        registry
            .register("Vector2d".to_string(), "double x; double y")
            .unwrap();

        // Register struct with nested field
        registry
            .register("Pose".to_string(), "Vector2d position; double rotation")
            .unwrap();

        let deserializer = StructDeserializer::new(&registry);

        // Create struct array with nested structs
        let mut data1 = vec![0u8; 24];
        LittleEndian::write_f64(&mut data1[0..8], 1.0); // position.x
        LittleEndian::write_f64(&mut data1[8..16], 2.0); // position.y
        LittleEndian::write_f64(&mut data1[16..24], 0.5); // rotation
        let value1 = deserializer.deserialize("Pose", &data1).unwrap();

        let mut data2 = vec![0u8; 24];
        LittleEndian::write_f64(&mut data2[0..8], 3.0); // position.x
        LittleEndian::write_f64(&mut data2[8..16], 4.0); // position.y
        LittleEndian::write_f64(&mut data2[16..24], 1.5); // rotation
        let value2 = deserializer.deserialize("Pose", &data2).unwrap();

        let series = build_struct_series(
            &registry,
            "Pose",
            &[Some(&value1), Some(&value2)],
            "",
        )
        .unwrap();

        assert_eq!(series.len(), 2);

        // Verify the dtype contains nested struct
        match series.dtype() {
            DataType::Struct(fields) => {
                assert_eq!(fields.len(), 2);
                assert_eq!(fields[0].name().as_str(), "position");
                assert_eq!(fields[1].name().as_str(), "rotation");

                // Check that position is a nested struct
                match fields[0].dtype() {
                    DataType::Struct(nested_fields) => {
                        assert_eq!(nested_fields.len(), 2);
                        assert_eq!(nested_fields[0].name().as_str(), "x");
                        assert_eq!(nested_fields[1].name().as_str(), "y");
                    }
                    _ => panic!("Expected nested Struct for position field"),
                }
            }
            _ => panic!("Expected Struct type"),
        }
    }
}
