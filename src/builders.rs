//! Column builders for constructing Polars Series with sparse data support.
//!
//! This module provides builders that handle:
//! - Sparse data (columns not updated at every timestamp)
//! - Null-filling for missing values
//! - Pre-allocation for performance
//! - Proper Polars List serialization for array types

use crate::error::{Result, WpilogError};
use crate::struct_support::{build_struct_series, PolarsConverter, StructRegistry};
use crate::types::{PolarsDataType, PolarsValue};
use polars::prelude::*;
use rayon::prelude::*;
use std::borrow::Cow;

/// A builder for a single column with sparse data support.
///
/// `'a` is the lifetime of the underlying WPILog file buffer that
/// `String`/`StringArray` values may borrow from (see `PolarsValue`).
pub struct ColumnBuilder<'a> {
    name: String,
    dtype: PolarsDataType,
    values: Vec<Option<PolarsValue<'a>>>,
}

impl<'a> ColumnBuilder<'a> {
    /// Creates a new ColumnBuilder with pre-allocated capacity.
    pub fn new(name: String, dtype: PolarsDataType, capacity: usize) -> Self {
        Self {
            name,
            dtype,
            values: Vec::with_capacity(capacity),
        }
    }

    /// Adds a value to the builder.
    pub fn push(&mut self, value: Option<PolarsValue<'a>>) {
        self.values.push(value);
    }

    /// Adds a null value to the builder.
    pub fn push_null(&mut self) {
        self.values.push(None);
    }

    /// Returns the number of values in the builder.
    pub fn len(&self) -> usize {
        self.values.len()
    }

    /// Returns true if the builder is empty.
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// Builds a Polars Series from the accumulated values.
    pub fn build(self, registry: Option<&StructRegistry>) -> Result<Series> {
        match self.dtype {
            PolarsDataType::Float64 => {
                let values: Vec<Option<f64>> = self
                    .values
                    .into_iter()
                    .map(|opt| match opt {
                        Some(PolarsValue::Float64(v)) => Some(v),
                        _ => None,
                    })
                    .collect();
                Ok(Series::new(self.name.as_str().into(), values))
            }
            PolarsDataType::Float32 => {
                let values: Vec<Option<f32>> = self
                    .values
                    .into_iter()
                    .map(|opt| match opt {
                        Some(PolarsValue::Float32(v)) => Some(v),
                        _ => None,
                    })
                    .collect();
                Ok(Series::new(self.name.as_str().into(), values))
            }
            PolarsDataType::Int64 => {
                let values: Vec<Option<i64>> = self
                    .values
                    .into_iter()
                    .map(|opt| match opt {
                        Some(PolarsValue::Int64(v)) => Some(v),
                        _ => None,
                    })
                    .collect();
                Ok(Series::new(self.name.as_str().into(), values))
            }
            PolarsDataType::Boolean => {
                let values: Vec<Option<bool>> = self
                    .values
                    .into_iter()
                    .map(|opt| match opt {
                        Some(PolarsValue::Boolean(v)) => Some(v),
                        _ => None,
                    })
                    .collect();
                Ok(Series::new(self.name.as_str().into(), values))
            }
            PolarsDataType::String => {
                let values: Vec<Option<Cow<'a, str>>> = self
                    .values
                    .into_iter()
                    .map(|opt| match opt {
                        Some(PolarsValue::String(v)) => Some(v),
                        _ => None,
                    })
                    .collect();
                // StringChunked::from_iter_options is generic over any
                // AsRef<str>, so this does Polars' one necessary copy
                // directly from the borrowed Cow -- no separate owned
                // String allocation on our side first.
                Ok(StringChunked::from_iter_options(self.name.as_str().into(), values.into_iter()).into_series())
            }
            PolarsDataType::BooleanArray => {
                let values: Vec<Option<Series>> = self
                    .values
                    .into_iter()
                    .map(|opt| match opt {
                        Some(PolarsValue::BooleanArray(v)) => Some(Series::new("".into(), v)),
                        _ => None,
                    })
                    .collect();
                let list_series = Series::new(self.name.as_str().into(), values);
                Ok(list_series)
            }
            PolarsDataType::Int64Array => {
                let values: Vec<Option<Series>> = self
                    .values
                    .into_iter()
                    .map(|opt| match opt {
                        Some(PolarsValue::Int64Array(v)) => Some(Series::new("".into(), v)),
                        _ => None,
                    })
                    .collect();
                let list_series = Series::new(self.name.as_str().into(), values);
                Ok(list_series)
            }
            PolarsDataType::Float32Array => {
                let values: Vec<Option<Series>> = self
                    .values
                    .into_iter()
                    .map(|opt| match opt {
                        Some(PolarsValue::Float32Array(v)) => Some(Series::new("".into(), v)),
                        _ => None,
                    })
                    .collect();
                let list_series = Series::new(self.name.as_str().into(), values);
                Ok(list_series)
            }
            PolarsDataType::Float64Array => {
                let values: Vec<Option<Series>> = self
                    .values
                    .into_iter()
                    .map(|opt| match opt {
                        Some(PolarsValue::Float64Array(v)) => Some(Series::new("".into(), v)),
                        _ => None,
                    })
                    .collect();
                let list_series = Series::new(self.name.as_str().into(), values);
                Ok(list_series)
            }
            PolarsDataType::StringArray => {
                let values: Vec<Option<Series>> = self
                    .values
                    .into_iter()
                    .map(|opt| match opt {
                        Some(PolarsValue::StringArray(v)) => Some(
                            StringChunked::from_iter_values("".into(), v.into_iter())
                                .into_series(),
                        ),
                        _ => None,
                    })
                    .collect();
                let list_series = Series::new(self.name.as_str().into(), values);
                Ok(list_series)
            }
            PolarsDataType::Struct(ref struct_name) => {
                // Convert struct values to Polars structs, columnarly (one
                // pass building each leaf field's Series across all rows,
                // instead of one Series per row stitched together).
                if let Some(reg) = registry {
                    // Collect struct values, preserving None for sparse data
                    let struct_values: Vec<Option<crate::struct_support::StructValue>> = self
                        .values
                        .into_iter()
                        .map(|opt| match opt {
                            Some(PolarsValue::Struct(sv)) => Some(sv),
                            _ => None,
                        })
                        .collect();

                    let rows: Vec<Option<&crate::struct_support::StructValue>> =
                        struct_values.iter().map(|opt| opt.as_ref()).collect();
                    build_struct_series(reg, struct_name, &rows, self.name.as_str())
                } else {
                    // Fallback: convert to hex strings if no registry available
                    Err(WpilogError::SchemaError(
                        "Struct registry required for struct columns".to_string(),
                    ))
                }
            }
            PolarsDataType::StructArray(ref struct_name) => {
                // Convert struct array values to Polars List(Struct).
                //
                // Every row's array elements are flattened into one big
                // sequence first, so the whole column's struct data is
                // built with a SINGLE columnar build_struct_series call
                // (one registry lookup, one pass per leaf field) instead of
                // one call per row. The per-row List entries are then just
                // cheap slices of that one flat Series -- no per-row
                // allocation or StructChunked construction.
                if let Some(reg) = registry {
                    let converter = PolarsConverter::new(reg);
                    let struct_dtype = converter.schema_to_dtype(struct_name)?;

                    // Collect struct array values, preserving None for sparse data
                    let struct_array_values: Vec<Option<Vec<crate::struct_support::StructValue>>> =
                        self.values
                            .into_iter()
                            .map(|opt| match opt {
                                Some(PolarsValue::StructArray(svs)) => Some(svs),
                                _ => None,
                            })
                            .collect();

                    if struct_array_values.is_empty() {
                        // Return empty list series
                        let list_dtype = DataType::List(Box::new(struct_dtype));
                        return Ok(Series::new_empty(self.name.as_str().into(), &list_dtype));
                    }

                    let total_elements: usize = struct_array_values
                        .iter()
                        .map(|opt| opt.as_ref().map(Vec::len).unwrap_or(0))
                        .sum();
                    let mut flat_rows: Vec<Option<&crate::struct_support::StructValue>> =
                        Vec::with_capacity(total_elements);
                    for opt in &struct_array_values {
                        if let Some(structs) = opt {
                            flat_rows.extend(structs.iter().map(Some));
                        }
                    }
                    let flat_series = build_struct_series(reg, struct_name, &flat_rows, "")?;

                    let mut list_builder = polars::chunked_array::builder::get_list_builder(
                        &struct_dtype,
                        total_elements,
                        struct_array_values.len(),
                        self.name.as_str().into(),
                    );

                    // Sparse/missing rows get an empty list, matching this
                    // column's prior (pre-flattening) behavior, not a null
                    // entry.
                    let mut offset: i64 = 0;
                    for opt in &struct_array_values {
                        let len = opt.as_ref().map(Vec::len).unwrap_or(0);
                        let row_series = flat_series.slice(offset, len);
                        list_builder.append_series(&row_series)?;
                        offset += len as i64;
                    }

                    Ok(list_builder.finish().into_series())
                } else {
                    // Fallback: convert to hex strings if no registry available
                    Err(WpilogError::SchemaError(
                        "Struct registry required for struct array columns".to_string(),
                    ))
                }
            }
        }
    }
}

/// A collection of column builders for constructing a DataFrame.
///
/// Two independent lifetimes: `'data` is the WPILog file buffer that
/// borrowed `String`/`StringArray` values point into, and `'reg` is the
/// struct registry (an owned, unrelated object built during schema
/// inference) used to convert struct columns.
pub struct DataFrameBuilder<'data, 'reg> {
    timestamp: Vec<i64>,
    columns: Vec<ColumnBuilder<'data>>,
    registry: Option<&'reg StructRegistry>,
}

impl<'data, 'reg> DataFrameBuilder<'data, 'reg> {
    /// Creates a new DataFrameBuilder with pre-allocated capacity.
    /// Uses ~25 bytes per record as an estimate.
    pub fn new(
        column_names: Vec<String>,
        column_types: Vec<PolarsDataType>,
        capacity: usize,
    ) -> Self {
        let columns = column_names
            .into_iter()
            .zip(column_types.into_iter())
            .map(|(name, dtype)| ColumnBuilder::new(name, dtype, capacity))
            .collect();

        Self {
            timestamp: Vec::with_capacity(capacity),
            columns,
            registry: None,
        }
    }

    /// Sets the struct registry for this builder.
    pub fn with_registry(mut self, registry: &'reg StructRegistry) -> Self {
        self.registry = Some(registry);
        self
    }

    /// Adds a row to the builder, consuming the sparse column values, and
    /// hands the now-empty row buffer back to the caller so it can be
    /// reused for the next row instead of allocating a fresh one. Values is
    /// a sparse map from column index to value; each slot is moved into
    /// its column builder via `Option::take` (not cloned), which matters
    /// for struct/array columns whose values carry heap-allocated data.
    pub fn push_row(
        &mut self,
        timestamp: i64,
        mut values: Vec<Option<PolarsValue<'data>>>,
    ) -> Vec<Option<PolarsValue<'data>>> {
        self.timestamp.push(timestamp);

        for (builder, value) in self.columns.iter_mut().zip(values.iter_mut()) {
            builder.push(value.take());
        }

        values
    }

    /// Builds a Polars DataFrame from the accumulated data.
    ///
    /// Converting each column's accumulated values into a `Series` is by
    /// far the dominant cost of parsing (observed ~84% of total parse time
    /// on a real-world log), and every column is independent of every
    /// other, so this is built in parallel across all available cores
    /// instead of one column at a time.
    pub fn build(self) -> Result<DataFrame> {
        let height = self.timestamp.len();
        let registry = self.registry;
        let series_results: Vec<Result<Series>> = self
            .columns
            .into_par_iter()
            .map(|builder| builder.build(registry))
            .collect();

        let mut columns = Vec::with_capacity(series_results.len() + 1);

        // Add timestamp column first
        columns.push(Series::new("timestamp".into(), self.timestamp).into());

        for series in series_results {
            columns.push(series?.into());
        }

        DataFrame::new(height, columns).map_err(|e| WpilogError::PolarsError(e))
    }

    /// Returns the number of rows currently in the builder.
    pub fn len(&self) -> usize {
        self.timestamp.len()
    }

    /// Returns true if the builder is empty.
    pub fn is_empty(&self) -> bool {
        self.timestamp.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_column_builder_float64() {
        let mut builder = ColumnBuilder::new("test".to_string(), PolarsDataType::Float64, 10);

        builder.push(Some(PolarsValue::Float64(1.0)));
        builder.push(None);
        builder.push(Some(PolarsValue::Float64(3.0)));

        let series = builder.build(None).unwrap();
        assert_eq!(series.len(), 3);
        assert_eq!(series.name(), "test");
    }

    #[test]
    fn test_column_builder_int64_array() {
        let mut builder = ColumnBuilder::new("test".to_string(), PolarsDataType::Int64Array, 10);

        builder.push(Some(PolarsValue::Int64Array(vec![1, 2, 3])));
        builder.push(None);
        builder.push(Some(PolarsValue::Int64Array(vec![4, 5])));

        let series = builder.build(None).unwrap();
        assert_eq!(series.len(), 3);
    }

    #[test]
    fn test_dataframe_builder() {
        let mut builder = DataFrameBuilder::new(
            vec!["col1".to_string(), "col2".to_string()],
            vec![PolarsDataType::Float64, PolarsDataType::Int64],
            10,
        );

        builder.push_row(
            1000,
            vec![
                Some(PolarsValue::Float64(1.5)),
                Some(PolarsValue::Int64(42)),
            ],
        );

        builder.push_row(2000, vec![None, Some(PolarsValue::Int64(43))]);

        let df = builder.build().unwrap();
        assert_eq!(df.height(), 2);
        assert_eq!(df.width(), 3); // timestamp + 2 columns
    }
}
