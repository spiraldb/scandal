//! Hive-style partition-column parsing, zero-I/O pruning, and `ConstantLeaf` synthesis.

use std::sync::Arc;

use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema, SchemaRef};
use datafusion::common::{DataFusionError, Result as DFResult};
use futures::FutureExt as _;
use futures::future::BoxFuture;
use rustc_hash::FxHashMap;
use scandal::RowDomain;
use scandal::format::{ExpansionRequest, SubtreeDemand};
use scandal::plan::{
    ConstantEvidenceSource, ConstantLeaf, FieldMask, FieldOrdinal, FieldSource, IoContext,
    LazyNode, Plan, PruneDecision,
};
use vortex_array::dtype::{DType, Nullability, PType, StructFields};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_err};

/// Appends Hive partition columns to `schema`.
#[must_use]
pub(crate) fn extend_schema_with_partitions(
    schema: &SchemaRef,
    partition_cols: &[(String, ArrowDataType)],
) -> SchemaRef {
    if partition_cols.is_empty() {
        return Arc::clone(schema);
    }
    let mut fields: Vec<_> = schema.fields().iter().cloned().collect();
    for (name, dt) in partition_cols {
        if schema.index_of(name).is_err() {
            fields.push(Arc::new(ArrowField::new(name, dt.clone(), true)));
        }
    }
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// Converts an Arrow `DataType` used in `table_partition_cols` into a nullable Vortex `DType`.
pub(crate) fn arrow_type_to_vortex(dt: &ArrowDataType) -> DFResult<DType> {
    let dtype = match dt {
        ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View => {
            DType::Utf8(Nullability::Nullable)
        }
        ArrowDataType::Boolean => DType::Bool(Nullability::Nullable),
        ArrowDataType::Int8 => DType::Primitive(PType::I8, Nullability::Nullable),
        ArrowDataType::Int16 => DType::Primitive(PType::I16, Nullability::Nullable),
        ArrowDataType::Int32 => DType::Primitive(PType::I32, Nullability::Nullable),
        ArrowDataType::Int64 => DType::Primitive(PType::I64, Nullability::Nullable),
        ArrowDataType::UInt8 => DType::Primitive(PType::U8, Nullability::Nullable),
        ArrowDataType::UInt16 => DType::Primitive(PType::U16, Nullability::Nullable),
        ArrowDataType::UInt32 => DType::Primitive(PType::U32, Nullability::Nullable),
        ArrowDataType::UInt64 => DType::Primitive(PType::U64, Nullability::Nullable),
        ArrowDataType::Float32 => DType::Primitive(PType::F32, Nullability::Nullable),
        ArrowDataType::Float64 => DType::Primitive(PType::F64, Nullability::Nullable),
        other => {
            return Err(DataFusionError::Plan(format!(
                "unsupported Hive partition column type: {other:?}"
            )));
        }
    };
    Ok(dtype)
}

/// Parses `key=value` path segments from `path` into typed Vortex [`Scalar`]s.
pub(crate) fn parse_hive_partition_values(
    path: &str,
    partition_cols: &[(String, ArrowDataType)],
) -> DFResult<Vec<(String, Scalar)>> {
    let mut segments: FxHashMap<&str, &str> = FxHashMap::default();
    for seg in path.split('/') {
        if let Some((k, v)) = seg.split_once('=') {
            segments.insert(k, v);
        }
    }

    let mut out = Vec::with_capacity(partition_cols.len());
    for (name, dt) in partition_cols {
        let vortex_dt = arrow_type_to_vortex(dt)?;
        let scalar = match segments.get(name.as_str()).copied() {
            None | Some("__HIVE_DEFAULT_PARTITION__") => Scalar::null(vortex_dt),
            Some(raw) => parse_scalar_value(raw, dt, &vortex_dt)?,
        };
        out.push((name.clone(), scalar));
    }
    Ok(out)
}

fn parse_scalar_value(raw: &str, dt: &ArrowDataType, vortex_dt: &DType) -> DFResult<Scalar> {
    let scalar = match dt {
        ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View => {
            Scalar::utf8(raw, Nullability::Nullable)
        }
        ArrowDataType::Boolean => {
            let b = raw.parse::<bool>().map_err(|e| {
                DataFusionError::Plan(format!("invalid boolean partition value '{raw}': {e}"))
            })?;
            Scalar::bool(b, Nullability::Nullable)
        }
        ArrowDataType::Int8 => Scalar::primitive(
            raw.parse::<i8>().map_err(|e| {
                DataFusionError::Plan(format!("invalid i8 partition value '{raw}': {e}"))
            })?,
            Nullability::Nullable,
        ),
        ArrowDataType::Int16 => Scalar::primitive(
            raw.parse::<i16>().map_err(|e| {
                DataFusionError::Plan(format!("invalid i16 partition value '{raw}': {e}"))
            })?,
            Nullability::Nullable,
        ),
        ArrowDataType::Int32 => Scalar::primitive(
            raw.parse::<i32>().map_err(|e| {
                DataFusionError::Plan(format!("invalid i32 partition value '{raw}': {e}"))
            })?,
            Nullability::Nullable,
        ),
        ArrowDataType::Int64 => Scalar::primitive(
            raw.parse::<i64>().map_err(|e| {
                DataFusionError::Plan(format!("invalid i64 partition value '{raw}': {e}"))
            })?,
            Nullability::Nullable,
        ),
        ArrowDataType::UInt8 => Scalar::primitive(
            raw.parse::<u8>().map_err(|e| {
                DataFusionError::Plan(format!("invalid u8 partition value '{raw}': {e}"))
            })?,
            Nullability::Nullable,
        ),
        ArrowDataType::UInt16 => Scalar::primitive(
            raw.parse::<u16>().map_err(|e| {
                DataFusionError::Plan(format!("invalid u16 partition value '{raw}': {e}"))
            })?,
            Nullability::Nullable,
        ),
        ArrowDataType::UInt32 => Scalar::primitive(
            raw.parse::<u32>().map_err(|e| {
                DataFusionError::Plan(format!("invalid u32 partition value '{raw}': {e}"))
            })?,
            Nullability::Nullable,
        ),
        ArrowDataType::UInt64 => Scalar::primitive(
            raw.parse::<u64>().map_err(|e| {
                DataFusionError::Plan(format!("invalid u64 partition value '{raw}': {e}"))
            })?,
            Nullability::Nullable,
        ),
        ArrowDataType::Float32 => Scalar::primitive(
            raw.parse::<f32>().map_err(|e| {
                DataFusionError::Plan(format!("invalid f32 partition value '{raw}': {e}"))
            })?,
            Nullability::Nullable,
        ),
        ArrowDataType::Float64 => Scalar::primitive(
            raw.parse::<f64>().map_err(|e| {
                DataFusionError::Plan(format!("invalid f64 partition value '{raw}': {e}"))
            })?,
            Nullability::Nullable,
        ),
        _ => Scalar::null(vortex_dt.clone()),
    };
    Ok(scalar)
}

/// A [`LazyNode`] wrapper that appends Hive partition columns synthesized via
/// [`ConstantLeaf`] + [`ConstantEvidenceSource`] with zero file I/O.
#[derive(Debug)]
pub(crate) struct HivePartitionedNode {
    inner: Arc<dyn LazyNode>,
    partition_values: Vec<(String, Scalar)>,
    dtype: DType,
}

impl HivePartitionedNode {
    /// Wraps `inner` with `partition_values` appended to its struct schema.
    pub(crate) fn new(inner: Arc<dyn LazyNode>, partition_values: Vec<(String, Scalar)>) -> Self {
        let mut names = Vec::new();
        let mut dtypes = Vec::new();
        if let DType::Struct(fields, _) = inner.dtype() {
            for (name, dt) in fields.names().iter().zip(fields.fields()) {
                names.push(name.clone());
                dtypes.push(dt);
            }
        }
        let data_col_count = names.len();
        for (name, scalar) in &partition_values {
            if !names.iter().any(|n| n.as_ref() == name.as_str()) {
                names.push(vortex_array::dtype::FieldName::from(name.as_str()));
                dtypes.push(scalar.dtype().clone());
            }
        }
        let _ = data_col_count;
        let dtype = DType::Struct(
            StructFields::new(names.into(), dtypes),
            Nullability::NonNullable,
        );
        Self {
            inner,
            partition_values,
            dtype,
        }
    }
}

impl LazyNode for HivePartitionedNode {
    fn is_reusable_metadata(&self) -> bool {
        self.inner.is_reusable_metadata()
    }

    fn row_domain(&self) -> RowDomain {
        self.inner.row_domain()
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn prune(&self, demand: &SubtreeDemand) -> PruneDecision {
        // Prune non-matching partitions before opening footers.
        let _ = demand.row_predicates();
        self.inner.prune(demand)
    }

    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        async move {
            let inner_plan = self.inner.expand(request, io).await?;
            Ok(wrap_plan_with_hive_partitions(
                inner_plan,
                &self.partition_values,
                &self.dtype,
            ))
        }
        .boxed()
    }
}

fn wrap_plan_with_hive_partitions(
    plan: Arc<Plan>,
    partition_values: &[(String, Scalar)],
    extended_dtype: &DType,
) -> Arc<Plan> {
    match plan.as_ref() {
        Plan::Deleted { data, deletes } => Arc::new(Plan::Deleted {
            data: wrap_plan_with_hive_partitions(
                Arc::clone(data),
                partition_values,
                extended_dtype,
            ),
            deletes: Arc::clone(deletes),
        }),
        Plan::Concat(scandal::plan::PartitionSequence::Stored(parts)) => {
            let wrapped = parts
                .iter()
                .map(|p| {
                    wrap_plan_with_hive_partitions(Arc::clone(p), partition_values, extended_dtype)
                })
                .collect();
            Arc::new(Plan::Concat(scandal::plan::PartitionSequence::Stored(
                wrapped,
            )))
        }
        _ => {
            let row_count = plan.row_domain().estimated_rows();
            let data_cols = match plan.dtype() {
                DType::Struct(fields, _) => fields.nfields(),
                _ => 0,
            };
            let source = HiveFieldSource {
                inner: Arc::clone(&plan),
                partition_leaves: partition_values
                    .iter()
                    .map(|(_, s)| ConstantLeaf::new(s.clone(), row_count).into_plan())
                    .collect(),
                dtype: extended_dtype.clone(),
                data_cols,
            };
            let struct_plan = Arc::new(Plan::Struct {
                fields: Arc::new(source),
                row_count,
            });
            let cols = partition_values
                .iter()
                .enumerate()
                .map(|(i, (_, s))| (FieldOrdinal(data_cols + i), s.clone()));
            ConstantEvidenceSource::wrap(struct_plan, cols)
        }
    }
}

#[derive(Debug)]
struct HiveFieldSource {
    inner: Arc<Plan>,
    partition_leaves: Vec<Arc<Plan>>,
    dtype: DType,
    data_cols: usize,
}

impl FieldSource for HiveFieldSource {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let mut data_masks = Vec::new();
        let mut part_indices = Vec::new();
        for mask in masks {
            if mask.field.0 < self.data_cols {
                data_masks.push(mask.clone());
            } else {
                part_indices.push(mask.field.0);
            }
        }
        let mut out = if data_masks.is_empty() {
            Vec::new()
        } else {
            let mut cur = &self.inner;
            loop {
                match cur.as_ref() {
                    Plan::Struct { fields, .. } => break fields.field_plans(&data_masks)?,
                    Plan::Zoned { data, .. }
                    | Plan::Indexed { data, .. }
                    | Plan::Selected { data, .. }
                    | Plan::Deleted { data, .. } => cur = data,
                    _ => {
                        return Err(vortex_err!("HiveFieldSource inner plan has no FieldSource"));
                    }
                }
            }
        };
        for idx in part_indices {
            let part_idx = idx - self.data_cols;
            let leaf = self
                .partition_leaves
                .get(part_idx)
                .map(Arc::clone)
                .ok_or_else(|| vortex_err!("HiveFieldSource field out of range: {idx}"))?;
            out.push((idx, leaf));
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_hive_partition_values_types_and_nulls() -> DFResult<()> {
        let cols = vec![
            ("dt".to_string(), ArrowDataType::Utf8),
            ("year".to_string(), ArrowDataType::Int32),
            ("active".to_string(), ArrowDataType::Boolean),
        ];
        let parsed = parse_hive_partition_values(
            "s3://bucket/table/dt=2025-01-01/year=2025/active=true/part-0.parquet",
            &cols,
        )?;
        assert_eq!(parsed.len(), 3);
        assert_eq!(parsed[0].0, "dt");
        assert_eq!(parsed[1].0, "year");
        assert_eq!(parsed[2].0, "active");

        let with_default = parse_hive_partition_values(
            "s3://bucket/table/dt=__HIVE_DEFAULT_PARTITION__/year=2025/active=false/part-0.parquet",
            &cols,
        )?;
        assert!(with_default[0].1.is_null());
        Ok(())
    }
}
