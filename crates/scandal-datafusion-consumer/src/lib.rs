//! An independent application with no bundled readers. Each object stores a
//! single key byte. The function's second argument selects the value offset.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::{TableFunctionArgs, TableFunctionImpl, TableProvider};
use datafusion::common::{DataFusionError, Result as DFResult, ScalarValue, plan_err};
use datafusion::logical_expr::Expr;
use futures::future::BoxFuture;
use scandal::RowDomain;
use scandal::format::{ExpansionRequest, FileFormat};
use scandal::io::{ByteRead, ObjectSpec, ReadTarget};
use scandal::plan::{
    ConstantLeaf, FieldMask, FieldMaskOps, FieldSource, IoContext, LazyNode, Plan,
};
use scandal_datafusion_adapter::{ScandalTableConfig, ScandalTableFunction, ScandalTableProvider};
use vortex_array::dtype::DType;
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexResult, vortex_err};

pub fn schema() -> SchemaRef {
    Arc::new(Schema::new(
        ["id", "val", "unused"].map(|name| Arc::new(Field::new(name, DataType::Int64, false))),
    ))
}

pub fn function(config: ScandalTableConfig) -> ScandalTableFunction {
    ScandalTableFunction::with_factory("samples", |args| {
        let [Expr::Literal(ScalarValue::Int64(Some(offset)), _)] = args.options else {
            return plan_err!("samples(path, offset) needs an integer offset");
        };
        Ok(Arc::new(SampleReader(*offset)))
    })
    .with_config(config)
    .with_extensions(["sample", "dat"])
}

/// The native table function API also handles non-file plans without a
/// path argument, a listing, or a blocking call from the planning thread.
#[derive(Debug)]
pub struct OneSample;

impl TableFunctionImpl for OneSample {
    fn call_with_args(&self, args: TableFunctionArgs) -> DFResult<Arc<dyn TableProvider>> {
        let [Expr::Literal(ScalarValue::Int64(Some(id)), _)] = args.exprs() else {
            return plan_err!("one_sample(id) needs an integer");
        };
        let sample = Sample::new(*id, 42, RowDomain::Estimated(0))
            .map_err(|err| DataFusionError::External(Box::new(err)))?;
        let provider = ScandalTableProvider::try_from_plan(
            Arc::new(Plan::Lazy(Arc::new(sample))),
            schema(),
            ScandalTableConfig::default(),
        )?;
        Ok(Arc::new(provider))
    }
}

#[derive(Debug)]
struct Key(u8);

#[derive(Debug)]
pub struct SampleReader(pub i64);

impl FileFormat for SampleReader {
    fn name(&self) -> &'static str {
        "sample"
    }
    fn extension(&self) -> &'static str {
        "sample"
    }

    fn open<'a>(
        &'a self,
        object: &'a ObjectSpec,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn LazyNode>>> {
        Box::pin(async move {
            let bound = io.bind_object(object)?;
            // The key is physical metadata shared across calls. A value depends
            // on the reader option and lives only in this provider's snapshot.
            let key = if let Some(key) = io.metadata_cache().get::<Key>(&object.identity) {
                key
            } else {
                let bytes = io
                    .fetch([ReadTarget::new(bound, ByteRead::range(0, 1))])
                    .await?;
                let entries = bytes.into_entries();
                let first = entries
                    .first()
                    .and_then(|(_, b)| b.as_host_opt())
                    .and_then(|b| b.as_slice().first())
                    .copied()
                    .ok_or_else(|| vortex_err!("missing key"))?;
                io.metadata_cache()
                    .get_or_insert_with(&object.identity, || Arc::new(Key(first)))
            };
            let id = i64::from(key.0);
            let value = id
                .checked_add(self.0)
                .ok_or_else(|| vortex_err!("offset overflow"))?;
            Ok(Arc::new(Sample::new(id, value, RowDomain::Exact(1))?) as Arc<dyn LazyNode>)
        })
    }
}

#[derive(Clone, Debug)]
pub struct Sample {
    dtype: DType,
    values: [i64; 3],
    domain: RowDomain,
}

impl Sample {
    pub fn new(id: i64, value: i64, domain: RowDomain) -> VortexResult<Self> {
        let dtype = scandal_datafusion_adapter::default_scandal_session()
            .arrow()
            .from_arrow_schema(&schema())?;
        Ok(Self {
            dtype,
            values: [id, value, 0],
            domain,
        })
    }

    pub fn plan(self) -> Arc<Plan> {
        Arc::new(Plan::Struct {
            row_count: 1,
            fields: Arc::new(self),
        })
    }
}

impl LazyNode for Sample {
    fn is_reusable_metadata(&self) -> bool {
        true
    }
    fn dtype(&self) -> &DType {
        &self.dtype
    }
    fn row_domain(&self) -> RowDomain {
        self.domain
    }
    fn expand<'a>(
        &'a self,
        _: &'a ExpansionRequest,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        Box::pin(async move { Ok(self.clone().plan()) })
    }
}

impl FieldSource for Sample {
    fn dtype(&self) -> &DType {
        &self.dtype
    }
    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        Ok(FieldMaskOps::resolve_struct_indices(&self.dtype, masks)
            .into_iter()
            .map(|idx| {
                (
                    idx,
                    ConstantLeaf::new(self.values[idx].into(), 1).into_plan(),
                )
            })
            .collect())
    }
}

#[cfg(test)]
mod tests;
