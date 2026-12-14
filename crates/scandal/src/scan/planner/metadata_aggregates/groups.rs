//! A constant group requires an exact key, including its null population.

use std::sync::LazyLock;

use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::{AggregateFnRef, AggregateFnVTableExt, NumericalAggregateOpts};
use vortex_array::dtype::{DType, PType};
use vortex_array::scalar::Scalar;

use crate::compile::ScanProgram;
use crate::plan::{AggRequest, DynamicExprUpdates};

pub(in crate::scan) struct GroupRequest<'a> {
    pub(in crate::scan) key: &'a DType,
    pub(in crate::scan) requests: Vec<AggRequest>,
}

impl<'a> GroupRequest<'a> {
    pub(in crate::scan) fn new(program: &'a ScanProgram) -> Option<Self> {
        let (keys, aggs) = program.group_by()?;
        let [key] = keys else { return None };
        if key.dtype().is_float()
            || DynamicExprUpdates::new(key).is_some()
            || (0..aggs.len()).any(|slot| !program.has_stable_aggregate_input(slot))
        {
            return None;
        }
        static FUNCTIONS: LazyLock<[AggregateFnRef; 3]> = LazyLock::new(|| {
            [
                Min.bind(NumericalAggregateOpts::default()),
                Max.bind(NumericalAggregateOpts::default()),
                Count.bind(NumericalAggregateOpts::default()),
            ]
        });
        let mut requests = Vec::with_capacity(3 + aggs.len());
        requests.extend(
            FUNCTIONS
                .iter()
                .map(|f| AggRequest::expr(key.clone(), f.clone())),
        );
        requests.extend_from_slice(aggs);
        Some(Self {
            key: key.dtype(),
            requests,
        })
    }

    pub(in crate::scan) fn aggregates(&self) -> &[AggRequest] {
        &self.requests[3..]
    }

    pub(in crate::scan) fn constant_key(
        &self,
        row_count: u64,
        min: Option<&Scalar>,
        max: Option<&Scalar>,
        count: Option<&Scalar>,
    ) -> Option<Scalar> {
        let non_null = match count {
            Some(value) if matches!(value.dtype(), DType::Primitive(PType::U64, _)) => {
                value.as_primitive_opt()?.as_::<u64>()?
            }
            None if !self.key.is_nullable() => row_count,
            _ => return None,
        };
        if non_null == 0 && self.key.is_nullable() {
            return (min.is_none_or(Scalar::is_null) && max.is_none_or(Scalar::is_null))
                .then(|| Scalar::null(self.key.clone()));
        }
        let min = min?;
        if non_null != row_count
            || min.is_null()
            || min != max?
            || !min.dtype().eq_ignore_nullability(self.key)
        {
            return None;
        }
        Some(min.clone())
    }
}
