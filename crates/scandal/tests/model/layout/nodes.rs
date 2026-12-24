//! Plan-facing leaves, field tables, zone sources and lazy files.

use std::sync::Arc;

use futures::future::BoxFuture;
use scandal::compile::ZoneStats;
use scandal::compile::evidence::ZoneFacts;
use scandal::format::ExpansionRequest;
use scandal::io::{FetchPriority, IoIntent, IoRequest, ReadTarget};
use scandal::plan::{
    AggRequest, BoundExpression, DecodeContext, ExpansionScope, FieldMask, FieldMaskExt,
    FieldSource, IoContext, LazyNode, LeafNode, MetadataRequest, Plan, ReadBuffers, RowSet,
    ZoneBounds, ZoneSource,
};
use vortex_array::ArrayRef;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::codec::{Field, array, parse};

pub(super) const FOOTER: &[u8] = b"OPEN";

#[derive(Debug)]
pub(super) struct Page {
    pub(super) target: ReadTarget,
    pub(super) field: Field,
    pub(super) dtype: DType,
    pub(super) count: usize,
}

impl LeafNode for Page {
    fn row_count(&self) -> u64 {
        self.count as u64
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn reads(
        &self,
        rows: &RowSet,
        _: &scandal::plan::ReadBuffers,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<scandal::plan::ReadDiscovery> {
        if !rows.is_empty() {
            out.push(IoRequest::new(
                self.target,
                IoIntent::Fetch(FetchPriority::Normal),
            ));
        }
        Ok(scandal::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        _: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        let mut selected = Vec::new();
        if !rows.is_empty() {
            let bytes = bufs
                .get(&self.target)
                .ok_or_else(|| vortex_err!("missing page {:?}", self.target))?
                .as_host();
            let cells = parse(self.field, bytes.as_slice())?;
            if cells.len() != self.count {
                vortex_bail!("wrong page size for {:?}", self.target);
            }
            for run in rows.to_runs_vec() {
                if run.end > self.row_count() {
                    vortex_bail!("row range {run:?} exceeds page {:?}", self.target);
                }
                let to = |x: u64| usize::try_from(x).map_err(|_| vortex_err!("row"));
                selected.extend_from_slice(&cells[to(run.start)?..to(run.end)?]);
            }
        }
        Ok(array(self.field, selected))
    }
}

#[derive(Debug)]
pub(super) struct Fields {
    pub(super) dtype: DType,
    pub(super) columns: Vec<Arc<Plan>>,
}

impl FieldSource for Fields {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        Ok(masks
            .resolve_struct_indices(&self.dtype)
            .into_iter()
            .map(|i| (i, Arc::clone(&self.columns[i])))
            .collect())
    }
}

/// Exact statistics for every column, over the child's physical rows.
#[derive(Debug)]
pub(super) struct Zones {
    pub(super) bounds: ZoneBounds,
    pub(super) facts: Vec<(BoundExpression, Arc<ZoneFacts>)>,
}

impl ZoneSource for Zones {
    fn zone_bounds(&self) -> ZoneBounds {
        self.bounds.clone()
    }

    fn resident_proof_column(
        &self,
        input: Option<&BoundExpression>,
    ) -> VortexResult<Option<scandal::compile::evidence::ProofColumn>> {
        Ok(self
            .facts
            .iter()
            .find(|(e, _)| Some(e) == input)
            .map(|(_, f)| scandal::compile::evidence::ProofColumn::Facts(Arc::clone(f))))
    }
}

/// Opens its child after reading a footer through the scan's own I/O.
#[derive(Debug)]
pub(super) struct Open {
    pub(super) plan: Arc<Plan>,
    pub(super) target: ReadTarget,
    pub(super) opaque: bool,
    /// What the footer reports before opening: exact rows or an estimate.
    pub(super) domain: scandal::RowDomain,
    /// Rows and per-column statistics of each footer row group.
    pub(super) groups: Vec<(u64, Vec<ZoneStats>)>,
}

impl Open {
    /// Like a file format's footer summary: answer each row group from its
    /// statistics, then combine the groups with the request's merge law.
    fn summary(&self, req: &AggRequest) -> Option<Scalar> {
        let request = MetadataRequest::Exact(req.clone());
        if self.groups.is_empty() {
            return None;
        }
        if request.input().is_none() {
            let rows = self.groups.iter().map(|g| g.0).sum();
            return request.metadata_partial(None, rows, None);
        }
        let field = request.physical_field(self.dtype())?.0.checked_sub(1)?;
        let fields = self.dtype().as_struct_fields_opt()?;
        let dtype = fields.field_by_index(field + 1)?;
        let answers = self.groups.iter().map(|(rows, stats)| {
            request.metadata_partial(Some(&stats[field]), *rows, Some(&dtype))
        });
        request.combine_summaries(answers)
    }
}

impl LazyNode for Open {
    fn metadata_query(
        &self,
        req: &scandal::plan::MetadataRequest,
        max_summaries: Option<usize>,
    ) -> Option<Scalar> {
        let scandal::plan::MetadataRequest::Exact(agg) = req else {
            return None;
        };
        if max_summaries.is_some_and(|max| self.groups.len() > max) {
            return None;
        }
        self.summary(agg)
    }

    fn expansion_scope(&self) -> ExpansionScope {
        if self.opaque {
            ExpansionScope::Independent
        } else {
            ExpansionScope::Inherited
        }
    }

    fn row_domain(&self) -> scandal::RowDomain {
        self.domain
    }

    fn dtype(&self) -> &DType {
        self.plan.dtype()
    }

    fn expand<'a>(
        &'a self,
        _: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        Box::pin(async move {
            let buffers = io.fetch([self.target]).await?;
            let footer = buffers
                .get(&self.target)
                .ok_or_else(|| vortex_err!("missing footer"))?;
            if footer.as_host().as_slice() != FOOTER {
                vortex_bail!("wrong footer at {:?}", self.target);
            }
            Ok(Arc::clone(&self.plan))
        })
    }
}
