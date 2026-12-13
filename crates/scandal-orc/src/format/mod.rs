//! ORC stripe files as a [`FileFormat`]: opens a stripe's footer and `RowIndex`, answers plan-time
//! aggregates from its per-stride statistics, and plans stride-pruned scans.

pub(crate) mod column;
mod plan;
pub(crate) mod read;
mod stream;
mod zones;

#[cfg(test)]
mod tests;

use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use scandal::format::ExpandedFile;
use scandal::format::{ExpansionRequest, FileFormat, ZoneAnswerCache, ZoneAnswers, ZoneGrain};
use scandal::io::ObjectSpec;
use scandal::plan::{AggRequest, MetadataRequest, NodeIo, ValueBound};
use scandal::plan::{LazyLayout, LazyNode};
use vortex_array::dtype::{DType, Nullability};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail};

pub use self::column::{OrcColumn, OrcColumnKind};
use self::read::StripeMetadata;
use crate::OrcRowIndexZoneSource;

/// Single-stripe ORC files with a 10,000-row `RowIndex`.
#[derive(Clone, Copy, Debug, Default)]
pub struct OrcFormat;

impl FileFormat for OrcFormat {
    fn name(&self) -> &'static str {
        "orc"
    }

    fn extension(&self) -> &'static str {
        "orc"
    }

    fn open<'a>(
        &'a self,
        object: &'a ObjectSpec,
        io: &'a mut NodeIo<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn LazyNode>>> {
        async move {
            let file = OrcFile::open(object, io).await?;
            Ok(Arc::new(file) as Arc<dyn LazyNode>)
        }
        .boxed()
    }
}

/// An ORC stripe file's columns and per-stride statistics.
#[derive(Debug)]
pub struct OrcFile {
    /// The file, registered on each plan's scheduler.
    object: ObjectSpec,
    row_count: u64,
    dtype: DType,
    columns: Arc<[OrcColumn]>,
    /// Per column, its strides' statistics.
    zones: Vec<OrcRowIndexZoneSource>,
    zone_answers: ZoneAnswerCache,
}

impl OrcFile {
    /// Reads the `PostScript`, `StripeFooter` and `IndexStreams` of the file `object`,
    /// registering it on `io`'s scheduler, in two round trips.
    pub async fn open(object: &ObjectSpec, io: &mut NodeIo<'_>) -> VortexResult<Self> {
        let spec = object.clone();
        let object = io.bind_object(&spec)?;
        let StripeMetadata {
            row_count,
            columns,
            zones,
        } = StripeMetadata::read(object, io).await?;
        let dtype = DType::struct_(
            columns.iter().map(|c| (c.name.as_str(), c.dtype())),
            Nullability::NonNullable,
        );
        Ok(Self {
            object: spec,
            row_count,
            dtype,
            columns: columns.into(),
            zones,
            zone_answers: ZoneAnswerCache::default(),
        })
    }

    /// The file's columns, in order. Their [`OrcColumnKind`]s distinguish dates, which the scan
    /// emits as `i32` day numbers, from plain integers.
    #[must_use]
    pub fn columns(&self) -> &[OrcColumn] {
        &self.columns
    }
}

impl LazyNode for OrcFile {
    fn layout(&self) -> LazyLayout<'_> {
        LazyLayout::Opaque
    }

    fn is_reusable_metadata(&self) -> bool {
        true
    }

    fn has_exact_physical_rows(&self) -> bool {
        true
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn estimated_physical_rows(&self) -> u64 {
        self.row_count
    }

    fn exact_summary(&self, request: &AggRequest) -> Option<Scalar> {
        self.metadata_partial(&MetadataRequest::Exact(request.clone()))
    }

    fn value_bound(&self, request: &ValueBound) -> Option<Scalar> {
        self.metadata_partial(&MetadataRequest::Bound(request.clone()))
    }

    fn zone_aggregates(
        &self,
        requests: &[MetadataRequest],
        grain: ZoneGrain,
    ) -> Option<ZoneAnswers> {
        let col = MetadataRequest::shared_physical_field(requests, self.dtype())?;
        // Strides are both the finest zones and the ones a plan reorders.
        self.zone_answers
            .get_or_answer(requests, grain, || self.answer_zones(col, requests))
    }

    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut NodeIo<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<scandal::plan::Plan>>> {
        let planned = self.plan_for(request, io);
        async move { Ok(planned.await?.into_plan(request)) }.boxed()
    }
}

impl OrcFile {
    /// Plans the file for `request`, with what planning learned.
    fn plan_for<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut NodeIo<'_>,
    ) -> BoxFuture<'a, VortexResult<ExpandedFile>> {
        // Stripes are not placed in file rows when planned, so outside deletes cannot be sliced.
        if request.deletes().is_some() {
            return async { vortex_bail!("ORC files cannot apply deletes from outside the file") }
                .boxed();
        }
        let plan = io
            .bind_object(&self.object)
            .map(|object| self.plan_request(object, request, io));
        async move { plan }.boxed()
    }
}
