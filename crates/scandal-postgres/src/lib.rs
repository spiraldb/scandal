//! PostgreSQL `RowSpace::Sparse` reference format adapter (`DESIGN.md` §5, `R8`).
//!
//! Demonstrates zero-pin heap page unpacking over 225× sparse TIDs (`stride = 225`),
//! skipping `LP_REDIRECT` HOT redirects & dead tuples via `Plan::Deleted`, BRIN
//! `BoundedMin`/`Max` zone pruning, and lazy post-filter detoasting of 18-byte `ToastRef`s.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::FutureExt;
use futures::future::BoxFuture;
use vortex_array::arrays::{PrimitiveArray, VarBinViewArray};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::VortexResult;

use scandal::compile::ZoneStats;
use scandal::kernel::RowSet;
use scandal::plan::{
    AggOp, AggSpec, ColMask, DeleteSource, EvalCx, FieldId, FieldTable, IoCx, IoRequest, LeafNode,
    Plan, ReadBuffers, RowSpace, StatExpr, StatOp, Summary, ZoneBounds, ZoneMask, ZoneSource,
};

/// PostgreSQL line-pointer (`ItemIdData`) state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ItemIdFlags {
    Unused,
    Normal,
    Redirect,
    Dead,
}

/// 18-byte external TOAST pointer (`varatt_external`) or inline datum.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TuplePayload {
    Inline(String),
    ToastRef([u8; 18]),
}

/// A single tuple on a PostgreSQL heap page.
#[derive(Clone, Debug)]
pub struct HeapTuple {
    pub id: i32,
    pub payload: TuplePayload,
}

/// In-memory representation of a PostgreSQL 8 KiB heap page (`stride = 225` TIDs).
#[derive(Clone, Debug)]
pub struct HeapPage {
    pub block_num: u32,
    pub tuples: Vec<(ItemIdFlags, Option<HeapTuple>)>,
}

/// External TOAST table store tracking detoast calls.
#[derive(Debug, Default)]
pub struct ToastStore {
    pub entries: Vec<([u8; 18], String)>,
    pub detoast_calls: AtomicUsize,
}

impl ToastStore {
    /// Resolves an 18-byte `ToastRef` into its detoasted string, incrementing `detoast_calls`.
    #[must_use]
    pub fn detoast(&self, ptr: &[u8; 18]) -> Option<String> {
        self.detoast_calls.fetch_add(1, Ordering::Relaxed);
        self.entries
            .iter()
            .find(|(k, _)| k == ptr)
            .map(|(_, v)| v.clone())
    }
}

/// `DeleteSource` that marks `Unused`, `Redirect` (`LP_REDIRECT`), and `Dead` (`LP_DEAD`)
/// TID slots as deleted so only `ItemIdFlags::Normal` tuples survive.
#[derive(Debug)]
pub struct PgPageDeleteSource {
    dead_mask: RowSet,
}

impl PgPageDeleteSource {
    /// Builds a `PgPageDeleteSource` marking all non-`Normal` TIDs in `0..PgHeapPageLeaf::STRIDE` as dead.
    #[must_use]
    pub fn from_page(page: &HeapPage) -> Self {
        let mut dead = Vec::new();
        for tid in 0..PgHeapPageLeaf::STRIDE {
            let idx = usize::try_from(tid).unwrap_or(usize::MAX);
            let is_normal = page
                .tuples
                .get(idx)
                .is_some_and(|(f, t)| *f == ItemIdFlags::Normal && t.is_some());
            if !is_normal {
                dead.push(tid);
            }
        }
        Self {
            dead_mask: RowSet::from_indices(dead),
        }
    }
}

impl DeleteSource for PgPageDeleteSource {
    fn initial_mask(&self) -> Option<&RowSet> {
        Some(&self.dead_mask)
    }

    fn fetch_deleted(
        &self,
        _live_rows: &RowSet,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<RowSet>> {
        std::future::ready(Ok(self.dead_mask.clone())).boxed()
    }
}

/// BRIN `BoundedMin`/`Max` zone source over PostgreSQL heap block ranges.
#[derive(Debug)]
pub struct BrinZoneSource {
    pub zone_len: u64,
    pub row_count: u64,
    pub stats: Vec<ZoneStats>,
    pub all_visible: bool,
}

impl ZoneSource for BrinZoneSource {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            zone_len: self.zone_len,
            row_count: self.row_count,
        }
    }

    fn eval_stat_expr(
        &self,
        expr: &StatExpr,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<ZoneMask>> {
        let live = self
            .stats
            .iter()
            .map(|st| match expr.op {
                StatOp::Min => st.min.is_some(),
                StatOp::Max => st.max.is_some(),
                _ => true,
            })
            .collect();
        std::future::ready(Ok(ZoneMask { live })).boxed()
    }

    fn eval_aggregate(
        &self,
        agg: &AggSpec,
        _live_zones: &ZoneMask,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Vec<Summary>>> {
        let out = self
            .stats
            .iter()
            .map(|st| match agg.op {
                AggOp::Count if self.all_visible => Summary::ExactCount(self.zone_len),
                AggOp::Min => st.min.clone().map_or(Summary::Fallback, Summary::Scalar),
                AggOp::Max => st.max.clone().map_or(Summary::Fallback, Summary::Scalar),
                _ => Summary::Fallback,
            })
            .collect();
        std::future::ready(Ok(out)).boxed()
    }
}

/// `LeafNode` for `FieldId(0)` (`id: i32`) — unpacks inline `id` with zero TOAST access.
#[derive(Debug)]
struct PgIdLeaf {
    page: Arc<HeapPage>,
    dtype: DType,
    page_reads: Arc<AtomicUsize>,
}

impl LeafNode for PgIdLeaf {
    fn row_count(&self) -> u64 {
        PgHeapPageLeaf::STRIDE
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn reads(&self, _rows: &RowSet, _out: &mut Vec<IoRequest>) {}

    fn decode(
        &self,
        rows: &RowSet,
        _bufs: &ReadBuffers,
        _cx: &mut EvalCx<'_>,
    ) -> VortexResult<ArrayRef> {
        self.page_reads.fetch_add(1, Ordering::Relaxed);
        let mut ids = Vec::with_capacity(usize::try_from(rows.len()).unwrap_or(0));
        for run in rows.to_runs_vec() {
            for tid_off in run {
                let idx = usize::try_from(tid_off).unwrap_or(usize::MAX);
                if let Some((ItemIdFlags::Normal, Some(tup))) = self.page.tuples.get(idx) {
                    ids.push(tup.id);
                }
            }
        }
        Ok(PrimitiveArray::from_iter(ids).into_array())
    }
}

/// `LeafNode` for `FieldId(1)` (`val: Utf8`) — lazily detoasts `ToastRef`s post-filter.
#[derive(Debug)]
struct PgToastValLeaf {
    page: Arc<HeapPage>,
    dtype: DType,
    toast: Arc<ToastStore>,
}

impl LeafNode for PgToastValLeaf {
    fn row_count(&self) -> u64 {
        PgHeapPageLeaf::STRIDE
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn reads(&self, _rows: &RowSet, _out: &mut Vec<IoRequest>) {}

    fn decode(
        &self,
        rows: &RowSet,
        _bufs: &ReadBuffers,
        _cx: &mut EvalCx<'_>,
    ) -> VortexResult<ArrayRef> {
        let mut vals = Vec::with_capacity(usize::try_from(rows.len()).unwrap_or(0));
        for run in rows.to_runs_vec() {
            for tid_off in run {
                let idx = usize::try_from(tid_off).unwrap_or(usize::MAX);
                if let Some((ItemIdFlags::Normal, Some(tup))) = self.page.tuples.get(idx) {
                    let s = match &tup.payload {
                        TuplePayload::Inline(v) => v.clone(),
                        TuplePayload::ToastRef(ptr) => self.toast.detoast(ptr).unwrap_or_default(),
                    };
                    vals.push(s);
                }
            }
        }
        Ok(VarBinViewArray::from_iter_str(vals).into_array())
    }
}

/// `FieldTable` over a single PostgreSQL heap page (`id` + lazy `val`).
#[derive(Debug)]
struct PgHeapPageTable {
    dtype: DType,
    id_plan: Arc<Plan>,
    val_plan: Arc<Plan>,
}

impl FieldTable for PgHeapPageTable {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn fields(&self, cols: &ColMask) -> VortexResult<Vec<(FieldId, Arc<Plan>)>> {
        let mut out = Vec::new();
        let include_id = cols.indices().is_none_or(|ids| ids.contains(&FieldId(0)));
        let include_val = cols.indices().is_none_or(|ids| ids.contains(&FieldId(1)));
        if include_id {
            out.push((FieldId(0), Arc::clone(&self.id_plan)));
        }
        if include_val {
            out.push((FieldId(1), Arc::clone(&self.val_plan)));
        }
        Ok(out)
    }
}

/// Builder for PostgreSQL `RowSpace::Sparse` (`stride = 225`) plans.
#[derive(Debug)]
pub struct PgHeapPageLeaf;

impl PgHeapPageLeaf {
    /// Standard PostgreSQL `MaxHeapTuplesPerPage` stride (`225` sparse TIDs per 8 KiB page).
    pub const STRIDE: u64 = 225;

    /// Builds a `Plan::Zoned(Plan::Concat)` over `pages` with `RowSpace::Sparse { stride: 225 }`,
    /// `Plan::Deleted` per page for `LP_REDIRECT`/`LP_DEAD` skipping, and `Plan::Struct` for
    /// late post-filter TOAST detoasting.
    #[must_use]
    pub fn build_plan(
        pages: Vec<Arc<HeapPage>>,
        brin: Arc<BrinZoneSource>,
        toast: Arc<ToastStore>,
        page_reads: Arc<AtomicUsize>,
    ) -> Arc<Plan> {
        let id_dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
        let val_dtype = DType::Utf8(Nullability::NonNullable);
        let struct_dtype = DType::struct_(
            [("id", id_dtype.clone()), ("val", val_dtype.clone())],
            Nullability::NonNullable,
        );
        let children: Vec<Arc<Plan>> = pages
            .into_iter()
            .map(|page| {
                let deletes = Arc::new(PgPageDeleteSource::from_page(&page));
                let table = Arc::new(PgHeapPageTable {
                    dtype: struct_dtype.clone(),
                    id_plan: Arc::new(Plan::Leaf(Arc::new(PgIdLeaf {
                        page: Arc::clone(&page),
                        dtype: id_dtype.clone(),
                        page_reads: Arc::clone(&page_reads),
                    }))),
                    val_plan: Arc::new(Plan::Leaf(Arc::new(PgToastValLeaf {
                        page,
                        dtype: val_dtype.clone(),
                        toast: Arc::clone(&toast),
                    }))),
                });
                let st_plan = Arc::new(Plan::Struct {
                    row_count: Self::STRIDE,
                    fields: table,
                });
                Arc::new(Plan::Deleted {
                    data: st_plan,
                    deletes,
                })
            })
            .collect();
        let concat = Arc::new(Plan::Concat {
            row_count: brin.row_count,
            dtype: struct_dtype,
            children,
            row_space: RowSpace::Sparse {
                stride: Self::STRIDE,
            },
        });
        Arc::new(Plan::Zoned {
            data: concat,
            zones: brin,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use scandal::compile::{AggKind, Blueprint, CompareMode, CompareOp, PredicateExpr};
    use scandal::io::{IoLimits, IoScheduler};
    use scandal::scan::{OrderMode, Progress, Scan, ScanAggState};
    use scandal::split::{SplitProgress, Splitter};
    use vortex_array::scalar::Scalar;

    #[test]
    fn r8_sparse_tids_brin_prune_and_lazy_toast() {
        let mut ptr1 = [0u8; 18];
        ptr1[0] = 1;
        let mut ptr2 = [0u8; 18];
        ptr2[0] = 2;

        let toast = Arc::new(ToastStore {
            entries: vec![
                (ptr1, "toasted_one".to_owned()),
                (ptr2, "toasted_two".to_owned()),
            ],
            detoast_calls: AtomicUsize::new(0),
        });

        // Page 0: 1 Normal tuple (id=10, ToastRef ptr1), 1 LP_REDIRECT, 1 LP_DEAD
        let page0 = Arc::new(HeapPage {
            block_num: 0,
            tuples: vec![
                (
                    ItemIdFlags::Normal,
                    Some(HeapTuple {
                        id: 10,
                        payload: TuplePayload::ToastRef(ptr1),
                    }),
                ),
                (ItemIdFlags::Redirect, None),
                (
                    ItemIdFlags::Dead,
                    Some(HeapTuple {
                        id: 999,
                        payload: TuplePayload::ToastRef(ptr2),
                    }),
                ),
            ],
        });
        // Page 1: 1 Normal tuple (id=200, ToastRef ptr2)
        let page1 = Arc::new(HeapPage {
            block_num: 1,
            tuples: vec![(
                ItemIdFlags::Normal,
                Some(HeapTuple {
                    id: 200,
                    payload: TuplePayload::ToastRef(ptr2),
                }),
            )],
        });

        let brin = Arc::new(BrinZoneSource {
            zone_len: PgHeapPageLeaf::STRIDE,
            row_count: PgHeapPageLeaf::STRIDE * 2,
            stats: vec![
                ZoneStats {
                    min: Some(Scalar::from(10_i32)),
                    max: Some(Scalar::from(10_i32)),
                    null_count: Some(0),
                    nan_count: Some(0),
                    is_exact: true,
                },
                ZoneStats {
                    min: Some(Scalar::from(200_i32)),
                    max: Some(Scalar::from(200_i32)),
                    null_count: Some(0),
                    nan_count: Some(0),
                    is_exact: true,
                },
            ],
            all_visible: true,
        });

        // (a) R8: RowSpace::Sparse MUST reject BrinZoneSource's ExactCount(450) even when all_visible == true
        // and count the exact 2 live tuples!
        assert!(!ScanAggState::can_pushdown(
            RowSpace::Sparse {
                stride: PgHeapPageLeaf::STRIDE
            },
            true
        ));
        let page_reads_a = Arc::new(AtomicUsize::new(0));
        let plan_a = PgHeapPageLeaf::build_plan(
            vec![Arc::clone(&page0), Arc::clone(&page1)],
            Arc::clone(&brin),
            Arc::clone(&toast),
            Arc::clone(&page_reads_a),
        );
        let bp_a = Arc::new(Blueprint::compile(
            None,
            ColMask::from_indices(vec![FieldId(0)]),
            vec![AggKind::CountStar],
            RowSpace::Sparse {
                stride: PgHeapPageLeaf::STRIDE,
            },
        ));
        let sched_a = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let scan_a = Scan::open_with_scheduler(plan_a, bp_a, sched_a, OrderMode::RowOrdered);
        let mut wa = scan_a.worker();
        for i in 0..32 {
            if matches!(wa.step((i + 1) * 1_000).expect("step"), Progress::Done) {
                break;
            }
        }
        assert_eq!(wa.agg_state().clone().finish()[0], Scalar::from(2_u64));

        // (b) BRIN BoundedMin/Max prunes Page 0 (max=10) for `id >= 100` in 0 page reads,
        // and (c) only Page 1's `ToastRef(ptr2)` is detoasted (detoast_calls == 1)!
        toast.detoast_calls.store(0, Ordering::Relaxed);
        let page_reads_b = Arc::new(AtomicUsize::new(0));
        let plan_b = PgHeapPageLeaf::build_plan(
            vec![page0, page1],
            brin,
            Arc::clone(&toast),
            Arc::clone(&page_reads_b),
        );
        let filter = PredicateExpr::Compare {
            op: CompareOp::Gte,
            mode: CompareMode::TotalOrder,
            col: FieldId(0),
            lit: Scalar::from(100_i32),
        };
        let bp_b = Arc::new(Blueprint::compile(
            Some(&filter),
            ColMask::all(),
            Vec::new(),
            RowSpace::Sparse {
                stride: PgHeapPageLeaf::STRIDE,
            },
        ));
        let sched_b = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let mut splitter = Splitter::new(plan_b, 2)
            .with_scheduler(Arc::clone(&sched_b))
            .with_blueprint(Arc::clone(&bp_b));
        let splits = loop {
            match splitter.step().expect("split") {
                SplitProgress::Done(s) => break s,
                SplitProgress::Blocked(_) => {}
            }
        };
        let mut total_live = 0usize;
        for split in splits {
            let scan_b = Scan::open_with_scheduler(
                split.plan,
                Arc::clone(&bp_b),
                Arc::clone(&sched_b),
                OrderMode::RowOrdered,
            );
            let mut wb = scan_b.worker();
            for i in 0..32 {
                match wb.step((i + 1) * 1_000).expect("step") {
                    Progress::Batch(arr) => total_live += arr.len(),
                    Progress::Done => break,
                    Progress::Yield | Progress::Blocked(_) => {}
                }
            }
        }
        assert_eq!(total_live, 1);
        assert_eq!(page_reads_b.load(Ordering::Relaxed), 1);
        assert_eq!(toast.detoast_calls.load(Ordering::Relaxed), 1);
    }
}
