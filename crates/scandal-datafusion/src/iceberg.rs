//! Iceberg v3 partition lowering with `R7` manifest pruning and lazy Puffin Deletion Vectors (`PuffinDv`).

use std::future::poll_fn;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Poll;

use futures::future::BoxFuture;
use object_store::path::Path as ObjectPath;
use rustc_hash::FxHashMap;
use scandal::compile::{CompiledConjunct, EvidenceEvaluator, ZoneStats};
use scandal::io::{
    ByteRead, IoLimits, IoScheduler, ObjectId, ObjectIdentity, Priority, ReadBatchBuilder,
    ReadBatchStep, ReadTarget,
};
use scandal::plan::{
    AggRequest, ColMask, EvidenceSource, FieldId, FieldMaskOps, IoCx, LeafNode, Plan, RowSet,
    ZoneBounds, ZoneMask,
};
use scandal_iceberg::{PosDeleteSource, PuffinDv};
use scandal_parquet::{
    ParquetBloomStore, ParquetMetadataLoader, ParquetPlanBuilder, ParquetSchemaMap,
    ParquetStatsExtractor,
};
use scandal_vortex::{VortexPlanBuilder, VortexZonePruner};
use vortex_array::ArrayRef;
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, Field};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_buffer::Alignment;
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

use crate::provider::ScandalObjectEntry;

/// Physical file format of an Iceberg data file entry.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum IcebergDataFormat {
    /// Vortex columnar data file.
    Vortex,
    /// Apache Parquet columnar data file.
    Parquet,
}

/// Byte-range pointer to an Iceberg v3 Puffin Deletion Vector blob (`[4B len][4B magic][Roaring64][4B CRC-32]`).
#[derive(Clone, Debug)]
pub struct IcebergPuffinLocation {
    /// Object path of the `.puffin` file inside the table's `ObjectStore`.
    pub path: ObjectPath,
    /// Byte offset of the Puffin DV blob inside `path`.
    pub offset: u64,
    /// Byte length of the Puffin DV blob (`4 + body_len + 4`).
    pub length: u32,
    /// Optional known total byte size of the `.puffin` object.
    pub object_size: Option<u64>,
    /// Atomic counter incremented strictly when the Puffin DV blob is fetched via `IoScheduler`
    /// (enabling callers and tests to verify `R7`: **0 delete GETs** on pruned data files!).
    pub fetch_count: Arc<AtomicUsize>,
}

impl IcebergPuffinLocation {
    /// Creates a Puffin DV location for a standalone `.puffin` blob at offset `0`.
    #[must_use]
    pub fn whole_object(path: impl Into<ObjectPath>, length: u32) -> Self {
        Self {
            path: path.into(),
            offset: 0,
            length,
            object_size: Some(u64::from(length)),
            fetch_count: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Creates a Puffin DV location at `[offset..offset + length)` inside `path`.
    #[must_use]
    pub fn slice(path: impl Into<ObjectPath>, offset: u64, length: u32) -> Self {
        Self {
            path: path.into(),
            offset,
            length,
            object_size: None,
            fetch_count: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Attaches a shared fetch counter for observability / `R7` test assertions.
    #[must_use]
    pub fn with_fetch_counter(mut self, counter: Arc<AtomicUsize>) -> Self {
        self.fetch_count = counter;
        self
    }

    /// Returns how many times this Puffin DV was fetched from storage.
    #[must_use]
    pub fn fetches(&self) -> usize {
        self.fetch_count.load(Ordering::Acquire)
    }
}

/// A single Iceberg v3 data file entry with manifest column bounds and optional Puffin Deletion Vector.
#[derive(Clone, Debug)]
pub struct IcebergPartitionEntry {
    /// Backing columnar format (`Vortex` or `Parquet`).
    pub data_format: IcebergDataFormat,
    /// Backing data file object entry.
    pub data_file: ScandalObjectEntry,
    /// Manifest record count of `data_file` (prior to Puffin DV subtraction).
    pub row_count: u64,
    /// Optional Iceberg v3 Puffin Deletion Vector location.
    pub puffin_dv: Option<IcebergPuffinLocation>,
    /// Manifest column-level `[min, max, null_count]` bounds keyed by table [`FieldId`].
    pub bounds: FxHashMap<FieldId, ZoneStats>,
}

impl IcebergPartitionEntry {
    /// Creates a new [`IcebergPartitionEntry`].
    #[must_use]
    pub fn new(
        data_format: IcebergDataFormat,
        data_file: impl Into<ScandalObjectEntry>,
        row_count: u64,
    ) -> Self {
        Self {
            data_format,
            data_file: data_file.into(),
            row_count,
            puffin_dv: None,
            bounds: FxHashMap::default(),
        }
    }

    /// Attaches an Iceberg v3 Puffin Deletion Vector location.
    #[must_use]
    pub fn with_puffin_dv(mut self, dv: IcebergPuffinLocation) -> Self {
        self.puffin_dv = Some(dv);
        self
    }

    /// Inserts manifest column bounds (`min`, `max`, `null_count`) for `col` (`R7` 0-I/O file pruning).
    #[must_use]
    pub fn with_column_bounds(mut self, col: FieldId, stats: ZoneStats) -> Self {
        self.bounds.insert(col, stats);
        self
    }

    /// Returns `true` iff `conjuncts` prove 0 rows in this manifest entry can match (`R7`).
    #[must_use]
    pub fn is_pruned_by_manifest(
        &self,
        root_dtype: &DType,
        conjuncts: &[CompiledConjunct],
    ) -> bool {
        if self.bounds.is_empty() || conjuncts.is_empty() || self.row_count == 0 {
            return false;
        }
        let sched = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let scope = sched.scope();
        let mut sess = sched.session(&scope);
        let mut io = IoCx::new(&sched, &mut sess, Some(&scope));
        let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
        let ev = ManifestBoundsEvidence {
            row_count: self.row_count,
            root_dtype: root_dtype.clone(),
            bounds: self.bounds.clone(),
        };
        let zbounds = ev.zone_bounds();
        conjuncts.iter().any(|c| {
            c.falsify_proof.as_ref().is_some_and(|proof| {
                matches!(
                    EvidenceEvaluator::eval_compiled_proof_now(proof, &ev, &zbounds, &mut io, &mut ctx),
                    Some(Ok(mask)) if !mask.is_empty() && mask.value(0)
                )
            })
        })
    }
}

#[derive(Debug)]
struct ManifestBoundsEvidence {
    row_count: u64,
    root_dtype: DType,
    bounds: FxHashMap<FieldId, ZoneStats>,
}

impl EvidenceSource for ManifestBoundsEvidence {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            zone_len: self.row_count.max(1),
            row_count: self.row_count,
        }
    }

    fn bind_zone_stat(
        &self,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Option<ArrayRef>>> {
        let Some(fp) = FieldMaskOps::pure_field_path(input) else {
            return Box::pin(async { Ok(None) });
        };
        let col_idx = match fp.parts() {
            [Field::Name(name)] => self
                .root_dtype
                .as_struct_fields_opt()
                .and_then(|sf| sf.find(name)),
            [] if !self.root_dtype.is_struct() => Some(0),
            _ => None,
        };
        let Some(idx) = col_idx else {
            return Box::pin(async { Ok(None) });
        };
        let Some(st) = self.bounds.get(&FieldId(idx)) else {
            return Box::pin(async { Ok(None) });
        };
        let zbounds = self.zone_bounds();
        let zones = [Some(st.clone())];
        let res = ZoneStats::bind_stat_array(&zones, &zbounds, input.dtype(), agg, stat_dtype);
        Box::pin(async move { res })
    }

    fn eval_aggregate(
        &self,
        _req: &AggRequest,
        _live_zones: &ZoneMask,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Vec<Option<Scalar>>>> {
        Box::pin(async move { Ok(vec![None]) })
    }
}

#[derive(Debug)]
struct EmptyIcebergLeaf {
    dtype: DType,
}

impl LeafNode for EmptyIcebergLeaf {
    fn row_count(&self) -> u64 {
        0
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn reads(&self, _rows: &RowSet, _out: &mut Vec<scandal::io::IoRequest>) {}

    fn decode(
        &self,
        _rows: &RowSet,
        _bufs: &scandal::plan::ReadBuffers,
        _cx: &mut scandal::plan::EvalCx<'_>,
    ) -> VortexResult<vortex_array::ArrayRef> {
        Err(vortex_err!("EmptyIcebergLeaf::decode called on 0-row plan"))
    }
}

/// Lowers an [`IcebergPartitionEntry`] sans-IO through `IoScheduler`:
/// 1. Evaluates `R7` manifest bounds first — pruned files issue **0 data GETs and 0 Puffin DV GETs**.
/// 2. Opens and prunes `data_file` (`Vortex` or `Parquet`) — footer/Bloom-pruned files ALSO issue **0 Puffin DV GETs**.
/// 3. Fetches and CRC-verifies `PuffinDv` via `IoScheduler` strictly for surviving files, attaching
///    `Plan::Deleted` (`PosDeleteSource::preloaded`) inside each surviving morsel window!
#[expect(clippy::too_many_arguments)]
pub(crate) async fn open_iceberg_partition<'a>(
    entry: &'a IcebergPartitionEntry,
    data_obj_id: ObjectId,
    data_file_len: Option<u64>,
    data_identity: ObjectIdentity,
    dv_obj_id: Option<ObjectId>,
    open_cols: &'a ColMask,
    filter_cols: ColMask,
    conjuncts: &'a [CompiledConjunct],
    target_morsel_rows: Option<u64>,
    fallback_dtype: DType,
    session: &'a VortexSession,
    io: &mut IoCx<'_>,
) -> VortexResult<Arc<Plan>> {
    // Phase 1 (`R7`): 0-I/O manifest pruning BEFORE any data or Puffin DV I/O!
    if entry.is_pruned_by_manifest(&fallback_dtype, conjuncts) {
        return Ok(Arc::new(Plan::Leaf(Arc::new(EmptyIcebergLeaf {
            dtype: fallback_dtype,
        }))));
    }

    let has_dv = entry
        .puffin_dv
        .as_ref()
        .is_some_and(|dv| dv.length > 0 && dv_obj_id.is_some());

    if !has_dv {
        return match entry.data_format {
            IcebergDataFormat::Parquet => {
                ParquetPlanBuilder::new(session.clone(), data_obj_id)
                    .with_object_identity(data_identity)
                    .with_dict_pushdown_cols(filter_cols)
                    .with_target_morsel_rows(target_morsel_rows)
                    .open_pruned(data_file_len.unwrap_or(0), open_cols, conjuncts, io)
                    .await
            }
            IcebergDataFormat::Vortex => {
                let (_, plan) = VortexPlanBuilder::new(session.clone(), data_obj_id)
                    .with_object_identity(data_identity)
                    .with_target_morsel_rows(target_morsel_rows)
                    .open_pruned_sans_io(data_file_len, conjuncts, io)
                    .await?;
                Ok(plan)
            }
        };
    }

    // Phase 2: Prune at file / RowGroup / Bloom / Zone level BEFORE fetching Puffin DV (`R7`),
    // while preserving exact file-global `[0..N_file)` row ordinals for surviving RowGroups!
    match entry.data_format {
        IcebergDataFormat::Parquet => {
            let file_len = data_file_len.unwrap_or(0);
            let loader = ParquetMetadataLoader::new(data_obj_id, file_len);
            let metadata = loader.load_footer(io).await?;
            let schema_map = ParquetSchemaMap::try_new(
                &metadata,
                parquet::arrow::arrow_reader::ArrowReaderOptions::new(),
                session,
            )?;
            let tier1_rgs = ParquetStatsExtractor::prune_row_groups(
                &metadata,
                &schema_map,
                conjuncts,
                session,
            )?;
            if tier1_rgs.is_empty() {
                return Ok(Arc::new(Plan::Leaf(Arc::new(EmptyIcebergLeaf {
                    dtype: fallback_dtype,
                }))));
            }
            let bloom_store = ParquetBloomStore::new(data_obj_id, Arc::clone(&metadata));
            let surviving_rgs = bloom_store
                .prune_row_groups(&tier1_rgs, conjuncts, &schema_map, io)
                .await?;
            if surviving_rgs.is_empty() {
                return Ok(Arc::new(Plan::Leaf(Arc::new(EmptyIcebergLeaf {
                    dtype: fallback_dtype,
                }))));
            }

            let deleted_global = fetch_and_parse_dv(entry, dv_obj_id, io).await?;
            let mut rg_file_offsets = Vec::with_capacity(metadata.num_row_groups());
            let mut acc = 0_u64;
            for rg in 0..metadata.num_row_groups() {
                rg_file_offsets.push(acc);
                acc = acc
                    .saturating_add(u64::try_from(metadata.row_group(rg).num_rows()).unwrap_or(0));
            }

            let mut rg_children = Vec::with_capacity(surviving_rgs.len());
            let mut total_rows = 0_u64;
            for &rg_idx in &surviving_rgs {
                let rg_base = rg_file_offsets.get(rg_idx).copied().unwrap_or(0);
                let rg_plan = ParquetPlanBuilder::new(session.clone(), data_obj_id)
                    .with_object_identity(data_identity.clone())
                    .with_file_len(file_len)
                    .with_dict_pushdown_cols(filter_cols.clone())
                    .with_target_morsel_rows(target_morsel_rows)
                    .with_surviving_row_groups(vec![rg_idx])
                    .build_with_schema_map(Arc::clone(&metadata), schema_map.clone())?;
                total_rows = total_rows.saturating_add(rg_plan.row_count());
                if deleted_global.is_empty() {
                    rg_children.push(rg_plan);
                } else {
                    rg_children.push(attach_deletes_to_plan(&rg_plan, rg_base, &deleted_global));
                }
            }
            if rg_children.len() == 1
                && let Some(only) = rg_children.pop()
            {
                return Ok(only);
            }
            let concat_dtype = rg_children
                .first()
                .and_then(|p| crate::exec::infer_plan_dtype(p).ok())
                .unwrap_or(fallback_dtype);
            Ok(Arc::new(Plan::Concat {
                row_count: total_rows,
                dtype: concat_dtype,
                children: rg_children,
            }))
        }
        IcebergDataFormat::Vortex => {
            let builder = VortexPlanBuilder::new(session.clone(), data_obj_id)
                .with_object_identity(data_identity)
                .with_target_morsel_rows(target_morsel_rows);
            let (footer, unpruned_plan) = builder.open_sans_io(data_file_len, io).await?;
            if !conjuncts.is_empty() {
                let surv = VortexZonePruner::prune_windows(
                    &footer,
                    conjuncts,
                    &FxHashMap::default(),
                    data_obj_id,
                    session,
                    io,
                )
                .await?;
                if surv.is_empty() {
                    return Ok(Arc::new(Plan::Leaf(Arc::new(EmptyIcebergLeaf {
                        dtype: fallback_dtype,
                    }))));
                }
            }
            let deleted_global = fetch_and_parse_dv(entry, dv_obj_id, io).await?;
            if deleted_global.is_empty() {
                return Ok(unpruned_plan);
            }
            Ok(attach_deletes_to_plan(&unpruned_plan, 0, &deleted_global))
        }
    }
}

async fn fetch_and_parse_dv(
    entry: &IcebergPartitionEntry,
    dv_obj_id: Option<ObjectId>,
    io: &mut IoCx<'_>,
) -> VortexResult<RowSet> {
    let (Some(dv_loc), Some(dv_obj)) = (entry.puffin_dv.as_ref(), dv_obj_id) else {
        return Ok(RowSet::Empty);
    };
    if dv_loc.length == 0 {
        return Ok(RowSet::Empty);
    }
    dv_loc.fetch_count.fetch_add(1, Ordering::AcqRel);
    let handle = fetch_single_range(dv_obj, dv_loc.offset, dv_loc.length, io).await?;
    let host_buf = handle
        .as_host_opt()
        .ok_or_else(|| vortex_err!("Expected host buffer for Puffin DV"))?;
    PuffinDv::parse(host_buf.as_slice())
}

async fn fetch_single_range(
    object: ObjectId,
    offset: u64,
    len: u32,
    io: &mut IoCx<'_>,
) -> VortexResult<BufferHandle> {
    let mut builder = ReadBatchBuilder::with_capacity(1);
    let _ = builder.add_fetch(ReadTarget {
        object,
        read: ByteRead::Range {
            offset,
            len,
            alignment: Alignment::new(1),
        },
    });
    let sched = Arc::clone(io.scheduler());
    let batch = io.session_mut().submit_batch(builder, Priority::Pioneer);
    sched.flush(io.session_mut(), None);
    let mut handles = poll_fn(|cx| match batch.poll() {
        ReadBatchStep::Ready(res) => Poll::Ready(res),
        ReadBatchStep::Blocked(waiter) => {
            if waiter.register(cx.waker().clone()) {
                cx.waker().wake_by_ref();
            }
            Poll::Pending
        }
    })
    .await
    .map_err(|e| vortex_err!("{e}"))?;
    handles
        .pop()
        .ok_or_else(|| vortex_err!("Empty ReadBatch response for Puffin DV"))
}

/// Attaches window-local `Plan::Deleted` (`PosDeleteSource::preloaded`) inside `Plan::Indexed` /
/// `Plan::Concat` trees so zone pruning AND late materialization compose seamlessly with Puffin DVs.
fn attach_deletes_to_plan(plan: &Arc<Plan>, base_row: u64, deleted_global: &RowSet) -> Arc<Plan> {
    match plan.as_ref() {
        Plan::Concat {
            row_count,
            dtype,
            children,
        } => {
            let mut cur = base_row;
            let mut next_children = Vec::with_capacity(children.len());
            for child in children {
                let len = child.row_count();
                next_children.push(attach_deletes_to_plan(child, cur, deleted_global));
                cur = cur.saturating_add(len);
            }
            Arc::new(Plan::Concat {
                row_count: *row_count,
                dtype: dtype.clone(),
                children: next_children,
            })
        }
        Plan::Indexed { data, evidence } => Arc::new(Plan::Indexed {
            data: attach_deletes_to_plan(data, base_row, deleted_global),
            evidence: Arc::clone(evidence),
        }),
        _ => {
            let len = plan.row_count();
            if len == 0 {
                return Arc::clone(plan);
            }
            let win: Range<u64> = base_row..base_row.saturating_add(len);
            let local = slice_and_shift_deletes(deleted_global, win);
            if local.is_empty() {
                return Arc::clone(plan);
            }
            Arc::new(Plan::Deleted {
                data: Arc::clone(plan),
                deletes: Arc::new(PosDeleteSource::preloaded(local)),
            })
        }
    }
}

fn slice_and_shift_deletes(deleted_global: &RowSet, win: Range<u64>) -> RowSet {
    let intersected = deleted_global.intersect(&RowSet::from_range(win.clone()));
    if intersected.is_empty() {
        return RowSet::Empty;
    }
    if win.start == 0 {
        return intersected;
    }
    let shifted_runs: Vec<Range<u64>> = intersected
        .to_runs_vec()
        .into_iter()
        .map(|r| r.start.saturating_sub(win.start)..r.end.saturating_sub(win.start))
        .collect();
    RowSet::from_sorted_disjoint_runs(shifted_runs)
}
