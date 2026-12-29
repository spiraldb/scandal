//! Each output column has one destination per input ordinal. Keep a
//! single reference to a decoded array per batch using it.
use super::*;
use crate::decode::{backing, lists};
use crate::plan::Directory;
use scandal_core::work::Charge;
use std::sync::atomic::AtomicUsize;
use vortex_array::{
    ArrayRef, IntoArray,
    arrays::{ChunkedArray, Primitive, PrimitiveArray, StructArray, VarBinView},
    builders::{ArrayBuilder, VarBinViewBuilder},
    builtins::ArrayBuiltins,
    match_each_native_ptype,
    validity::Validity,
};
use vortex_buffer::{BitBuffer, BufferAllocatorRef};

type Parts = Arc<Vec<ArrayRef>>;

#[derive(Default)]
struct Column {
    parts: Parts,
    lanes: Arc<Vec<(u32, u64)>>,
}

pub(crate) struct Batch {
    _receipt: Charge,
    pub unfunded: usize,
    pub id: u64,
    pub positions: Arc<[u64]>,
    pub output: Mutex<Option<Delivery>>,
    pub admitted: AtomicBool,
    pub cancelled: AtomicBool,
    pub left: AtomicUsize,
    pub blocks: Mutex<Vec<Arc<Block>>>,
    pub credit: Mutex<Option<Charge>>,
    columns: Vec<Mutex<Column>>,
    missing: Mutex<Vec<u32>>,
}

/// The buffers themselves retain the credit through their last use.
pub struct Delivery {
    pub id: u64,
    pub array: ArrayRef,
    missing: Vec<u32>,
    _ordinals: Charge,
}

impl Delivery {
    /// Zero-based request ordinals omitted from the array, in ascending order.
    pub fn missing(&self) -> &[u32] {
        &self.missing
    }
}

impl Batch {
    pub(super) fn touches(&self, rows: std::ops::Range<u64>) -> bool {
        self.positions.iter().any(|r| rows.contains(r))
    }

    pub fn new(id: u64, positions: Arc<[u64]>, g: &Gather) -> Self {
        let columns = g.columns.len();
        let size = size_of::<Self>() + columns * size_of::<Mutex<Column>>();
        let mut receipt = g.io.memory.empty();
        let unfunded = if receipt.extend(size) { 0 } else { size };
        Self {
            _receipt: receipt,
            unfunded,
            id,
            left: (positions.len() * columns.max(1)).into(),
            positions,
            output: Default::default(),
            admitted: false.into(),
            cancelled: false.into(),
            blocks: Default::default(),
            credit: Default::default(),
            missing: Default::default(),
            columns: (0..columns).map(|_| Mutex::default()).collect(),
        }
    }

    pub(super) fn exclude(self: &Arc<Self>, g: &Gather, ordinal: u32) {
        self.missing.lock().push(ordinal);
        self.complete(g, g.columns.len().max(1));
    }

    pub(super) fn complete(self: &Arc<Self>, g: &Gather, n: usize) {
        if self.left.fetch_sub(n, AcqRel) == n {
            g.ready.push(Ready::Batch(Arc::downgrade(self)));
        }
    }

    pub(super) fn put(
        &self,
        col: usize,
        value: &ArrayRef,
        hits: &[Hit],
        offset: impl Fn(u64) -> u64,
    ) {
        let mut dest = self.columns[col].lock();
        let part = dest.parts.len() as u32;
        let lanes = Arc::make_mut(&mut dest.lanes);
        if lanes.is_empty() {
            lanes.resize(self.positions.len(), (0, 0));
        }
        for hit in hits {
            lanes[hit.ordinal as usize] = (part, offset(hit.lane));
        }
        Arc::make_mut(&mut dest.parts).push(value.clone());
    }

    // The last block builds the output. A stalled consumer need only
    // retain the delivered arrays, never the scatter maps or blocks.
    pub fn publish(self: &Arc<Self>, g: &Gather) -> VortexResult<()> {
        let old = std::mem::take(&mut *self.blocks.lock());
        drop(old);
        let epoch = g.epoch.load(Acquire);
        // A failed publication released its reservation. Waking on an
        // earlier delivery does not mean the whole tail can now fit.
        // Only the promoted batch can count on getting credit.
        if self.credit.lock().is_none() && g.head.load(Acquire).cast_const() != Arc::as_ptr(self) {
            g.park(Ready::Batch(Arc::downgrade(self)), epoch);
            return Ok(());
        }
        let mut missing = self.missing.lock().clone();
        missing.sort_unstable();
        let mut ctx = g.ctx.clone();
        let schema = g.plan.dtype().as_struct_fields();
        let mut arrays = vec![];
        let mut names = vec![];
        for (&i, col) in g.columns.iter().zip(&self.columns) {
            let dtype = schema.field_by_index(i).unwrap();

            names.push(schema.names()[i].clone());
            // The last subscriber owns this column. Borrow the block
            // owners once and leave them intact for a possible retry.
            let column = std::mem::take(&mut *col.lock());
            let parts = column.parts.as_ref();
            // Keep the common lane walk exact-sized. Missing ordinals
            // are sparse and the original map must survive a credit retry.
            let live;
            let map = if missing.is_empty() {
                column.lanes.as_slice()
            } else {
                let mut skip = missing.iter().copied().peekable();
                live = column
                    .lanes
                    .iter()
                    .enumerate()
                    .filter_map(|(i, &lane)| skip.next_if_eq(&(i as u32)).is_none().then_some(lane))
                    .collect::<Vec<_>>();
                live.as_slice()
            };
            let lanes = map.iter().copied();
            let array = if parts.is_empty() {
                lists::empty(&dtype)
            } else {
                let mut masks = || {
                    parts
                        .iter()
                        .map(|a| a.validity()?.execute_mask(a.len(), &mut ctx))
                        .collect::<VortexResult<Vec<_>>>()
                };
                // The destination already knows its source and lane. A
                // chunked take would sort them back into source order.
                if matches!(dtype, DType::Utf8(_) | DType::Binary(_)) {
                    let masks = masks()?;
                    let mut out = VarBinViewBuilder::with_capacity_in(
                        dtype.clone(),
                        column.lanes.len() - missing.len(),
                        ctx.allocator().clone(),
                    );
                    // Scatter borrowed views directly. Resolving an entire
                    // buffer table per block and batch dwarfs sparse takes.
                    let values = parts
                        .iter()
                        .map(|p| p.as_opt::<VarBinView>().unwrap())
                        .collect::<Vec<_>>();
                    for (source, lane) in lanes {
                        let a = &values[source as usize];
                        let i = lane as usize;
                        if !masks[source as usize].value(i) {
                            out.append_null();
                        } else {
                            let view = &a.views()[i];
                            out.append_value(if view.is_inlined() {
                                view.as_inlined().value()
                            } else {
                                let r = view.as_view();
                                &a.buffer(r.buffer_index as usize)[r.as_range()]
                            });
                        }
                    }
                    out.finish_into_varbinview().into_array()
                } else if let DType::Primitive(ptype, _) = dtype {
                    let validity = if !dtype.is_nullable() {
                        Validity::NonNullable
                    } else if parts.iter().all(|p| {
                        matches!(p.validity(), Ok(Validity::AllValid | Validity::NonNullable))
                    }) {
                        Validity::AllValid
                    } else {
                        let masks = masks()?;
                        Validity::from(BitBuffer::collect_bool_in(
                            map.len(),
                            |i| {
                                let (s, j) = map[i];
                                masks[s as usize].value(j as usize)
                            },
                            ctx.allocator().clone(),
                        ))
                    };
                    match_each_native_ptype!(ptype, |T| {
                        primitive::<T>(parts, map, validity, ctx.allocator())
                    })
                } else {
                    let (sources, indices): (Vec<_>, Vec<_>) = lanes.unzip();
                    let parts = parts.clone();
                    let taken = if parts.len() == 1 {
                        parts[0]
                            .clone()
                            .take(PrimitiveArray::from_iter(indices).into_array())?
                    } else if dtype.is_boolean() || dtype.is_decimal() {
                        PrimitiveArray::from_iter(sources)
                            .into_array()
                            .interleave(parts, PrimitiveArray::from_iter(indices).into_array())?
                    } else {
                        // Nested types have no interleave kernel.
                        let mut end = 0;
                        let offsets = parts
                            .iter()
                            .map(|part| {
                                let start = end;
                                end += part.len() as u64;
                                start
                            })
                            .collect::<Vec<_>>();
                        let lanes = indices
                            .into_iter()
                            .zip(sources)
                            .map(|(i, s)| i + offsets[s as usize]);
                        ChunkedArray::try_new(parts, dtype)?
                            .into_array()
                            .take(PrimitiveArray::from_iter(lanes).into_array())?
                    };
                    crate::decode::prepare::compact(taken, &mut ctx)?
                }
            };
            *col.lock() = column;
            arrays.push(array);
        }
        if let Some(name) = &g.position {
            let mut skip = missing.iter().copied().peekable();
            names.push(name.clone());
            let mut positions = ctx
                .allocator()
                .with_capacity(self.positions.len() - missing.len());
            positions.extend(
                self.positions
                    .iter()
                    .enumerate()
                    .filter_map(|(i, &r)| skip.next_if_eq(&(i as u32)).is_none().then_some(r)),
            );
            arrays
                .push(PrimitiveArray::new(positions.freeze(), Validity::NonNullable).into_array());
        }
        if let Some(projection) = &g.projection {
            names = projection.iter().map(|&i| names[i].clone()).collect();
            arrays = projection.iter().map(|&i| arrays[i].clone()).collect();
        }
        let array = StructArray::try_new(
            names.into(),
            arrays,
            self.positions.len() - missing.len(),
            Validity::NonNullable,
        )?
        .into_array();
        let array = crate::decode::prepare::handoff(array, &ctx)?;
        let mut credit = self
            .credit
            .lock()
            .take()
            .unwrap_or_else(|| g.io.memory.empty());
        let job = Ready::Batch(Arc::downgrade(self));
        let bytes = missing.capacity() * size_of::<u32>();
        let Some(ordinals) = credit.split(bytes).or_else(|| g.storage(bytes, &job)) else {
            g.park(job, epoch);
            return Ok(());
        };
        let Some((_, backing)) =
            backing::retain::<User>(credit, &array, &[], &[], |n| g.storage(n, &job))
        else {
            g.park(job, epoch);
            return Ok(());
        };
        for col in &self.columns {
            let retired = std::mem::take(&mut *col.lock());
            drop(retired);
        }
        *self.output.lock() = Some(Delivery {
            id: self.id,
            missing,
            _ordinals: ordinals,
            array: backing::export(array, &backing)?,
        });
        (g.notify)();
        Ok(())
    }
}

// Resolve an announcement against the already paid blocks before opening
// children again. Only complete, aligned ranges can share an ordinal map.
impl Gather {
    pub(super) fn resident(&self) -> (Vec<(u64, u64)>, Vec<Parts>) {
        let Some(&first) = self.columns.first() else {
            return Default::default();
        };
        if self.cached.load(Relaxed) == 0 {
            return Default::default();
        }
        let held = self.recent.lock();
        if self.deletes.load(Acquire) {
            return Default::default();
        }
        let mut ranges = held.keys().filter_map(|&(col,start,end)| {
            (col==first && self.columns.iter().all(|&field| matches!(
                held.get(&(field,start,end)), Some(((Held::Column(_,rows),_),_)) if rows.len()==end-start
            ))).then_some((start,end))
        }).collect::<Vec<_>>();
        if ranges.is_empty() {
            return Default::default();
        }
        ranges.sort_unstable_by_key(|r| r.1);
        let parts = self
            .columns
            .iter()
            .map(|&field| {
                Arc::new(
                    ranges
                        .iter()
                        .map(|&(start, end)| {
                            let Held::Column(a, _) = &held[&(field, start, end)].0.0 else {
                                unreachable!()
                            };
                            a.clone()
                        })
                        .collect(),
                )
            })
            .collect();
        (ranges, parts)
    }
}

impl Batch {
    pub(super) fn route(
        self: &Arc<Self>,
        g: &Gather,
        ranges: &[(u64, u64)],
        parts: &[Parts],
    ) -> bool {
        if ranges.is_empty() || ranges.len() > u32::MAX as usize {
            return false;
        }
        let mut lanes = Vec::with_capacity(self.positions.len());
        // File-sized blocks already have a source index in each address.
        let direct = ranges.iter().enumerate().all(|(i, &(start, end))| {
            Directory::locate(start) == (i, 0) && end - start <= Directory::STRIDE
        });
        for &row in self.positions.iter() {
            let i = if direct {
                Directory::locate(row).0
            } else {
                ranges.partition_point(|r| r.1 <= row)
            };
            let Some(&(start, end)) = ranges.get(i) else {
                return false;
            };
            if !(start..end).contains(&row) {
                return false;
            }
            lanes.push((i as u32, row - start));
        }
        let lanes = Arc::new(lanes);
        for (col, source) in self.columns.iter().zip(parts) {
            *col.lock() = Column {
                parts: source.clone(),
                lanes: lanes.clone(),
            };
        }
        self.complete(g, self.positions.len() * self.columns.len());
        true
    }
}

// Keep this loop independent of the type dispatch and credit retry.
// The exact-size walk can issue independent source loads in parallel.
#[inline(never)]
fn primitive<T: vortex_array::dtype::NativePType>(
    parts: &[ArrayRef],
    lanes: &[(u32, u64)],
    validity: Validity,
    allocator: &BufferAllocatorRef,
) -> ArrayRef {
    let owners = parts
        .iter()
        .map(|p| p.as_opt::<Primitive>().unwrap())
        .collect::<Vec<_>>();
    let slices = owners.iter().map(|a| a.as_slice::<T>()).collect::<Vec<_>>();
    let mut data = allocator.with_capacity(lanes.len());
    data.extend(lanes.iter().map(|&(s, i)| slices[s as usize][i as usize]));
    PrimitiveArray::new(data.freeze(), validity).into_array()
}
