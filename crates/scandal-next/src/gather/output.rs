//! Each output column has one destination per input ordinal. Keep a
//! single reference to a decoded array per batch using it.
use super::*;
use crate::decode::{backing::{self, Backing}, lists};
use scandal_next_core::work::Charge;
use std::sync::atomic::AtomicUsize;
use vortex_array::{ArrayRef, IntoArray, builtins::ArrayBuiltins, arrays::{PrimitiveArray, StructArray}, validity::Validity};

type Value = (ArrayRef, Arc<Vec<Backing>>);

#[derive(Default, Clone)]
struct Column {
    parts: Vec<Value>,
    sources: Vec<u32>,
    indices: Vec<u64>,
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
    pub fn missing(&self) -> &[u32] { &self.missing }
}

impl Batch {
    pub fn new(id: u64, positions: Arc<[u64]>, g: &Gather) -> Self {
        let columns = g.columns.len();
        let size = size_of::<Self>() + columns * size_of::<Mutex<Column>>();
        let mut receipt = g.io.memory.empty();
        let unfunded = if receipt.extend(size) { 0 } else { size };
        Self {
            _receipt: receipt, unfunded,
            id, left: (positions.len() * columns).into(), positions,
            output: Default::default(), admitted: false.into(), cancelled: false.into(),
            blocks: Default::default(), credit: Default::default(),
            missing: Default::default(),
            columns: (0..columns).map(|_| Mutex::default()).collect(),
        }
    }

    pub(super) fn exclude(self: &Arc<Self>, g: &Gather, ordinal: u32) {
        self.missing.lock().push(ordinal);
        if self.left.fetch_sub(g.columns.len(), AcqRel) == g.columns.len() {
            g.ready.push(Ready::Batch(Arc::downgrade(self)));
        }
    }

    pub(super) fn put(&self, col: usize, value: &Value, hits: &[Hit]) {
        let mut dest = self.columns[col].lock();
        if dest.indices.is_empty() {
            dest.sources.resize(self.positions.len(), 0);
            dest.indices.resize(self.positions.len(), 0);
        }
        for hit in hits {
            dest.sources[hit.ordinal as usize] = dest.parts.len() as u32;
            dest.indices[hit.ordinal as usize] = hit.lane;
        }
        dest.parts.push(value.clone());
    }

    // The last block builds the output. A stalled consumer need only
    // retain the delivered arrays, never the scatter maps or blocks.
    pub fn publish(self: &Arc<Self>, g: &Gather) -> VortexResult<()> {
        let old = std::mem::take(&mut *self.blocks.lock());
        drop(old);
        let epoch = g.epoch.load(Acquire);
        let mut missing = self.missing.lock().clone();
        missing.sort_unstable();
        let mut inputs = vec![];
        let mut ctx = g.ctx.clone();
        let schema = g.plan.dtype().as_struct_fields();
        let mut arrays = vec![];
        let mut names = vec![];
        for (&i, col) in g.columns.iter().zip(&self.columns) {
            let dtype = schema.field_by_index(i).unwrap();
            names.push(schema.names()[i].clone());
            let Column { parts, mut indices, mut sources } = col.lock().clone();
            let array = if parts.is_empty() {
                lists::empty(&dtype)
            } else {
                if !missing.is_empty() {
                    let mut out = 0;
                    let mut skip = missing.iter().copied().peekable();
                    for i in 0..indices.len() {
                        if skip.next_if_eq(&(i as u32)).is_none() {
                            indices[out] = indices[i];
                            sources[out] = sources[i];
                            out += 1;
                        }
                    }
                    indices.truncate(out);
                    sources.truncate(out);
                }
                let parts = parts.into_iter().map(|(a, b)| {
                    inputs.extend(b.iter().cloned());
                    a
                }).collect::<Vec<_>>();
                // The destination already knows its source and lane. A
                // chunked take would sort them back into source order.
                let lanes = PrimitiveArray::from_iter(indices).into_array();
                let taken = if parts.len() == 1 {
                    parts[0].clone().take(lanes)?
                } else {
                    PrimitiveArray::from_iter(sources).into_array().interleave(parts, lanes)?
                };
                // A take can create new indirections, including constant children.
                block::compact(taken, &mut ctx)?
            };
            arrays.push(array);
        }
        let array = StructArray::try_new(
            names.into(), arrays, self.positions.len() - missing.len(), Validity::NonNullable,
        )?.into_array();
        let mut credit = self.credit.lock().take().unwrap_or_else(|| g.io.memory.empty());
        let job = Ready::Batch(Arc::downgrade(self));
        let bytes = missing.capacity() * size_of::<u32>();
        let Some(ordinals) = credit.split(bytes).or_else(|| g.storage(bytes, &job)) else {
            g.park(job, epoch);
            return Ok(());
        };
        let Some((_, backing)) = backing::retain::<User>(credit, &array, &inputs, &[], |n| g.storage(n, &job)) else {
            g.park(job, epoch);
            return Ok(());
        };
        for col in &self.columns {
            let retired = std::mem::take(&mut *col.lock());
            drop(retired);
        }
        *self.output.lock() = Some(Delivery { id: self.id, missing, _ordinals: ordinals, array: backing::export(array, &backing)? });
        (g.notify)();
        Ok(())
    }
}
