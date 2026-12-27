//! Each output column has one destination per input ordinal. Keep a
//! single reference to a decoded array per batch using it.
use super::*;
use crate::decode::{backing::{self, Backing}, lists};
use scandal_next_core::work::Charge;
use std::sync::atomic::AtomicUsize;
use vortex_array::{ArrayRef, Canonical, IntoArray, arrays::{ChunkedArray, PrimitiveArray, StructArray}, validity::Validity};

type Value = (ArrayRef, Arc<Vec<Backing>>);

#[derive(Default)]
struct Column {
    parts: Vec<Value>,
    len: u64,
    indices: Vec<u64>,
}

pub(super) struct Batch {
    _receipt: Charge,
    pub id: u64,
    pub positions: Arc<[u64]>,
    pub output: Mutex<Option<Delivery>>,
    pub admitted: AtomicBool,
    pub left: AtomicUsize,
    pub blocks: Mutex<Vec<Arc<Block>>>,
    pub credit: Mutex<Option<Charge>>,
    columns: Vec<Mutex<Column>>,
}

/// Hold the delivery through the last use of its values.
pub struct Delivery {
    pub id: u64,
    pub array: ArrayRef,
    _backing: Vec<Backing>,
}

impl Batch {
    pub fn new(id: u64, positions: Arc<[u64]>, g: &Gather) -> Self {
        let columns = g.columns.len();
        Self {
            _receipt: g.storage(size_of::<Self>() + columns * size_of::<Mutex<Column>>()),
            id, left: (positions.len() * columns).into(), positions,
            output: Default::default(), admitted: false.into(),
            blocks: Default::default(), credit: Default::default(),
            columns: (0..columns).map(|_| Mutex::default()).collect(),
        }
    }

    pub fn put(&self, col: usize, value: &Value, hits: &[Hit]) {
        let mut dest = self.columns[col].lock();
        if dest.indices.is_empty() {
            dest.indices.resize(self.positions.len(), 0);
        }
        for hit in hits {
            dest.indices[hit.ordinal as usize] = dest.len + hit.lane;
        }
        dest.len += value.0.len() as u64;
        dest.parts.push(value.clone());
    }

    // The last block builds the output. A stalled consumer need only
    // retain the delivered arrays, never the scatter maps or blocks.
    pub fn publish(&self, g: &Gather) -> VortexResult<()> {
        self.blocks.lock().clear();
        let mut inputs = vec![];
        let mut ctx = g.ctx.clone();
        let schema = g.plan.dtype().as_struct_fields();
        let mut arrays = vec![];
        let mut names = vec![];
        for (&i, col) in g.columns.iter().zip(&self.columns) {
            let dtype = schema.field_by_index(i).unwrap();
            names.push(schema.names()[i].clone());
            let Column { parts, indices, .. } = std::mem::take(&mut *col.lock());
            let array = if parts.is_empty() {
                lists::empty(&dtype)
            } else {
                let parts = parts.into_iter().map(|(a, b)| {
                    inputs.extend(b.iter().cloned());
                    a
                }).collect::<Vec<_>>();
                ChunkedArray::try_new(parts, dtype)?.into_array()
                    .take(PrimitiveArray::from_iter(indices).into_array())?
                    .execute::<Canonical>(&mut ctx)?.into_array()
            };
            arrays.push(array);
        }
        let array = StructArray::try_new(
            names.into(), arrays, self.positions.len(), Validity::NonNullable,
        )?.into_array();
        let credit = self.credit.lock().take().unwrap();
        let (_, backing) = backing::retain::<User>(credit, &array, &inputs, &[]);
        *self.output.lock() = Some(Delivery { id: self.id, array, _backing: backing });
        (g.notify)();
        Ok(())
    }
}
