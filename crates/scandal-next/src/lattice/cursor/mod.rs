//! Cursor execution over the same bound scan as the lattice control.
use super::{Lattice, Output, Shape, ZoneTable};
use scandal::kernel::AccumulatorSet;
use scandal::kernel::group_by::group_by_field_names;
use scandal::plan::IntegerSum;
use scandal_next_core::cursor::Cursor;
use std::sync::Arc;
use std::task::Poll;
use vortex_array::ArrayRef;
mod pages;
mod planning;
mod dense;
use planning::{selected,covering};
use pages::page_at;
use arc_swap::ArcSwapOption;
use super::{Book,Bytes,Engine,Goal,ConditionId};
use scandal_next_core::{Bank,Worker};
use scandal_next_core::seam::Failure;
use std::sync::atomic::{AtomicUsize,Ordering::AcqRel};
use crate::plan::{ColumnPlan,Span};
use parking_lot::Mutex;
use scandal::kernel::RowSet;
use scandal::kernel::project::execute_projected_array;
use scandal::compile::apply_bound_rebound;
use scandal_next_core::cursor::{Slot,Stretch};
use scandal_next_core::seam::Decl;
use std::ops::Range;
use std::sync::OnceLock;
use vortex_buffer::ByteBuffer;
use crate::scan::{Config,Progress};
use crossbeam_queue::SegQueue;
use vortex_error::VortexResult;

pub type Zones = Cursor<Arc<ZoneTable>, Option<AccumulatorSet>,Engine>;

impl Lattice {
    /// Whole visible, reorderable measure supplied by one resident table.
    pub fn zones(&self, workers: usize, ring: impl Fn(usize) + Send + Sync + 'static,
                 handoff_zones: usize) -> Arc<Zones> {
        assert!(self.query.conditions.is_empty() && self.query.rows.is_none());
        assert!(matches!(self.plan.shape(), Shape::Struct { .. }));
        assert_eq!(self.limit, u64::MAX);
        let Output::Aggregate { keys, requests, .. } = self.query.aggregate().unwrap() else { unreachable!() };
        assert!(keys.is_empty() && requests.len() == 1 && requests[0].func().is::<IntegerSum>());
        let field = requests[0].top_field_ordinal().unwrap();
        let table = self.plan.zone_cells(&[field],false)
            .find_map(|(_,cell)| cell.ready()?.downcast::<ZoneTable>().ok()).unwrap();
        assert_eq!(table.row_ends().last(), Some(&self.plan.rows()));
        let zones = 0..table.row_ends().len();
        Arc::new(Cursor::new((0..workers).map(|_| None).collect(), ring, table, zones, 10*handoff_zones,self.plan.rows()))
    }

    pub fn poll_zones(&self, scan: &Zones, seat: &mut Worker<Arc<Zones>>) -> Poll<Result<bool,Failure<Engine>>> {
        let Output::Aggregate { requests, .. } = self.query.aggregate().unwrap() else { unreachable!() };
        seat.run_one(|table, indices, state, _| {
            let mut ctx = self.ctx.clone();
            if state.is_none() { *state = Some(AccumulatorSet::try_new(requests)?) }
            let acc = state.as_mut().unwrap();
            let ends = table.row_ends();
            for i in indices {
                let len = ends[i] - i.checked_sub(1).map_or(0, |j| ends[j]);
                let zone = table.claim(i, &mut ctx)?;
                let partial = zone.partial(&requests[0],len,self.plan.rows()).unwrap();
                acc.merge_partial(0,&partial)?;
                let strip = Stretch::<()>::new(ends[i]-len..ends[i],Arc::default());
                strip.settle((), |_,_| unreachable!());
                scan.delivered(&strip);
            }
            Ok(())
        }, |_,_| {})
    }

    pub fn zone_partials(scan: Arc<Zones>) -> impl Iterator<Item=ArrayRef> {
        Arc::into_inner(scan).unwrap().into_seats().flatten().map(|mut state|
            state.flush_partials(group_by_field_names(0,1)).unwrap())
    }
}

#[cfg(test)]
mod tests;

type Read<'a> = dyn Fn(Span) -> ByteBuffer + Sync + 'a;
type Decoded = Mutex<Option<(RowSet,ArrayRef)>>;
type User = (Option<ConditionId>,usize);
type Page = Slot<Decoded,User>;
type Decision = Stretch<RowSet,Decoded,User>;
type Counts = Arc<[std::sync::atomic::AtomicU64;7]>;
type Column = (Decl,Arc<ColumnPlan>,Arc<[Page]>,OnceLock<VortexResult<Arc<crate::condition::Dictionary>>>,Counts);
type Strip = (Decision, Mutex<(RowSet,Vec<ConditionId>)>, AtomicUsize);
type Seat = (Option<AccumulatorSet>,Vec<ArrayRef>,Vec<(Goal,u64,u64,u64)>);

impl Lattice {
    /// Read supplies an already addressable span of the pinned image.
    /// A seat returns its arrays only after all drivers leave the scan.
    pub fn cursors(self, workers:usize, ring:impl Fn(usize)+Send+Sync+'static,
        read:impl Fn(Span)->ByteBuffer+Sync+Send+'static,
    ) -> (Vec<impl FnMut(&dyn Fn()->u64)->Poll<Result<bool,Failure<Engine>>> + Send>,
          impl FnOnce()->Vec<ArrayRef>) {
        self.drive_cursors(workers,ring,read,None,|_,_| unreachable!())
    }

    /// With a private bank, a dense group owns its allowance until the
    /// host has accepted its entire projection. Never park a half pack.
    pub fn drive_cursors(self, workers:usize, ring:impl Fn(usize)+Send+Sync+'static,
        read:impl Fn(Span)->ByteBuffer+Sync+Send+'static, bank:Option<Bank<Engine>>,
        deliver:impl Fn(u64,ArrayRef)+Send+Sync+'static,
    ) -> (Vec<impl FnMut(&dyn Fn()->u64)->Poll<Result<bool,Failure<Engine>>> + Send>,
          impl FnOnce()->Vec<ArrayRef>) {
        let mut config = Config::new(self.ctx.session().clone());
        config.workers = workers;
        if let Some(b) = &bank { config.reads = b.cursor_slots(); }
        let out = Arc::new(SegQueue::new());
        let finish = out.clone();
        config.objects = self.sources.clone();
        let objects = config.objects.clone();
        config.bank = Some(crate::scan::Bank::new(config.memory,config.reads,move |jobs| {
            for job in jobs {
                let name = job.name();
                let object = objects.iter().position(|o| o.name==name.object && o.revision==name.revision).unwrap();
                let bytes = read(Span { object:object as _,offset:job.span().bytes.start,len:job.span().len().try_into().unwrap() });
                job.take(0).complete(Ok(Bytes(bytes)),0);
            }
        }));
        let (drivers,_,_) = self.drive(config,false,ring,bank.map(|b| (b,Arc::new(deliver) as Arc<device::Deliver>))).unwrap();
        let drivers = drivers.into_iter().map(|mut drive| {
            let out = out.clone();
            move |clock:&dyn Fn()->u64| match drive(clock) {
                Ok(Progress::Output(batch)) => { out.push(batch.array); Poll::Ready(Ok(true)) }
                Ok(Progress::Continue) => Poll::Ready(Ok(true)),
                Ok(Progress::Idle) => Poll::Pending,
                Ok(Progress::Done) => Poll::Ready(Ok(false)),
                Ok(Progress::Reads(_)) => unreachable!(),
                Err(e) => Poll::Ready(Err(Failure::Format(e))),
            }
        }).collect();
        (drivers,move || std::iter::from_fn(||finish.pop()).collect())
    }

    fn handoff_rows(&self,columns:&[Column],strip:&Decision,rows:&RowSet,seat:&mut Seat) -> VortexResult<()> {
        if rows.is_empty() { return Ok(()) }
        let (input,out) = self.query.projection.as_ref().unwrap();
        let batch = input.build(rows.len() as usize,|col| selected(&columns[col],&strip.rows,rows))?;
        let mut ctx = self.ctx.clone();
        match out {
            Output::Aggregate { requests,keys,.. } => {
                assert!(keys.is_empty());
                if seat.0.is_none() { seat.0 = Some(AccumulatorSet::try_new(requests)?) }
                let acc = seat.0.as_mut().unwrap();
                acc.accumulate_batch(&batch,&mut ctx)?;
            }
            Output::Project(expr) => {
                let projected = apply_bound_rebound(batch,expr)?;
                seat.1.push(execute_projected_array(projected,&mut ctx)?);
            }
            _ => unimplemented!("unnest"),
        }
        Ok(())
    }
}

#[path = "../device/mod.rs"]
pub(crate) mod device;
