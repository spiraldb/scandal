//! A device cursor usually offers one operation, and workers take prefixes when a grouped handoff offers several row pieces.
use crate::condition::Dictionary;
use super::{Book,Bytes,Engine,Goal,ConditionId,Lattice,Output,Shape,ZoneTable};
use scandal::kernel::AccumulatorSet;
use scandal::kernel::group_by::group_by_field_names;
use scandal_next_core::cursor::{Cursor,Slot,Stretch};
use std::sync::{Arc,OnceLock};
use std::task::Poll;
use vortex_array::ArrayRef;
mod pages;
mod planning;
use planning::{selected,covering};
use pages::page_at;
use arc_swap::ArcSwapOption;
use scandal_next_core::{Bank,Worker};
use scandal_next_core::seam::{Decl,Failure};
use crate::plan::{ColumnPlan,Span};
use parking_lot::Mutex;
use scandal::kernel::RowSet;
use std::ops::Range;
use vortex_buffer::ByteBuffer;
use crate::scan::Config;
use vortex_error::VortexResult;

#[cfg(test)]
mod tests;

type Read<'a> = dyn Fn(Span) -> Option<ByteBuffer> + 'a;
type Decoded = Mutex<Option<(RowSet,ArrayRef,Option<(ConditionId,RowSet)>)>>;
type User = (Option<ConditionId>,usize);
type Page = Slot<Decoded,User>;
type Facts = (RowSet,Vec<ConditionId>,Vec<u64>);
type Decision = Stretch<RowSet,Decoded,User>;
use device::records::Counts;
type Column = (Decl,Arc<ColumnPlan>,Arc<[Page]>,OnceLock<Arc<Dictionary>>,Counts);
use device::Strip;
type Seat = (Option<AccumulatorSet>,scandal::kernel::group_by::GroupScratch,Vec<(Goal,u64,u64,u64)>);

impl Lattice {
    /// Image host. Reads complete in the issuing call, on the same device path.
    pub fn drive_cursors(self, workers:usize, ring:impl Fn(usize)+Send+Sync+'static,
        read:impl Fn(Span)->ByteBuffer+Sync+Send+'static, (memory,reads):(usize,usize),
    ) -> VortexResult<Vec<Box<device::Drive>>> {
        let mut config = Config::new(self.ctx.session().clone());
        config.workers = workers;
        config.objects = self.sources.clone();
        let objects = config.objects.clone();
        config.bank = Some(crate::scan::Bank::new(memory,reads,move |jobs| {
            for job in jobs {
                let name = job.name();
                let object = objects.iter().position(|o| o.name==name.object && o.revision==name.revision).unwrap();
                let begun = std::time::Instant::now();
                let bytes = read(Span { object:object as _,offset:job.span().bytes.start,len:job.span().len().try_into().unwrap() });
                // On the clock of whoever issued it.
                let start = job.issued_ns();
                job.take(start).complete(Ok(Bytes(bytes)),start+begun.elapsed().as_nanos() as u64);
            }
        }));
        Ok(self.drive(config,false,ring)?.0.into_iter().collect())
    }
}

#[path = "../device/mod.rs"]
pub(crate) mod device;
