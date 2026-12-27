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
mod lists;
pub(crate) mod unnest;
mod planning;
use planning::{selected,covering};
use pages::page_at;
pub(crate) use pages::Arrived;
use arc_swap::ArcSwapOption;
use scandal_next_core::{Bank,Worker};
use scandal_next_core::seam::Failure;
use crate::plan::{ColumnPlan,Span};
use parking_lot::Mutex;
use scandal::kernel::RowSet;
use std::ops::Range;
use vortex_buffer::ByteBuffer;
use crate::scan::Config;
use vortex_error::VortexResult;

#[cfg(test)]
mod tests;
#[cfg(test)]
mod fallible;
#[cfg(test)]
mod listed;

type Read<'a> = dyn Fn(Span) -> Option<ByteBuffer> + 'a;
type Decoded = Mutex<Option<(RowSet,ArrayRef,Option<(ConditionId,RowSet)>)>>;
type User = (Option<ConditionId>,usize);
type Page = Slot<Decoded,User>;
/// The rows still live, the tests to come, what they saw of advice, and why the rows end early under a limit.
type Facts = (RowSet,Vec<ConditionId>,Vec<u64>,Option<vortex_error::VortexError>);
type Decision = Stretch<RowSet,Decoded,User>;
use device::records::Counts;
type Column = (usize,Arc<ColumnPlan>,Arc<[Page]>,OnceLock<Arc<Dictionary>>,Counts);
use device::Strip;
type Seat = (Option<(u64,AccumulatorSet)>,scandal::kernel::group_by::GroupScratch,Vec<(Goal,u64,u64,u64)>);

impl Lattice {
    /// Image host. Reads complete in the issuing call, on the same device path.
    pub fn drive_cursors(self, workers:usize, ring:impl Fn(usize)+Send+Sync+'static,
        read:impl Fn(Span)->ByteBuffer+Sync+Send+'static, budget:Option<(usize,usize)>,
    ) -> VortexResult<Vec<Box<device::Drive>>> {
        let mut config = Config::new(self.ctx.session().clone());
        config.workers = workers;
        if let Some((memory,reads)) = budget { config.memory = memory; config.reads = reads; }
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
        Ok(self.drive(config,false,true,ring)?.0.into_iter().collect())
    }
}

#[path = "../device/mod.rs"]
pub(crate) mod device;
