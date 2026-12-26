//! One immutable price book per turn. Only a closing region writes.
use super::*;
use arc_swap::ArcSwap;
use parking_lot::Mutex;
use crate::fields::Path;

type Key = (Goal,crate::condition::Generation);

pub(super) enum Sample {
    Trailer(u64),
    Filter(Key,u64,u64,u64),
    Evidence(Key,Path,Kind,u64,u64),
}

#[derive(Default)]
pub(super) struct Published {
    pub rates: ArcSwap<Book>,
    writer: Mutex<()>,
}

impl Published {
    fn update(&self, apply:impl FnOnce(&mut Book)) {
        #[cfg(test)]
        crate::ledger::LOCKS.update(|n| n+1);
        let _writer = self.writer.lock();
        let mut rates = (**self.rates.load()).clone();
        apply(&mut rates);
        self.rates.store(Arc::new(rates));
    }

    pub fn fold(&self, l:&Lattice, samples:Vec<Sample>) {
        if samples.is_empty() { return }
        self.update(|rates| {
            let current = |(goal,generation): Key| match goal {
                Goal::Test(id) | Goal::Advice(id) => generation == l.query.conditions.get(id).generation(),
                _ => true,
            };
            for sample in samples {
                match sample {
                    Sample::Trailer(width) => rates.trailer(width),
                    Sample::Filter(key,n,rejected,ns) => {
                        if current(key) { rates.filtered(key,n,rejected,ns); }
                    }
                    Sample::Evidence(key,path,kind,n,decided) => {
                        if current(key) { rates.observed(key,&path,kind,n,decided); }
                    }
                }
            }
        });
    }
}

#[cfg(test)]
impl Published {
    pub fn filtered(&self, key:Key, n:u64, rejected:u64, ns:u64) {
        self.update(|rates| rates.filtered(key,n,rejected,ns))
    }

    pub fn observed(&self, key:Key, path:&Path, kind:Kind, n:u64, decided:u64) {
        self.update(|rates| rates.observed(key,path,kind,n,decided))
    }

    pub fn expected(&self, id:ConditionId, kind:Kind) -> f64 {
        self.rates.load().expected(id,kind)
    }
}
