//! JOIN_IDLE=prefix with join-profile writes one separate diagnostic pair.
//! Merge per-worker phase edges with the gate stream by monotonic timestamp.
use std::collections::BTreeMap;
use std::fs::{self,File};
use std::io::{BufWriter,Write};
use std::sync::Mutex;
use rustix::time::{ClockId,clock_gettime};
use scandal_next_core::timeline::Wait;

pub(super) fn clock() -> u64 {
    let t = clock_gettime(ClockId::Monotonic);
    t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
}

pub(super) fn readers() -> BTreeMap<String,u64> {
    fs::read_dir("/proc/self/task").unwrap().filter_map(|entry| {
        let path = entry.ok()?.path();
        if fs::read_to_string(path.join("comm")).ok()?.trim() != "scandal-read" { return None }
        let stats = fs::read_to_string(path.join("schedstat")).ok()?;
        Some((path.file_name()?.to_str()?.to_owned(),stats.split_whitespace().next()?.parse().ok()?))
    }).collect()
}

#[derive(Default)]
pub(super) struct Log {
    pub gate: Mutex<Vec<(u64,Wait)>>,
    pub workers: Mutex<Vec<(usize,Vec<(u64,&'static str)>)>>,
}

impl Log {
    pub fn write(&self,label:&str,prior:BTreeMap<String,u64>) {
        let mut out = BufWriter::new(File::create(format!("{label}.trace")).unwrap());
        for (id,ns) in readers() {
            // A reader may have been created just before this sample.
            let cpu = ns.saturating_sub(prior.get(&id).copied().unwrap_or(0));
            writeln!(out,"reader,{id},{cpu}").unwrap();
        }
        for (t,w) in self.gate.lock().unwrap().iter() {
            writeln!(out,"gate,{t},{},{},{},{},{},{},{},{},{},{},{},{},{}",
                w.reason,w.sleeping,w.notified,w.reads,w.flying,w.free,w.bytes,
                w.values,w.outputs,w.fresh,w.ready,w.queued,w.running).unwrap();
        }
        for (id,events) in self.workers.lock().unwrap().iter() {
            for (t,phase) in events { writeln!(out,"{id},{t},{phase}").unwrap(); }
        }
    }
}
