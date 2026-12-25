//! Toy format, deterministic simulator, threaded host and oracle for the scan loop. See `sim/*.rs`.
//!
//! `SIM_SEED` and `SIM_CASES` select oracle cases. `lookahead_study` is ignored by default.
#![allow(dead_code)]

#[path = "sim/directory.rs"]
mod directory;
#[path = "sim/driver.rs"]
mod driver;
#[path = "sim/evidence.rs"]
mod evidence;
#[path = "sim/merge.rs"]
mod merge;
#[path = "sim/naive.rs"]
mod naive;
#[path = "sim/oracle.rs"]
mod oracle;
#[path = "sim/study.rs"]
mod study;
#[path = "sim/table.rs"]
mod table;
#[path = "sim/threads.rs"]
mod threads;
#[path = "sim/toy.rs"]
mod toy;
