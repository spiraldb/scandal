//! Replay the original catalogue through the new engine's worker and device boundary.
#![allow(clippy::unwrap_used, clippy::panic)]

#[path = "../world/mod.rs"]
mod world;
mod contracts;
mod demand;
mod failure;
mod hardest;
mod memory;
mod random;
mod wait;

use world::*;
