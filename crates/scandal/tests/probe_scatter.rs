//! RandomProbe row-ID timings. Run with --ignored --nocapture and set
//! SCANDAL_PROBE_REPS to change the number of rounds after warmup.

#![cfg(feature = "probe")]
#![allow(clippy::tests_outside_test_module)]

use std::sync::Arc;
use std::time::Instant;

use scandal::operator::probe::{
    RandomProbe, RandomProbeBatch, RandomProbeProgress, RandomProbeWave,
};
use scandal::plan::RowIdLeaf;
use scandal::{ColumnSelection, IoLimits, IoScheduler, Plan};
use vortex_array::ExecutionCtx;
use vortex_array::arrays::PrimitiveArray;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_session::VortexSession;

const ROWS: u64 = 65_536;
const BASE: u64 = 100_000;

#[derive(Debug, Clone, Copy)]
enum Pattern {
    Ordered,
    Reversed,
    Shuffled,
    Duplicates,
    SparseMiss,
}

impl Pattern {
    fn requests(self, width: usize) -> Vec<u64> {
        // Spread even small waves across the entire file.
        let mut ids: Vec<_> = (0..width as u64).map(|i| i * ROWS / width as u64).collect();
        match self {
            Self::Ordered => {}
            Self::Reversed => ids.reverse(),
            Self::Shuffled | Self::Duplicates | Self::SparseMiss => {
                if matches!(self, Self::Duplicates) {
                    // Eight requests per row, spread evenly across chunks.
                    for id in &mut ids {
                        *id = (*id * 8) % ROWS;
                    }
                }
                let mut seed = 0x5eed_u64;
                for i in (1..width).rev() {
                    seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                    ids.swap(i, usize::try_from(seed >> 32).unwrap_or_default() % (i + 1));
                }
                if matches!(self, Self::SparseMiss) {
                    for id in ids.iter_mut().step_by(17) {
                        *id += ROWS;
                    }
                }
            }
        }
        ids
    }
}

fn verify(batch: RandomProbeBatch, ids: &[u64], ctx: &mut ExecutionCtx) -> VortexResult<()> {
    assert_eq!(batch.wave_len, ids.len());
    assert_eq!(batch.found.len(), ids.len());
    let array = batch.batch.execute::<PrimitiveArray>(ctx)?;
    let values = array.as_slice::<u64>();
    let mut hits = 0;
    for (index, &id) in ids.iter().enumerate() {
        assert_eq!(batch.found.value(index), id < ROWS);
        if id < ROWS {
            assert_eq!(batch.request_indices[hits] as usize, index);
            assert_eq!(values[hits], BASE + id);
            hits += 1;
        }
    }
    assert_eq!(batch.request_indices.len(), hits);
    assert_eq!(values.len(), hits);
    Ok(())
}

fn measure(chunks: u64, width: usize, pattern: Pattern, reps: usize) -> VortexResult<()> {
    let chunk_rows = ROWS / chunks;
    let parts: Vec<_> = (0..chunks)
        .map(|i| RowIdLeaf::new(BASE + i * chunk_rows, chunk_rows).into_plan())
        .collect();
    let plan = Plan::from_partitions(parts[0].dtype().clone(), parts);
    let ids = pattern.requests(width);
    let waves = (4096 / width).max(1);
    let hits = ids.iter().filter(|&&id| id < ROWS).count() * waves;
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    for round in 0..=reps {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let mut probe = RandomProbe::open(Arc::clone(&plan), ColumnSelection::all(), scheduler)?;
        let mut inputs = (0..waves)
            .map(|_| RandomProbeWave::from_global_row_ids(ids.iter().copied()))
            .collect::<Vec<_>>()
            .into_iter();
        let mut output = Vec::with_capacity(waves);
        let mut tasks = 0;
        let start = Instant::now();
        loop {
            match probe.step()? {
                RandomProbeProgress::NeedInput => match inputs.next() {
                    Some(input) => probe.push_input(input)?,
                    None => probe.finish_input(),
                },
                RandomProbeProgress::Compute(work) => {
                    tasks += 1;
                    probe.complete(work.execute_with(&mut ctx))?;
                }
                RandomProbeProgress::Batch(batch) => output.push(batch),
                RandomProbeProgress::Yield => continue,
                RandomProbeProgress::Blocked(_) => vortex_bail!("resident probe stalled"),
                RandomProbeProgress::Done => break,
            }
        }
        let elapsed = start.elapsed().as_nanos();
        let stats = probe.stats();
        assert_eq!(output.len(), waves);
        assert_eq!(stats.requests_probed, (width * waves) as u64);
        assert_eq!(stats.requests_missing, (width * waves - hits) as u64);
        assert_eq!(stats.rows_emitted, hits as u64);
        for batch in output {
            verify(batch, &ids, &mut ctx)?;
        }
        if round > 0 {
            println!(
                "{chunks},{width},{pattern:?},{round},{waves},{tasks},{},{},{},{},{elapsed}",
                stats.zones_touched, stats.rows_emitted, stats.requests_missing, stats.cache_hits,
            );
        }
    }
    Ok(())
}

#[test]
#[ignore = "paired local CPU timings"]
fn probe_scatter() -> VortexResult<()> {
    let reps = std::env::var("SCANDAL_PROBE_REPS")
        .map_or(Ok(5), |s| s.parse::<usize>())
        .map_err(|_| vortex_err!("invalid SCANDAL_PROBE_REPS"))?;
    assert!(reps > 0);
    println!("chunks,width,pattern,round,waves,tasks,zones,rows,missing,cache_hits,total_ns");
    for chunks in [1, 8] {
        for width in [64, 16_384] {
            for pattern in [
                Pattern::Ordered,
                Pattern::Reversed,
                Pattern::Shuffled,
                Pattern::Duplicates,
                Pattern::SparseMiss,
            ] {
                measure(chunks, width, pattern, reps)?;
            }
        }
    }
    Ok(())
}
