//! Point requests preserve multiplicity. Semi-joins and anti-joins use membership.

use std::sync::Arc;

use vortex_array::ExecutionCtx;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_error::{VortexResult, vortex_bail};

use super::{
    KeySchema, MatchMode, ProbeCache, RandomProbe, RandomProbeProgress, RandomProbeWave,
    SortedProbe, SortedProbeOrderMode, SortedProbeProgress,
};
use crate::io::{IoLimits, IoScheduler};
use crate::kernel::SortOrder;
use crate::plan::test_rows::{read_tags, tagged_run};
use crate::plan::{ColumnSelection, FieldOrdinal, Plan};
use crate::scan::worker::WORKER_SESSION;

type Row = (i64, Option<i64>);
const ROWS: [Row; 5] = [
    (1, Some(91)),
    (1, Some(37)),
    (3, Some(25)),
    (5, Some(44)),
    (7, None),
];
const KEYS: [i64; 5] = [5, 1, 2, 1, 4];
const IDS: [u64; 6] = [3, 0, 7, 0, 1, 4];

fn check_point(
    plan: Arc<Plan>,
    live: &[(u64, Row)],
    schema: KeySchema,
    ctx: &mut ExecutionCtx,
) -> VortexResult<()> {
    let mut probe = RandomProbe::builder_default(plan)
        .with_key_schema(schema)
        .start()?;
    probe.push_input(RandomProbeWave::from_global_row_ids(IDS))?;
    probe.push_input(RandomProbeWave::from_scalar_keys(KEYS))?;
    probe.finish_input();
    assert!(
        probe
            .push_input(RandomProbeWave::from_global_row_ids([0]))
            .is_err()
    );
    let mut next_wave = || {
        for _ in 0..64 {
            match probe.step()? {
                RandomProbeProgress::Yield => continue,
                RandomProbeProgress::Compute(work) => probe.complete(work.execute())?,
                step => return Ok(step),
            }
        }
        vortex_bail!("point probe stalled: {live:?}")
    };

    for by_key in [false, true] {
        let len = if by_key { KEYS.len() } else { IDS.len() };
        let mut expected = Vec::new();
        let mut found = vec![false; len];
        for (i, hit) in found.iter_mut().enumerate() {
            for &(id, row) in live {
                let matches = if by_key {
                    row.0 == KEYS[i]
                } else {
                    id == IDS[i]
                };
                if matches {
                    *hit = true;
                    expected.push((i as u32, row));
                }
            }
        }
        let RandomProbeProgress::Batch(batch) = next_wave()? else {
            vortex_bail!("expected a resident point wave");
        };
        assert_eq!(batch.wave_len, len);
        assert_eq!(batch.found.len(), len);
        for (i, hit) in found.into_iter().enumerate() {
            assert_eq!(
                batch.found.value(i),
                hit,
                "{live:?}, key wave {by_key}, {i}"
            );
        }
        assert!(batch.request_indices.is_sorted());
        assert_eq!(batch.request_indices.len(), batch.batch.len());
        let output = read_tags(batch.batch, ctx)?;
        // Equal requests must retain the physical order of their matches.
        let actual: Vec<_> = batch.request_indices.into_iter().zip(output).collect();
        assert_eq!(actual, expected, "{live:?}, key wave {by_key}");
    }
    assert!(matches!(next_wave()?, RandomProbeProgress::Done));
    Ok(())
}

fn check_sorted(
    plan: Arc<Plan>,
    live: &[(u64, Row)],
    mode: MatchMode,
    ctx: &mut ExecutionCtx,
) -> VortexResult<()> {
    let mut probe = SortedProbe::builder(
        plan,
        FieldOrdinal(0),
        ColumnSelection::all(),
        SortOrder::ascending_sql(),
        SortedProbeOrderMode::KeyOrdered,
        Arc::new(IoScheduler::new(IoLimits::default(), None)),
    )
    .with_match_mode(mode)
    .with_max_wave_keys(1)
    .start()?;
    let mut keys = KEYS;
    keys.sort_unstable();
    let mut input = keys.iter();
    let mut finished = false;
    let mut actual = Vec::new();
    for _ in 0..64 {
        match probe.step()? {
            SortedProbeProgress::Compute(work) => {
                let result = work.execute_with(ctx);
                let SortedProbeProgress::Blocked(waiter) = probe.step()? else {
                    vortex_bail!("advanced without accepting the sorted job");
                };
                probe.complete(result)?;
                assert!(waiter.has_advanced());
            }
            SortedProbeProgress::NeedInput if !finished => {
                if let Some(key) = input.next() {
                    probe.push_input(std::slice::from_ref(key))?;
                } else {
                    probe.finish_input();
                    assert!(probe.push_input(&[8]).is_err());
                    finished = true;
                }
            }
            SortedProbeProgress::Batch(rows) => actual.extend(read_tags(rows, ctx)?),
            SortedProbeProgress::Yield => {}
            SortedProbeProgress::Done if finished => {
                let mut expected: Vec<_> = live
                    .iter()
                    .map(|&(_, row)| row)
                    .filter(|row| KEYS.contains(&row.0) == (mode == MatchMode::Include))
                    .collect();
                assert!(actual.is_sorted_by_key(|row| row.0), "{mode:?}, {actual:?}");
                actual.sort_unstable();
                expected.sort_unstable();
                assert_eq!(actual, expected, "{live:?}, {mode:?}");
                return Ok(());
            }
            other => vortex_bail!("unexpected resident progress {other:?}"),
        }
    }
    vortex_bail!("sorted probe failed to finish for {live:?}, {mode:?}")
}

#[test]
fn point_and_sorted_probes_match_scalar_lookup_for_every_delete_mask() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    for mask in 0..1 << ROWS.len() {
        let mut live = Vec::new();
        let mut deleted = Vec::new();
        for (i, row) in ROWS.into_iter().enumerate() {
            if mask & (1 << i) == 0 {
                live.push((i as u64, row));
            } else {
                deleted.push(i as u64);
            }
        }
        let plan = tagged_run(&ROWS, deleted);
        for schema in [
            KeySchema::single(FieldOrdinal(0)),
            KeySchema::sorted_primary(FieldOrdinal(0), SortOrder::ascending_sql()),
        ] {
            check_point(Arc::clone(&plan), &live, schema, &mut ctx)?;
        }
        for mode in [MatchMode::Include, MatchMode::Exclude] {
            check_sorted(Arc::clone(&plan), &live, mode, &mut ctx)?;
        }
    }
    Ok(())
}

impl RandomProbe {
    pub(super) fn step_inline(&mut self) -> VortexResult<RandomProbeProgress> {
        loop {
            match self.step()? {
                RandomProbeProgress::Compute(work) => self.complete(work.execute())?,
                other => return Ok(other),
            }
        }
    }
}

impl<K: super::ProbeKey> SortedProbe<K> {
    pub(super) fn step_inline(&mut self) -> VortexResult<SortedProbeProgress> {
        loop {
            match self.step()? {
                SortedProbeProgress::Compute(work) => self.complete(work.execute())?,
                other => return Ok(other),
            }
        }
    }
}

#[test]
fn wrong_result_cannot_advance_or_cancel_the_receiving_probe() -> VortexResult<()> {
    let plan = tagged_run(&ROWS, vec![]);
    let mut sorted = SortedProbe::builder_default(Arc::clone(&plan))
        .with_match_mode(MatchMode::Exclude)
        .start()?;
    sorted.push_input(&[1_i64, 3])?;
    let before = sorted.earliest_run_cursor();
    let SortedProbeProgress::Compute(gallop) = sorted.step()? else {
        vortex_bail!("expected sorted gallop");
    };
    let result = std::thread::spawn(move || gallop.execute())
        .join()
        .expect("gallop job");
    let mut point = RandomProbe::new(plan)?;
    point.push_input(RandomProbeWave::from_global_row_ids([0]))?;
    let RandomProbeProgress::Compute(addresses) = point.step()? else {
        vortex_bail!("expected point lookup");
    };
    assert!(sorted.complete(addresses.execute()).is_err());
    assert!(point.step().is_err());
    assert!(
        point
            .push_input(RandomProbeWave::from_global_row_ids([1]))
            .is_err()
    );
    sorted.finish_input();
    assert_eq!(sorted.earliest_run_cursor(), before);
    assert_eq!(sorted.stats().zones_probed, 0);
    assert!(matches!(sorted.step()?, SortedProbeProgress::Blocked(_)));
    sorted.complete(result)?;
    let mut surviving = 0;
    loop {
        match sorted.step_inline()? {
            SortedProbeProgress::Batch(batch) => surviving += batch.len(),
            SortedProbeProgress::Yield => {}
            SortedProbeProgress::Done => break,
            step => vortex_bail!("unexpected anti-join progress {step:?}"),
        }
    }
    assert_eq!(surviving, 2);
    Ok(())
}

#[test]
fn abandoned_matching_cannot_publish_a_partial_anti_join() -> VortexResult<()> {
    for drop_result in [false, true] {
        let mut sorted = SortedProbe::builder_default(tagged_run(&ROWS, vec![]))
            .with_match_mode(MatchMode::Exclude)
            .start()?;
        sorted.push_input(&[1_i64])?;
        sorted.finish_input();
        let SortedProbeProgress::Compute(gallop) = sorted.step()? else {
            vortex_bail!("expected sorted gallop");
        };
        sorted.complete(gallop.execute())?;
        let SortedProbeProgress::Compute(matching) = sorted.step()? else {
            vortex_bail!("expected sorted key match");
        };
        let SortedProbeProgress::Blocked(waiter) = sorted.step()? else {
            vortex_bail!("expected outstanding match");
        };
        if drop_result {
            drop(matching.execute());
        } else {
            drop(matching);
        }
        assert!(waiter.has_advanced());
        assert!(sorted.step().is_err());
        assert!(matches!(sorted.step()?, SortedProbeProgress::Done));
        assert_eq!(sorted.stats().rows_emitted, 0);
    }
    Ok(())
}

#[test]
fn projections_bind_even_on_an_empty_later_file() {
    let first = tagged_run(&ROWS, vec![]);
    let empty = Arc::new(Plan::Empty {
        dtype: DType::Primitive(PType::I64, Nullability::NonNullable),
    });
    let selection = ColumnSelection::from_indices(vec![FieldOrdinal(1)]);
    let scheduler = Arc::new(IoScheduler::default());
    let random = RandomProbe::open_files_with_cache(
        vec![Arc::clone(&first), Arc::clone(&empty)],
        selection.clone(),
        None,
        Arc::clone(&scheduler),
        ProbeCache::for_scheduler(&scheduler),
    );
    let sorted = SortedProbe::<i64>::open_runs(
        vec![(first, None), (empty, None)],
        FieldOrdinal(0),
        selection,
        SortOrder::ascending_sql(),
        SortedProbeOrderMode::KeyOrdered,
        scheduler,
    );
    assert!(random.is_err());
    assert!(sorted.is_err());
}
