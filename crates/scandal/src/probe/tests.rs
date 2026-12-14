//! Point requests preserve multiplicity. Semi-joins and anti-joins use membership.

use std::sync::Arc;

use vortex_array::ExecutionCtx;
use vortex_error::{VortexResult, vortex_bail};

use super::{
    KeySchema, MatchMode, RandomProbe, RandomProbeProgress, RandomProbeWave, SortedProbe,
    SortedProbeOrderMode, SortedProbeProgress,
};
use crate::io::{IoLimits, IoScheduler};
use crate::kernel::SortOrder;
use crate::plan::test_rows::{read_tags, tagged_run};
use crate::plan::{ColMask, FieldId, Plan};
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
    let mut probe = RandomProbe::new(plan).with_key_schema(schema);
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
        let mut actual: Vec<_> = batch.request_indices.into_iter().zip(output).collect();
        actual.sort_unstable();
        expected.sort_unstable();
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
    let mut probe = SortedProbe::open(
        plan,
        FieldId(0),
        ColMask::all(),
        SortOrder::ascending_sql(),
        SortedProbeOrderMode::KeyOrdered,
        Arc::new(IoScheduler::new(IoLimits::default(), None)),
    )
    .with_match_mode(mode)
    .with_max_wave_keys(1);
    let mut keys = KEYS;
    keys.sort_unstable();
    let mut input = keys.iter();
    let mut finished = false;
    let mut actual = Vec::new();
    for _ in 0..64 {
        match probe.step()? {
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
            KeySchema::single(FieldId(0)),
            KeySchema::sorted_primary(FieldId(0), SortOrder::ascending_sql()),
        ] {
            check_point(Arc::clone(&plan), &live, schema, &mut ctx)?;
        }
        for mode in [MatchMode::Include, MatchMode::Exclude] {
            check_sorted(Arc::clone(&plan), &live, mode, &mut ctx)?;
        }
    }
    Ok(())
}
