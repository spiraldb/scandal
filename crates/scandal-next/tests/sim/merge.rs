//! Public-interface experiment for docs/next/rounds/merge.md.
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering::Relaxed};

use scandal::kernel::{DuplicateKeyPolicy, LoserTree};
use scandal::session::new_scan_session;
use scandal_next::plan::{Plan, Shape as Node};
use vortex_array::dtype::{DType, Nullability, StructFields};
use vortex_session::VortexSession;

use self::host::{Host, Input};
use crate::study::{self, Shape};
use crate::table::{A, ID, V, field_dtype};
use crate::toy::{Costs, Layout, Probe, Toy};

#[path = "merge/host.rs"]
mod host;

type Row = (i64, i64);
const GROUP: usize = 64;

struct Run {
    toy: Toy,
    probe: Arc<Probe>,
    plan: Arc<Plan>,
    bounds: Vec<(i64, i64)>, // supplied by the writer
    rows: Vec<Row>,          // oracle only
}

impl Run {
    fn new(session: &VortexSession, source: usize, keys: Vec<i64>) -> Self {
        assert!(keys.windows(2).all(|w| w[0] < w[1]));
        let rows: Vec<_> = keys
            .into_iter()
            .enumerate()
            .map(|(r, key)| (key, ((source as i64) << 32) + r as i64))
            .collect();
        let shape = Shape {
            files: 1,
            groups: rows.len() / GROUP,
            pages: 1,
            page_rows: GROUP,
            open: true,
            layout: Layout::Exact,
            refine: false,
            pads: [0; 6],
        };
        let (_, mut toy) = study::build(source as u64, shape, |rng, field, r| match field {
            ID => V::I(rows[r].0),
            A => V::I(rows[r].1),
            _ => study::cell(rng, field, r),
        });
        toy.options.bare_root = true;
        let costs = Costs {
            open_ps_per_byte: 0,
            decode_ps_per_value: 0,
        };
        let probe = Arc::new(Probe::default());
        let plan = toy.plan(&probe, costs, session).unwrap();
        assert_eq!(plan.rows() as usize, rows.len());
        // The fixture exposes exactly two fields so a copy carries the full output schema.
        // Keep the toy file's resident zone tables, group boundaries and physical leaves.
        let names = ["id", "a"].into_iter().collect();
        let fields = StructFields::new(names, vec![field_dtype(ID), field_dtype(A)]);
        let dtype = DType::Struct(fields, Nullability::NonNullable);
        let Node::Concat { row_ends, .. } = plan.shape() else {
            unreachable!()
        };
        let groups = Arc::clone(&plan);
        let schema = dtype.clone();
        let children = move |i| {
            let over = groups.get(i)?;
            let (group, deletes) = match over.shape() {
                Node::Deletes { child, deleted } => (Arc::clone(child), Some(deleted.clone())),
                _ => (Arc::clone(&over), None),
            };
            let Node::Struct { fields, .. } = group.shape() else {
                unreachable!()
            };
            let projected = Plan::group(group.rows(), schema.clone(), fields.clone()).unwrap();
            let projected = group
                .evidence()
                .iter()
                .cloned()
                .fold(projected, Plan::with_evidence);
            Ok(Arc::new(match deletes {
                Some(flags) => Plan::deletes(Arc::new(projected), flags).unwrap(),
                None => projected,
            }))
        };
        let root = Plan::lazy(dtype, row_ends.clone(), children).unwrap();
        let root = plan
            .evidence()
            .iter()
            .cloned()
            .fold(root, Plan::with_evidence);
        let bounds = rows
            .chunks(GROUP)
            .map(|g| (g[0].0, g.last().unwrap().0))
            .collect();
        Self {
            toy,
            probe,
            plan: Arc::new(root),
            bounds,
            rows,
        }
    }
}

impl Host {
    fn merge(&mut self, mut inputs: Vec<Input<'_>>, mut emit: impl FnMut(Row)) {
        loop {
            self.fill(&mut inputs);
            let heads = inputs.iter().map(|x| x.head().map(|r| r.0)).collect();
            let mut tree = LoserTree::new(heads, DuplicateKeyPolicy::LastWriteWins, i64::cmp);
            while let Some((i, _)) = tree.peek_winner() {
                emit(inputs[i].head().unwrap());
                let mut refill = false;
                tree.next_step(
                    |j| {
                        let input = &mut inputs[j];
                        input.advance();
                        refill |= input.missing();
                        input.head().map(|r| r.0)
                    },
                    i64::cmp,
                );
                // A placeholder None is safe only until the current tie group is drained.
                if refill {
                    break;
                }
            }
            if !inputs.iter().any(Input::missing) {
                return;
            }
        }
    }
}

fn oracle(runs: &[Run]) -> Vec<Row> {
    let mut rows: Vec<_> = runs
        .iter()
        .rev()
        .flat_map(|r| r.rows.iter().copied())
        .collect();
    rows.sort_by_key(|r| r.0);
    rows.dedup_by_key(|r| r.0);
    rows
}

fn compare(session: &VortexSession, name: &str, runs: &[Run], budget: usize) -> Host {
    let mut serial = Host::new(session, budget);
    for r in runs {
        let input = serial.open(&r.toy, r.plan.clone(), 1, None);
        let mut expected = r.rows.iter().copied();
        serial.merge(vec![input], |row| assert_eq!(Some(row), expected.next()));
        assert_eq!(expected.next(), None);
    }
    let mut host = Host::new(session, budget);
    let inputs = runs
        .iter()
        .map(|r| host.open(&r.toy, r.plan.clone(), runs.len(), None))
        .collect();
    let mut expected = oracle(runs).into_iter();
    host.merge(inputs, |row| assert_eq!(Some(row), expected.next()));
    assert_eq!(expected.next(), None);
    eprintln!(
        "{name} {budget} serial {:?} merge {:?}",
        serial.work, host.work
    );
    assert_eq!(host.work.bytes, serial.work.bytes);
    host
}

#[test]
fn overlapping() {
    let session = new_scan_session();
    let runs: Vec<_> = (0..4)
        .map(|i| Run::new(&session, i, (0..512).collect()))
        .collect();
    let ample = compare(&session, "equal", &runs, 32 << 10);
    assert_eq!(ample.work.forced, 0);
    let shared = compare(&session, "equal", &runs, 6144);
    assert_eq!(shared.work.forced, 0);
    assert!(shared.work.peak <= 6144);
    let tight = compare(&session, "equal", &runs, 3072);
    assert!(tight.work.forced > 0);
    assert!(tight.work.peak > 3072);
}

#[test]
fn interleaved_with_ties() {
    let session = new_scan_session();
    let runs: Vec<_> = (0..5)
        .map(|i| {
            let keys = (0..(4 + i) * GROUP)
                .map(|r| (r * 5 + i % 3) as i64)
                .collect();
            Run::new(&session, i, keys)
        })
        .collect();
    compare(&session, "interleaved", &runs, 32 << 10);
    compare(&session, "interleaved", &runs, 3072);
}

// A consumer takes the first batch, then wants nothing before X. Do the same
// recheck even with a hint, since output and reads can be ahead of the bound.
#[test]
fn skip() {
    let session = new_scan_session();
    let run = Run::new(&session, 0, (0..1024).collect());
    let read = |budget, hint: bool| {
        let mut host = Host::new(&session, budget);
        let floor = Arc::new(AtomicI64::new(0));
        let mut input = host.open(&run.toy, run.plan.clone(), 1, hint.then(|| floor.clone()));
        host.fill(std::slice::from_mut(&mut input));
        let mut prefix = vec![];
        while let Some(row) = input.head() {
            prefix.push(row);
            input.advance();
        }
        assert_eq!(prefix, run.rows[..GROUP]);
        let issued = host.work.bytes;
        floor.store(900, Relaxed);
        let mut suffix = vec![];
        host.merge(vec![input], |row| {
            if row.0 >= 900 {
                suffix.push(row)
            }
        });
        assert_eq!(suffix, run.rows[900..]);
        eprintln!("skip {budget} hint={hint} before={issued} {:?}", host.work);
        host.work.bytes
    };
    let full = read(4096, false);
    assert!(read(4096, true) < full);
    // A longer runway can leave nothing to withdraw.
    assert_eq!(read(64 << 10, false), full);
    assert!(read(64 << 10, true) <= full);
}

// This operator accepts full, uniform, sorted inputs with known physical group
// ends and enclosing non-null bounds. Use the same source order for both trees.
enum Output {
    Copy {
        source: usize,
        plan: Arc<Plan>,
        rows: Range<u64>,
    },
    Decoded(Row),
}

impl Host {
    fn compact(&mut self, runs: &[Run], mut emit: impl FnMut(Output)) {
        let mut group = vec![0; runs.len()];
        let lower = |i: usize, g: usize| runs[i].bounds.get(g).map(|b| b.0);
        let heads = (0..runs.len()).map(|i| lower(i, 0)).collect();
        let mut tree = LoserTree::new(heads, DuplicateKeyPolicy::KeepAll, i64::cmp);
        while let Some((source, _)) = tree.peek_winner() {
            let mut end = runs[source].bounds[group[source]].1;
            // Each source contributes a contiguous range to this component.
            // Touching endpoints count as overlap, even through a third group.
            let mut first = BTreeMap::new();
            while let Some((i, &start)) = tree.peek_winner() {
                if start > end {
                    break;
                }
                first.entry(i).or_insert(group[i]);
                end = end.max(runs[i].bounds[group[i]].1);
                tree.next_step(
                    |j| {
                        group[j] += 1;
                        lower(j, group[j])
                    },
                    i64::cmp,
                );
            }
            let k = first.len();
            let mut inputs = Vec::with_capacity(k);
            for (i, start) in first {
                let run = &runs[i];
                let Node::Concat { row_ends, .. } = run.plan.shape() else {
                    unreachable!()
                };
                let base = if start == 0 { 0 } else { row_ends[start - 1] };
                let selected = if group[i] == start + 1 {
                    let child = run.plan.get(start).unwrap();
                    if k == 1 && matches!(child.shape(), Node::Struct { .. }) {
                        let rows = base..row_ends[start];
                        emit(Output::Copy {
                            source: i,
                            plan: run.plan.clone(),
                            rows,
                        });
                        continue;
                    }
                    child
                } else {
                    // Only rebase group ends. The scan still visits children on demand.
                    let ends = row_ends[start..group[i]].iter().map(|n| n - base).collect();
                    let groups = run.plan.clone();
                    let subset = move |g| groups.get(start + g);
                    Arc::new(Plan::lazy(run.plan.dtype().clone(), ends, subset).unwrap())
                };
                inputs.push(self.open(&run.toy, selected, k, None));
            }
            if inputs.is_empty() {
                continue;
            }
            self.merge(inputs, |row| emit(Output::Decoded(row)));
        }
    }
}

fn check_compaction(session: &VortexSession, name: &str, runs: &[Run], copies: usize) {
    let scan = compare(session, name, runs, 32 << 10);
    let mut host = Host::new(session, 32 << 10);
    let decoded = || {
        runs.iter()
            .map(|r| r.probe.decoded.load(Relaxed))
            .sum::<u64>()
    };
    let before = decoded();
    let mut actual = vec![];
    let mut copied = 0;
    host.compact(runs, |output| match output {
        Output::Copy { source, plan, rows } => {
            assert!(Arc::ptr_eq(&plan, &runs[source].plan));
            copied += 1;
            actual.extend_from_slice(&runs[source].rows[rows.start as usize..rows.end as usize]);
        }
        Output::Decoded(row) => actual.push(row),
    });
    assert_eq!(actual, oracle(runs));
    assert_eq!(copied, copies);
    let values = decoded() - before;
    let groups = runs.iter().map(|r| r.bounds.len()).sum::<usize>();
    assert_eq!(values as usize, 2 * GROUP * (groups - copies));
    eprintln!(
        "{name} compact {copied} copies {values} decoded {:?}",
        host.work
    );
    assert!(host.work.bytes < scan.work.bytes);
    if copied == groups {
        assert_eq!(host.work.reads, 0);
    }
}

#[test]
fn passthrough() {
    let session = new_scan_session();
    let disjoint: Vec<_> = (0..4)
        .map(|i| {
            let start = (3 - i) * 512;
            Run::new(
                &session,
                i,
                (start..start + 512).map(|k| k as i64).collect(),
            )
        })
        .collect();
    check_compaction(&session, "disjoint", &disjoint, 32);

    // A competitor touches two consecutive groups of the older run, including
    // one equal endpoint. The groups before and after are still safe to copy.
    let mixed = [
        Run::new(&session, 0, (0..256).collect()),
        Run::new(&session, 1, (127..191).collect()),
    ];
    check_compaction(&session, "boundary", &mixed, 2);
}
