use std::hint::black_box;
use std::iter;
use std::ops::Range;
use std::time::Instant;

use super::{PageColumn, PageCost, PageMorsels, PageTarget};

fn page_ranges(starts: &[u64], rows: u64) -> Vec<Range<u64>> {
    starts
        .iter()
        .zip(starts.iter().skip(1).chain([&rows]))
        .map(|(&start, &end)| start..end)
        .collect()
}

// Reference implementation walks all page ends for every surviving run.
fn reference_windows(runs: &[Range<u64>], pages: &[Range<u64>], target: u64) -> Vec<Range<u64>> {
    let mut windows = Vec::new();
    for run in runs {
        let mut start = run.start;
        for page in pages {
            if page.end < run.end && page.end.saturating_sub(start) >= target {
                windows.push(start..page.end);
                start = page.end;
            }
        }
        windows.push(start..run.end);
    }
    windows
}

#[test]
fn window_cuts_match_full_index_walk_on_disjoint_runs() {
    let starts = [0_u64, 2, 3, 8, 11, 12, 16, 19, 29, 30];
    let pages = page_ranges(&starts, 32);
    for start in 0..12 {
        for end in start + 1..=16 {
            let runs = vec![start..end, 18..29, 30..32];
            for target in [1, 3, 5, 11, 32] {
                assert_eq!(
                    PageMorsels::split_runs(runs.clone(), &starts, target, |p| *p),
                    reference_windows(&runs, &pages, target)
                );
            }
        }
    }
}

#[test]
#[ignore = "paired timing of just scheduling cuts on a fragmented group"]
fn fragmented_window_cost() {
    for count in [256_u64, 4096, 16384] {
        let rows = count * 128;
        let starts: Vec<_> = (0..count).map(|page| page * 128).collect();
        let pages = page_ranges(&starts, rows);
        let runs: Vec<_> = (0..rows).step_by(1024).map(|i| i + 1..i + 769).collect();
        let reference = || reference_windows(&black_box(runs.clone()), black_box(&pages), 256);
        let current =
            || PageMorsels::split_runs(black_box(runs.clone()), black_box(&starts), 256, |p| *p);
        assert_eq!(reference(), current());
        for trial in 0..7 {
            let time = |operation: &dyn Fn() -> Vec<Range<u64>>| {
                let start = Instant::now();
                black_box(operation());
                start.elapsed().as_nanos()
            };
            let (old, new) = if trial % 2 == 0 {
                (time(&reference), time(&current))
            } else {
                let new = time(&current);
                (time(&reference), new)
            };
            println!("windows,{count},{},{trial},{old},{new}", runs.len());
        }
    }
}

#[test]
fn offset_discovery_agrees_with_worker_and_anchor_selection() {
    let cheap = [0, 32_768];
    let costly = [0, 16_384, 49_152];
    for workers in [16, 32] {
        let policy = PageMorsels {
            workers,
            ..PageMorsels::default()
        };
        let mut cost = PageCost::new(65_536);
        cost.include(30, 65_536);
        let fetch = policy.needs_offsets(16, iter::repeat_n(cost, 16));
        let columns = [(10, &cheap[..]), (20, &costly[..])]
            .into_iter()
            .map(|(decoded, starts)| PageColumn {
                decoded,
                encoded: 0,
                values: 65_536,
                starts: Some(starts),
            });
        let windows = policy.windows(
            iter::once(0..65_536).collect(),
            65_536,
            16,
            16 * 65_536,
            columns,
            |p| *p,
        );
        assert_eq!(fetch, windows.len() > 1);
        if workers == 16 {
            assert_eq!(windows.len(), 1);
        } else {
            assert_eq!(windows, [0..16_384, 16_384..49_152, 49_152..65_536]);
        }
    }
}

#[test]
fn optional_offsets_follow_expansion_and_explicit_sizing() {
    let mut policy = PageMorsels::default();
    let mut cost = PageCost::new(32_768);
    cost.include(64, 32_768);
    assert!(!policy.needs_offsets(32, iter::once(cost)));
    policy.target = PageTarget::Values(1024);
    assert!(policy.needs_offsets(32, iter::once(cost)));
    cost.include(96, 32_768 * 8);
    policy.target = PageTarget::Whole;
    assert!(!policy.needs_offsets(32, iter::once(cost)));
    policy.target = PageTarget::Adaptive;
    assert!(policy.needs_offsets(32, iter::once(cost)));
    // The nested field has no cuts. Its expansion still limits parent rows
    // when another demanded field supplies an anchor.
    let columns = [
        PageColumn {
            decoded: 64,
            encoded: 32,
            values: 32_768,
            starts: Some(&[0u64, 4096, 8192][..]),
        },
        PageColumn {
            decoded: 96,
            encoded: 48,
            values: 32_768 * 8,
            starts: None,
        },
    ];
    let windows = policy.windows(
        iter::once(0..32_768).collect(),
        32_768,
        32,
        32 * 32_768,
        columns.into_iter(),
        |p| *p,
    );
    assert_eq!(windows, [0..4096, 4096..8192, 8192..32_768]);
}
