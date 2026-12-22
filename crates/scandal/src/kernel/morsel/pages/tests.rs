use std::hint::black_box;
use std::ops::Range;
use std::time::Instant;

use super::PageMorsels;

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
