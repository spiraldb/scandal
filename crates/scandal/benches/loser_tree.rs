//! Tier-0 Divan microbenchmarks for $K$-way tournament `LoserTree` (`KeepAll`, `LastWriteWins`,
//! `Combine`, and disjoint `PassthroughZone` check).

use divan::{AllocProfiler, Bencher, black_box};
use scandal::kernel::{LoserTree, MergeOutput, MergePolicy};

#[global_allocator]
static ALLOC: AllocProfiler = AllocProfiler::system();

fn main() {
    divan::main();
}

const STREAM_LEN: usize = 4_096;

fn build_sorted_streams(k: usize) -> Vec<Vec<i64>> {
    (0..k)
        .map(|s| {
            (0..STREAM_LEN)
                .map(|i| (i as i64) * 4 + ((s % 3) as i64))
                .collect()
        })
        .collect()
}

#[divan::bench(args = [4usize, 16, 64], sample_count = 5, sample_size = 16)]
fn merge_last_write_wins(bencher: Bencher<'_, '_>, k: usize) {
    let streams = build_sorted_streams(k);
    bencher.bench_local(|| {
        let mut cursors = vec![1usize; k];
        let init: Vec<Option<i64>> = streams.iter().map(|s| s.first().copied()).collect();
        let mut tree = LoserTree::new(init, MergePolicy::LastWriteWins, i64::cmp);
        let mut count = 0usize;
        loop {
            match tree.next_step(
                |s| {
                    let c = cursors[s];
                    if c < STREAM_LEN {
                        cursors[s] = c + 1;
                        Some(black_box(&streams)[s][c])
                    } else {
                        None
                    }
                },
                i64::cmp,
            ) {
                MergeOutput::Done => break,
                _ => count += 1,
            }
        }
        black_box(count)
    });
}

#[divan::bench(args = [4usize, 16, 64], sample_count = 5, sample_size = 16)]
fn merge_keep_all(bencher: Bencher<'_, '_>, k: usize) {
    let streams = build_sorted_streams(k);
    bencher.bench_local(|| {
        let mut cursors = vec![1usize; k];
        let init: Vec<Option<i64>> = streams.iter().map(|s| s.first().copied()).collect();
        let mut tree = LoserTree::new(init, MergePolicy::KeepAll, i64::cmp);
        let mut count = 0usize;
        loop {
            match tree.next_step(
                |s| {
                    let c = cursors[s];
                    if c < STREAM_LEN {
                        cursors[s] = c + 1;
                        Some(black_box(&streams)[s][c])
                    } else {
                        None
                    }
                },
                i64::cmp,
            ) {
                MergeOutput::Done => break,
                _ => count += 1,
            }
        }
        black_box(count)
    });
}

#[divan::bench(args = [8usize, 64], sample_count = 5, sample_size = 64)]
fn passthrough_zone_check(bencher: Bencher<'_, '_>, k: usize) {
    let init: Vec<Option<i64>> = (0..k).map(|s| Some((s as i64) * 10_000)).collect();
    let tree = LoserTree::new(init, MergePolicy::LastWriteWins, i64::cmp);
    bencher.bench_local(|| black_box(&tree).check_passthrough_zone(black_box(&9_500), i64::cmp));
}
