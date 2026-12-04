//! Tier-0 Divan microbenchmarks for `RowSet` set algebra and $O(\log R)$ `slice_to_mask`.

use divan::{AllocProfiler, Bencher, black_box};
use roaring::RoaringTreemap;
use scandal::kernel::RowSet;
use vortex_buffer::BitBufferMut;
use vortex_mask::Mask;

#[global_allocator]
static ALLOC: AllocProfiler = AllocProfiler::system();

fn main() {
    divan::main();
}

const UNIVERSE: u64 = 1_000_000;

fn sample_indices(permille_x10: u64, seed: u64) -> Vec<u64> {
    if permille_x10 == 0 {
        return Vec::new();
    }
    if permille_x10 >= 10_000 {
        return (0..UNIVERSE).collect();
    }
    let mut s = seed ^ 0x9E37_79B9_7F4A_7C15;
    let mut out = Vec::with_capacity(((UNIVERSE * permille_x10) / 10_000) as usize + 64);
    for r in 0..UNIVERSE {
        s ^= s << 13;
        s ^= s >> 7;
        s ^= s << 17;
        if s % 10_000 < permille_x10 {
            out.push(r);
        }
    }
    out
}

#[divan::bench(args = [0u64, 10, 5_000, 9_990, 10_000], sample_count = 5, sample_size = 16)]
fn intersect_adaptive(bencher: Bencher<'_, '_>, permille_x10: u64) {
    let lhs = RowSet::from_sorted_unique_indices(sample_indices(permille_x10, 17));
    let rhs = RowSet::from_sorted_unique_indices(sample_indices(permille_x10, 53));
    bencher.bench_local(|| black_box(&lhs).intersect(black_box(&rhs)));
}

#[divan::bench(args = [16usize, 256, 4_096], sample_count = 5, sample_size = 64)]
fn slice_to_mask_disjoint_skip_runs(bencher: Bencher<'_, '_>, num_runs: usize) {
    // StatPopGen-like sparse runs across 4.2M elements; probe a disjoint 4096-row chunk in O(log R).
    let runs = (0..num_runs)
        .map(|i| {
            let start = (i as u64) * 16_384;
            start..start + 2_048
        })
        .collect::<Vec<_>>();
    let rs = RowSet::from_sorted_disjoint_runs(runs);
    let mid_gap = ((num_runs / 2) as u64) * 16_384 + 4_096;
    let query = mid_gap..mid_gap + 4_096;

    bencher.bench_local(|| black_box(&rs).slice_to_mask(black_box(query.clone())));
}

#[divan::bench(sample_count = 5, sample_size = 64)]
fn slice_to_mask_live_bitmap(bencher: Bencher<'_, '_>) {
    let len = 65_536usize;
    let mut bits = BitBufferMut::new_unset(len);
    for i in (0..len).step_by(2) {
        bits.set(i);
    }
    let rs = RowSet::from_mask(0, Mask::from_buffer(bits.freeze()));
    bencher.bench_local(|| black_box(&rs).slice_to_mask(black_box(8_192..12_288)));
}

#[divan::bench(sample_count = 5, sample_size = 32)]
fn roaring_difference_1pct_dv(bencher: Bencher<'_, '_>) {
    // 1M active range minus 1% Iceberg v3 Puffin Roaring DV.
    let active = RowSet::from_range(0..UNIVERSE);
    let mut dv = RoaringTreemap::new();
    for idx in sample_indices(100, 99) {
        dv.insert(idx);
    }
    let deletes = RowSet::from_roaring(dv);
    bencher.bench_local(|| black_box(&active).difference(black_box(&deletes)));
}
