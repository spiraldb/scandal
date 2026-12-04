//! Tier-0 Divan microbenchmarks for bidirectional aligned `Coalescer`.

use divan::{AllocProfiler, Bencher, black_box};
use scandal::kernel::{CoalesceCandidate, CoalesceConfig, Coalescer};
use vortex_buffer::Alignment;

#[global_allocator]
static ALLOC: AllocProfiler = AllocProfiler::system();

fn main() {
    divan::main();
}

fn build_wide_table_candidates(cols: usize) -> Vec<CoalesceCandidate> {
    let align_256 = Alignment::new(256);
    let align_4k = Alignment::new(4096);
    let mut offset = 4_096u64;
    let mut out = Vec::with_capacity(cols);
    for i in 0..cols {
        // Mix small 8 KiB segments with occasional oversized 20 MiB unprojected/adjacent blobs.
        let len = if i % 64 == 31 { 20 << 20 } else { 8 * 1024 };
        let align = if i % 8 == 0 { align_4k } else { align_256 };
        out.push(CoalesceCandidate::new(offset, len, align));
        offset += len + 12 * 1024;
    }
    out
}

#[divan::bench(args = [64usize, 512, 5_000], sample_count = 5, sample_size = 64)]
fn coalesce_s3_into_reused_vec(bencher: Bencher<'_, '_>, num_candidates: usize) {
    let wanted = build_wide_table_candidates(num_candidates);
    let cfg = CoalesceConfig::object_store();
    let seed = num_candidates / 2;
    let mut members = Vec::with_capacity(256);

    bencher.bench_local(|| {
        let res = Coalescer::coalesce_into(
            black_box(&wanted),
            black_box(seed),
            black_box(cfg),
            &mut members,
        );
        black_box((res, members.len()))
    });
}

#[divan::bench(args = [64usize, 512, 5_000], sample_count = 5, sample_size = 64)]
fn coalesce_nvme_into_reused_vec(bencher: Bencher<'_, '_>, num_candidates: usize) {
    let wanted = build_wide_table_candidates(num_candidates);
    let cfg = CoalesceConfig::nvme();
    let seed = num_candidates / 2;
    let mut members = Vec::with_capacity(64);

    bencher.bench_local(|| {
        let res = Coalescer::coalesce_into(
            black_box(&wanted),
            black_box(seed),
            black_box(cfg),
            &mut members,
        );
        black_box((res, members.len()))
    });
}
