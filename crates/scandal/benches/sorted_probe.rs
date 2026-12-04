//! Tier-0 Divan microbenchmarks for `ZoneGallop`, `KeyRunEncoder`, and `CompressedProbe`
//! (`ALP`, `FoR+BitPacked`, `RunEnd`, `Dict`, `FSST` sparse vs dense).

use divan::{AllocProfiler, Bencher, black_box};
use scandal::kernel::{
    AlpExponents, AlpF64Chunk, CompressedProbe, ForI64Chunk, FsstChunk, FsstSymbolTable,
    KeyRunEncoder, SortOrder, SortedNullSpan, ZoneGallop, ZoneKeySpan,
};

#[global_allocator]
static ALLOC: AllocProfiler = AllocProfiler::system();

fn main() {
    divan::main();
}

const CHUNK_ROWS: usize = 65_536;

#[divan::bench(args = [8usize, 64, 512], sample_count = 5, sample_size = 64)]
fn probe_alp_f64_unpatched(bencher: Bencher<'_, '_>, num_keys: usize) {
    let exp = AlpExponents::new(2, 0);
    let raw: Vec<f64> = (0..CHUNK_ROWS).map(|i| (i as f64) * 0.25 - 500.0).collect();
    let (encoded, patch_indices, patch_values) = exp.encode_f64_slice(&raw);
    let step = CHUNK_ROWS / num_keys;
    let keys: Vec<f64> = (0..num_keys).map(|k| raw[k * step]).collect();
    let order = SortOrder::ascending_sql();

    bencher.bench_local(|| {
        let chunk = AlpF64Chunk {
            encoded: black_box(&encoded),
            exponents: exp,
            patch_indices: &patch_indices,
            patch_values: &patch_values,
            nulls: SortedNullSpan::non_null(CHUNK_ROWS),
        };
        CompressedProbe::probe_alp_f64_fast(&chunk, black_box(&keys), false, order)
    });
}

#[divan::bench(args = [8usize, 64, 512], sample_count = 5, sample_size = 64)]
fn probe_for_bitpacked_12bit(bencher: Bencher<'_, '_>, num_keys: usize) {
    // 65,536 sorted values with FoR reference = 1_000_000 and 12-bit delta (`0..4096`).
    let bit_width = 12u8;
    let total_bits = CHUNK_ROWS * (bit_width as usize);
    let mut words = vec![0u64; total_bits.div_ceil(64) + 1];
    for i in 0..CHUNK_ROWS {
        let delta = ((i * 4095) / CHUNK_ROWS) as u64;
        let bit_off = i * 12;
        let w = bit_off / 64;
        let b = bit_off % 64;
        words[w] |= delta << b;
        if b + 12 > 64 {
            words[w + 1] |= delta >> (64 - b);
        }
    }
    let keys: Vec<i64> = (0..num_keys)
        .map(|k| 1_000_000 + (((k * 4095) / num_keys) as i64))
        .collect();
    let order = SortOrder::ascending_sql();

    bencher.bench_local(|| {
        let chunk = ForI64Chunk {
            reference: 1_000_000,
            bit_width,
            packed_words: black_box(&words),
            nulls: SortedNullSpan::non_null(CHUNK_ROWS),
        };
        CompressedProbe::probe_for_bitpacked_i64(&chunk, black_box(&keys), false, order)
    });
}

#[divan::bench(args = [8usize, 64, 512], sample_count = 5, sample_size = 64)]
fn probe_run_end_encoded(bencher: Bencher<'_, '_>, num_keys: usize) {
    let num_runs = 2_048usize;
    let run_ends: Vec<u64> = (1..=num_runs).map(|r| (r as u64) * 32).collect();
    let run_values: Vec<i64> = (0..num_runs).map(|r| (r as i64) * 10).collect();
    let step = num_runs / num_keys;
    let keys: Vec<i64> = (0..num_keys)
        .map(|k| run_values[(k * step).min(num_runs - 1)])
        .collect();
    let order = SortOrder::ascending_sql();

    bencher.bench_local(|| {
        CompressedProbe::probe_run_end_ord(
            black_box(&run_ends),
            black_box(&run_values),
            None,
            black_box(&keys),
            false,
            order,
        )
    });
}

#[divan::bench(args = [4usize, 512], sample_count = 5, sample_size = 16)]
fn probe_fsst_sparse_vs_dense(bencher: Bencher<'_, '_>, num_keys: usize) {
    let rows = 4_096usize;
    let dict: [&[u8]; 4] = [b"https://", b"scandal.", b"spiraldb", b"/object/"];
    let mut symbols = Vec::with_capacity(4);
    let mut symbol_lengths = Vec::with_capacity(4);
    for s in dict {
        let mut w = [0u8; 8];
        w[..8].copy_from_slice(s);
        symbols.push(u64::from_le_bytes(w));
        symbol_lengths.push(8u8);
    }

    let strings: Vec<String> = (0..rows)
        .map(|i| format!("https://scandal.spiraldb/object/{i:06}"))
        .collect();
    let mut compressed = Vec::new();
    let mut offsets = Vec::with_capacity(rows + 1);
    let mut u_lens = Vec::with_capacity(rows);
    offsets.push(0u32);
    for s in &strings {
        // First 32 bytes map to 4 8-byte FSST symbols `[0, 1, 2, 3]`, followed by 6 escaped digits.
        compressed.extend_from_slice(&[0, 1, 2, 3]);
        for &b in &s.as_bytes()[32..] {
            compressed.push(FsstSymbolTable::ESCAPE_CODE);
            compressed.push(b);
        }
        offsets.push(u32::try_from(compressed.len()).unwrap_or(0));
        u_lens.push(u32::try_from(s.len()).unwrap_or(0));
    }

    let step = rows / num_keys;
    let key_refs: Vec<&[u8]> = (0..num_keys)
        .map(|k| strings[(k * step).min(rows - 1)].as_bytes())
        .collect();
    let order = SortOrder::ascending_sql();

    bencher.bench_local(|| {
        let chunk = FsstChunk {
            table: FsstSymbolTable::new(&symbols, &symbol_lengths),
            compressed_bytes: black_box(&compressed),
            offsets: black_box(&offsets),
            uncompressed_lengths: black_box(&u_lens),
            nulls: SortedNullSpan::non_null(rows),
        };
        CompressedProbe::probe_fsst_utf8(&chunk, black_box(&key_refs), false, order)
    });
}

#[divan::bench(sample_count = 5, sample_size = 64)]
fn zone_gallop_and_key_run_encoder(bencher: Bencher<'_, '_>) {
    let zones: Vec<ZoneKeySpan<i64>> = (0..4_096i64)
        .map(|z| ZoneKeySpan::Bounded {
            min: z * 100,
            max: z * 100 + 80,
            has_nulls: false,
        })
        .collect();
    let raw_keys: Vec<i64> = (0..1_024i64).map(|i| (i / 4) * 1_500 + 25).collect();

    bencher.bench_local(|| {
        let mut enc = KeyRunEncoder::new();
        let mut runs = Vec::with_capacity(260);
        let _ = enc.push_batch(black_box(&raw_keys), i64::cmp, &mut runs);
        if let Some(tail) = enc.finish() {
            runs.push(tail);
        }
        let mut gallop = ZoneGallop::new();
        let mut hits = 0usize;
        for run in &runs {
            let r = gallop.probe_key(black_box(&zones), &run.key, true, i64::cmp);
            hits += r.len();
        }
        black_box(hits)
    });
}
