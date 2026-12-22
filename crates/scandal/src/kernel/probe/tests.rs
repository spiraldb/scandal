use vortex_error::VortexResult;
use vortex_mask::Mask;

use super::{
    AlpExponents, AlpF64Chunk, CompressedProbe, ForI64Chunk, FsstChunk, FsstSymbolTable,
    NullsOrder, SortDirection, SortOrder, SortedNullSpan,
};
use crate::kernel::row_set::RowSet;

#[test]
fn ordered_probes_match_expanded_rows_in_both_orders() {
    for direction in [SortDirection::Ascending, SortDirection::Descending] {
        for nulls in [NullsOrder::First, NullsOrder::Last] {
            let mut runs = vec![(Some(-3), 2), (Some(0), 63), (Some(0), 3), (Some(7), 1)];
            if direction == SortDirection::Descending {
                runs.reverse();
            }
            let at = if nulls == NullsOrder::First {
                0
            } else {
                runs.len()
            };
            runs.insert(at, (None, 2));
            runs.insert(at, (None, 3));
            let mut decoded = Vec::new();
            let mut ends = Vec::new();
            let mut values = Vec::new();
            for &(value, len) in &runs {
                decoded.extend(std::iter::repeat_n(value, len));
                ends.push(decoded.len() as u64);
                values.push(value.unwrap_or_default());
            }
            let valid = Mask::from_iter(runs.iter().map(|r| r.0.is_some()));
            let span = SortedNullSpan {
                row_count: decoded.len(),
                null_count: decoded.iter().filter(|v| v.is_none()).count(),
            };
            let plain: Vec<_> = decoded.iter().map(|v| v.unwrap_or_default()).collect();
            // Alternate between two codes for zero, and poison null rows to
            // catch any attempt to read codes outside the valid span.
            let dictionary = [0, 7, -3, 0];
            let codes: Vec<_> = decoded
                .iter()
                .enumerate()
                .map(|(i, value)| match value {
                    Some(0) if i % 2 == 0 => 0,
                    Some(0) => 3,
                    Some(7) => 1,
                    Some(-3) => 2,
                    _ => u32::MAX,
                })
                .collect();
            for mask in 0..32 {
                let mut keys: Vec<_> = [-3, 0, 4, 7]
                    .into_iter()
                    .enumerate()
                    .filter_map(|(i, key)| (mask & (1 << i) != 0).then_some(key))
                    .flat_map(|key| [key, key])
                    .collect();
                if direction == SortDirection::Descending {
                    keys.reverse();
                }
                let has_null = mask & 16 != 0;
                for null_eq in [false, true] {
                    let order = SortOrder {
                        direction,
                        nulls,
                        null_eq,
                        nan_eq: false,
                    };
                    let run_hits = CompressedProbe::probe_run_end_ord(
                        &ends,
                        &values,
                        Some(&valid),
                        &keys,
                        has_null,
                        order,
                    );
                    let plain_hits =
                        CompressedProbe::probe_plain_ord(&plain, span, &keys, has_null, order);
                    let expected: Vec<_> = decoded
                        .iter()
                        .enumerate()
                        .filter_map(|(i, value)| {
                            let hit = match value {
                                Some(key) => keys.contains(key),
                                None => has_null && null_eq,
                            };
                            hit.then_some(i as u64)
                        })
                        .collect();
                    let check = |name: &str, hits: RowSet| {
                        let actual: Vec<_> = hits.to_runs_vec().into_iter().flatten().collect();
                        assert_eq!(actual, expected, "{name}, {order:?}, mask {mask}");
                    };
                    check("run ends", run_hits);
                    check("plain", plain_hits);
                    for hint in [false, true] {
                        let hits = CompressedProbe::probe_dict_ord(
                            &codes,
                            span,
                            &dictionary,
                            hint,
                            &keys,
                            has_null,
                            order,
                        );
                        check("dictionary", hits);
                    }
                }
            }
        }
    }
}

fn encode_test_fsst(strings: &[String]) -> (Vec<u64>, Vec<u8>, Vec<u8>, Vec<u32>, Vec<u32>) {
    // Build a real multi-byte symbol dictionary with inverted code order so compressed bytes
    // are deliberately NON-order-preserving relative to uncompressed UTF-8!
    // Code 0 -> "payload_", Code 1 -> "https://", Code 2 -> "example.", Code 3 -> "org/item"
    let dict: [&[u8]; 4] = [b"payload_", b"https://", b"example.", b"org/item"];
    let mut symbols = Vec::with_capacity(dict.len());
    let mut symbol_lengths = Vec::with_capacity(dict.len());
    for s in dict {
        let mut word = [0u8; 8];
        word[..s.len()].copy_from_slice(s);
        symbols.push(u64::from_le_bytes(word));
        symbol_lengths.push(u8::try_from(s.len()).unwrap_or(0));
    }

    let mut compressed_bytes = Vec::new();
    let mut offsets = Vec::with_capacity(strings.len() + 1);
    let mut uncompressed_lengths = Vec::with_capacity(strings.len());
    offsets.push(0);

    for s in strings {
        let b = s.as_bytes();
        let mut pos = 0;
        while pos < b.len() {
            let mut matched = None;
            for (code, pat) in dict.iter().enumerate() {
                if b[pos..].starts_with(pat) {
                    matched = Some((u8::try_from(code).unwrap_or(0), pat.len()));
                    break;
                }
            }
            if let Some((code, len)) = matched {
                compressed_bytes.push(code);
                pos += len;
            } else {
                compressed_bytes.push(FsstSymbolTable::ESCAPE_CODE);
                compressed_bytes.push(b[pos]);
                pos += 1;
            }
        }
        offsets.push(u32::try_from(compressed_bytes.len()).unwrap_or(0));
        uncompressed_lengths.push(u32::try_from(b.len()).unwrap_or(0));
    }

    (
        symbols,
        symbol_lengths,
        compressed_bytes,
        offsets,
        uncompressed_lengths,
    )
}

#[test]
fn alp_minus_zero_patch_and_dummy_fill_exclusion() {
    // Sorted floats containing `-0.0` (which ALP stores as an exception patch!), `+0.0`,
    // an unencodable `std::f64::consts::PI` (stored in patches while its encoded slot gets a
    // dummy fill integer matching index 0!), and normal 2-decimal floats (`e=2, f=0`).
    let raw = vec![
        -2.5,
        -1.25,
        -0.0,
        0.0,
        1.5,
        std::f64::consts::PI,
        4.0,
        10.25,
    ];
    let exponents = AlpExponents::new(2, 0);
    let (encoded, patch_indices, patch_values) = exponents.encode_f64_slice(&raw);

    // Verify ALP genuinely placed `-0.0` and `PI` into `patch_indices`!
    assert!(patch_indices.contains(&2), "-0.0 must be an ALP patch");
    assert!(patch_indices.contains(&5), "PI must be an ALP patch");

    let chunk = AlpF64Chunk {
        encoded: &encoded,
        exponents,
        patch_indices: &patch_indices,
        patch_values: &patch_values,
        nulls: SortedNullSpan::non_null(raw.len()),
    };

    let order = SortOrder::ascending_sql();
    // Probing `+0.0` MUST match BOTH index 2 (`-0.0` in patches) AND index 3 (`+0.0` in encoded)!
    let zero_hits = CompressedProbe::probe_alp_f64_fast(&chunk, &[0.0], false, order);
    assert_eq!(zero_hits, RowSet::from_range(2..4));

    // Probing `-2.5` (whose integer was copied as the dummy fill into index 5 for `PI`!)
    // MUST match ONLY index 0 and MUST NOT false-positive on patched index 5!
    let dummy_test = CompressedProbe::probe_alp_f64_fast(&chunk, &[-2.5], false, order);
    assert_eq!(dummy_test, RowSet::from_range(0..1));

    // Probing `PI` MUST match index 5 via patch lookup!
    let pi_hits =
        CompressedProbe::probe_alp_f64_fast(&chunk, &[std::f64::consts::PI], false, order);
    assert_eq!(pi_hits, RowSet::from_range(5..6));
}

#[test]
fn for_clamp_prevents_underflow_and_overflow_with_null_only_zones() {
    // Reference = 1_000, bit_width = 4 (max_delta = 15 -> values in 1_000..=1_015).
    // Pack 4 values: deltas [0, 3, 3, 12] -> logical [1000, 1003, 1003, 1012],
    // preceded by 2 leading NULLs (`NullsOrder::First`), total 6 rows.
    // Indices: 0=NULL, 1=NULL, 2=1000, 3=1003, 4=1003, 5=1012.
    // Pack 6 4-bit slots: [0, 0, 0, 3, 3, 12]
    let word: u64 = (3 << 12) | (3 << 16) | (12 << 20);
    let words = [word];
    let chunk = ForI64Chunk {
        reference: 1_000,
        bit_width: 4,
        packed_words: &words,
        nulls: SortedNullSpan {
            row_count: 6,
            null_count: 2,
        },
    };

    let order = SortOrder {
        direction: SortDirection::Ascending,
        nulls: NullsOrder::First,
        null_eq: true,
        nan_eq: false,
    };

    // `i64::MIN` and `999` (< reference) and `i64::MAX` (> reference + 15) must NOT underflow!
    let hits = CompressedProbe::probe_for_bitpacked_i64(
        &chunk,
        &[i64::MIN, -500, 999, 1_003, 1_016, i64::MAX],
        true,
        order,
    );
    assert_eq!(hits, RowSet::from_ranges([0..2, 3..5]));

    // Null-only zone check
    let null_only = ForI64Chunk {
        reference: 500,
        bit_width: 0,
        packed_words: &[],
        nulls: SortedNullSpan::null_only(128),
    };
    assert_eq!(
        CompressedProbe::probe_for_bitpacked_i64(&null_only, &[500], false, order),
        RowSet::empty()
    );
    assert_eq!(
        CompressedProbe::probe_for_bitpacked_i64(&null_only, &[500], true, order),
        RowSet::from_range(0..128)
    );
}

#[test]
fn fsst_sparse_and_dense_seams_match_exact_oracle() -> VortexResult<()> {
    // Generate 256 sorted non-order-preserving strings (varied prefixes/repetitions).
    let strings: Vec<String> = (0..256)
        .map(|i| format!("https://example.org/item/{:05}/payload_{}", i / 2, i % 2))
        .collect();
    let (symbols, symbol_lengths, compressed_bytes, offsets, uncompressed_lengths) =
        encode_test_fsst(&strings);

    let chunk = FsstChunk {
        table: FsstSymbolTable::new(&symbols, &symbol_lengths),
        compressed_bytes: &compressed_bytes,
        offsets: &offsets,
        uncompressed_lengths: &uncompressed_lengths,
        nulls: SortedNullSpan::non_null(strings.len()),
    };

    let order = SortOrder::ascending_sql();

    // 1. Sparse seam: 2 keys (`2 * 16 = 32 < 256`) -> `decoded_view` is `None`.
    let k0 = strings[14].as_bytes();
    let k1 = strings[201].as_bytes();
    let (sparse_rs, sparse_view) = CompressedProbe::probe_fsst_utf8(
        &chunk,
        &[k0, b"https://example.org/item/00050/zzz", k1],
        false,
        order,
    )?;
    assert!(sparse_view.is_none());
    // Note: strings[14] == strings[15] (`i / 2 == 7` when `i % 2` differs -> 14 is `payload_0`, 15 is `payload_1`).
    assert_eq!(sparse_rs, RowSet::from_ranges([14..15, 201..202]));

    // 2. Dense seam: 20 keys (`20 * 16 = 320 >= 256`) -> bulk decodes to `VarBinViewArray`!
    let dense_keys: Vec<&[u8]> = (0..20).map(|i| strings[i * 12].as_bytes()).collect();
    let (dense_rs, dense_view) =
        CompressedProbe::probe_fsst_utf8(&chunk, &dense_keys, false, order)?;
    assert!(dense_view.is_some());
    let expected: Vec<u64> = (0..20).map(|i| (i * 12) as u64).collect();
    assert_eq!(dense_rs, RowSet::from_indices(expected).unwrap());
    // A plausible total byte count cannot validate individual row boundaries.
    let mut corrupt = uncompressed_lengths.clone();
    corrupt[0] += 1;
    corrupt[1] -= 1;
    let bad = FsstChunk {
        uncompressed_lengths: &corrupt,
        ..chunk
    };
    assert!(CompressedProbe::probe_fsst_utf8(&bad, &dense_keys, false, order).is_err());
    Ok(())
}
