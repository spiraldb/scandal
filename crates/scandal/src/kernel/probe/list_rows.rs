//! Pure zero-I/O kernel mapping selected list parent runs + offsets/views to minimal element
//! [`RowSet`]s and compacted list boundaries.

use std::ops::Range;

use vortex_buffer::BitBuffer;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::kernel::row_set::RowSet;

/// Physical list boundary slices decoded only for the selected parent runs.
#[derive(Clone, Copy, Debug)]
pub(crate) enum ListMappingSlice<'a> {
    /// Packed `N + runs.len()` boundaries: for each selected parent run `r`, `r.len() + 1` offsets.
    Offsets(&'a [u64]),
    /// Packed `N` `(offset, size)` pairs for the selected parents in ascending parent order.
    Views {
        offsets: &'a [u64],
        sizes: &'a [u64],
    },
}

/// Compacted boundary representation addressing only the returned `elem_rows`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum CompactedListMapping {
    /// Single contiguous all-valid run shortcut: subtract `base` from the original `N + 1` offsets.
    RebasedOffsets { base: u64 },
    /// Compacted `N + 1` offsets addressing `0..=elem_rows.len()`.
    Offsets(Vec<u64>),
    /// Compacted `N` rank-remapped `(offsets, sizes)` addressing `0..elem_rows.len()`.
    Views { offsets: Vec<u64>, sizes: Vec<u64> },
}

/// Result of resolving selected list parent rows into their minimal element selection and
/// compacted reconstruction mapping.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CompactedListRows {
    pub(crate) elem_rows: RowSet,
    pub(crate) mapping: CompactedListMapping,
}

/// Resolves selected parent runs and their decoded metadata slices into the minimal element
/// [`RowSet`] and compacted offsets/views needed to reconstruct only those parent rows.
pub(crate) fn resolve_list_rows(
    parent_runs: &[Range<u64>],
    mapping: ListMappingSlice<'_>,
    valid: Option<&BitBuffer>,
    element_count: u64,
) -> VortexResult<CompactedListRows> {
    let mut parent_count = 0_u64;
    for run in parent_runs {
        vortex_ensure!(
            run.start <= run.end,
            "Invalid parent run {}..{}",
            run.start,
            run.end
        );
        parent_count = parent_count
            .checked_add(run.end - run.start)
            .ok_or_else(|| vortex_err!("List parent count overflow"))?;
    }
    let count = usize::try_from(parent_count)
        .map_err(|_| vortex_err!("List parent count exceeds address space"))?;
    vortex_ensure!(
        valid.is_none_or(|v| v.len() == count),
        "List validity length mismatch"
    );
    let effective_valid = valid.filter(|v| v.true_count() < v.len());

    match mapping {
        ListMappingSlice::Offsets(offsets) => {
            if count == 0 {
                return Ok(CompactedListRows {
                    elem_rows: RowSet::empty(),
                    mapping: CompactedListMapping::Offsets(vec![0]),
                });
            }
            let expected_offsets = count
                .checked_add(parent_runs.len())
                .ok_or_else(|| vortex_err!("List offset count overflow"))?;
            vortex_ensure!(
                offsets.len() == expected_offsets,
                "List boundary count mismatch: expected {expected_offsets}, got {}",
                offsets.len()
            );

            // Single contiguous all-valid run: O(1) bounds check, preserve encoded offsets.
            if parent_runs.len() == 1 && effective_valid.is_none() {
                let start = offsets[0];
                let end = offsets[count];
                vortex_ensure!(
                    start <= end && end <= element_count,
                    "Invalid element bounds {start}..{end} for {element_count} elements"
                );
                return Ok(CompactedListRows {
                    elem_rows: RowSet::from_range(start..end),
                    mapping: CompactedListMapping::RebasedOffsets { base: start },
                });
            }

            let mut elem_runs: Vec<Range<u64>> = Vec::new();
            let mut positions = Vec::with_capacity(count + 1);
            let mut compacted = 0_u64;
            let mut previous_end = 0_u64;
            let mut pos = 0usize;
            let mut boundary = 0usize;

            for run in parent_runs {
                for parent in run.clone() {
                    if effective_valid.is_some_and(|v| !v.value(pos)) {
                        positions.push(compacted);
                    } else {
                        let start = offsets[boundary];
                        let end = offsets[boundary + 1];
                        vortex_ensure!(
                            start <= end && end <= element_count,
                            "Invalid list span {start}..{end} at parent {parent} for {element_count} elements"
                        );
                        let size = end - start;
                        positions.push(compacted);
                        compacted = compacted.saturating_add(size);
                        if size > 0 {
                            vortex_ensure!(
                                start >= previous_end,
                                "List boundaries decrease across selected parents"
                            );
                            previous_end = end;
                            if let Some(last) = elem_runs.last_mut()
                                && last.end == start
                            {
                                last.end = end;
                            } else {
                                elem_runs.push(start..end);
                            }
                        }
                    }
                    pos += 1;
                    boundary += 1;
                }
                boundary += 1;
            }
            positions.push(compacted);
            Ok(CompactedListRows {
                elem_rows: RowSet::from_ranges(elem_runs),
                mapping: CompactedListMapping::Offsets(positions),
            })
        }
        ListMappingSlice::Views { offsets, sizes } => {
            vortex_ensure!(
                offsets.len() == count && sizes.len() == count,
                "List view metadata length mismatch: expected {count}, got {}/{}",
                offsets.len(),
                sizes.len()
            );
            if count == 0 {
                return Ok(CompactedListRows {
                    elem_rows: RowSet::empty(),
                    mapping: CompactedListMapping::Views {
                        offsets: Vec::new(),
                        sizes: Vec::new(),
                    },
                });
            }

            let mut elem_runs: Vec<Range<u64>> = Vec::new();
            let mut positions = Vec::with_capacity(count);
            let mut lengths = Vec::with_capacity(count);
            let mut pos = 0usize;

            for run in parent_runs {
                for parent in run.clone() {
                    if effective_valid.is_some_and(|v| !v.value(pos)) {
                        positions.push(0);
                        lengths.push(0);
                    } else {
                        let start = offsets[pos];
                        let size = sizes[pos];
                        let end = start.checked_add(size).ok_or_else(|| {
                            vortex_err!("List view endpoint overflow at parent {parent}")
                        })?;
                        vortex_ensure!(
                            end <= element_count,
                            "Invalid list view span {start}..{end} at parent {parent} for {element_count} elements"
                        );
                        if size == 0 {
                            positions.push(0);
                            lengths.push(0);
                        } else {
                            positions.push(start);
                            lengths.push(size);
                            elem_runs.push(start..end);
                        }
                    }
                    pos += 1;
                }
            }

            let elem_rows = RowSet::from_ranges(elem_runs);
            if !elem_rows.is_empty() {
                let ranks = elem_rows.ranks();
                for (start, &len) in positions.iter_mut().zip(&lengths) {
                    if len > 0 {
                        *start = ranks.before(*start);
                    }
                }
            }
            Ok(CompactedListRows {
                elem_rows,
                mapping: CompactedListMapping::Views {
                    offsets: positions,
                    sizes: lengths,
                },
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct XorShift64(u64);

    impl XorShift64 {
        fn next(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            x
        }

        fn gen_range(&mut self, upper: u64) -> u64 {
            if upper == 0 { 0 } else { self.next() % upper }
        }
    }

    fn materialize_elem_rows(rows: &RowSet) -> Vec<u64> {
        rows.to_runs_vec().into_iter().flatten().collect()
    }

    fn reconstruct_from_compacted(
        compacted: &CompactedListRows,
        raw_offsets: &[u64],
        valid: Option<&BitBuffer>,
    ) -> Vec<Option<Vec<u64>>> {
        let elems = materialize_elem_rows(&compacted.elem_rows);
        match &compacted.mapping {
            CompactedListMapping::RebasedOffsets { base } => (0..raw_offsets.len() - 1)
                .map(|i| {
                    if valid.is_some_and(|v| !v.value(i)) {
                        return None;
                    }
                    let s = (raw_offsets[i] - base) as usize;
                    let e = (raw_offsets[i + 1] - base) as usize;
                    Some(elems[s..e].to_vec())
                })
                .collect(),
            CompactedListMapping::Offsets(offs) => (0..offs.len() - 1)
                .map(|i| {
                    if valid.is_some_and(|v| !v.value(i)) {
                        return None;
                    }
                    let s = offs[i] as usize;
                    let e = offs[i + 1] as usize;
                    Some(elems[s..e].to_vec())
                })
                .collect(),
            CompactedListMapping::Views { offsets, sizes } => offsets
                .iter()
                .zip(sizes)
                .enumerate()
                .map(|(i, (&s, &len))| {
                    if valid.is_some_and(|v| !v.value(i)) {
                        return None;
                    }
                    let s = s as usize;
                    let e = s + len as usize;
                    Some(elems[s..e].to_vec())
                })
                .collect(),
        }
    }

    #[test]
    fn differential_offsets_oracle_across_selectivities() -> VortexResult<()> {
        let mut rng = XorShift64(0x9e37_79b9_7f4a_7c15);
        // Skewed selectivities: 0%, ~0.1%, 50%, ~99.9%, 100% (in parts per 1000).
        let selectivities = [0_u64, 1, 500, 999, 1000];
        let parent_counts = [1_usize, 16, 1000];

        for &n_parents in &parent_counts {
            // Build full monotone offsets + parent validity.
            let mut full_offsets = Vec::with_capacity(n_parents + 1);
            let mut cursor = 0_u64;
            full_offsets.push(cursor);
            let mut full_valid = Vec::with_capacity(n_parents);
            for _ in 0..n_parents {
                let len = match rng.gen_range(5) {
                    0 => 0,
                    1 => 1,
                    _ => rng.gen_range(8),
                };
                cursor += len;
                full_offsets.push(cursor);
                full_valid.push(rng.gen_range(10) != 0);
            }
            let elem_count = cursor;

            for &sel_permille in &selectivities {
                for use_validity in [false, true] {
                    let mut chosen = Vec::new();
                    for p in 0..n_parents {
                        if sel_permille == 1000
                            || (sel_permille > 0 && rng.gen_range(1000) < sel_permille)
                        {
                            chosen.push(p as u64);
                        }
                    }
                    let parent_rows = RowSet::from_indices(chosen.clone())?;
                    let runs = parent_rows.to_runs_vec();

                    // Pack offsets for selected runs only.
                    let mut packed_offsets = Vec::new();
                    for r in &runs {
                        for idx in r.start..=r.end {
                            packed_offsets.push(full_offsets[idx as usize]);
                        }
                    }
                    let packed_valid = use_validity.then(|| {
                        BitBuffer::from_iter(chosen.iter().map(|&p| full_valid[p as usize]))
                    });

                    let compacted = resolve_list_rows(
                        &runs,
                        ListMappingSlice::Offsets(&packed_offsets),
                        packed_valid.as_ref(),
                        elem_count,
                    )?;

                    // Brute-force oracle: reconstruct expected lists and minimal element union.
                    let mut expected_lists = Vec::with_capacity(chosen.len());
                    let mut expected_elems = Vec::new();
                    for &p in &chosen {
                        if use_validity && !full_valid[p as usize] {
                            expected_lists.push(None);
                        } else {
                            let s = full_offsets[p as usize];
                            let e = full_offsets[p as usize + 1];
                            expected_lists.push(Some((s..e).collect::<Vec<_>>()));
                            expected_elems.extend(s..e);
                        }
                    }
                    expected_elems.sort_unstable();
                    expected_elems.dedup();

                    assert_eq!(materialize_elem_rows(&compacted.elem_rows), expected_elems);
                    let actual_lists = reconstruct_from_compacted(
                        &compacted,
                        &packed_offsets,
                        packed_valid.as_ref(),
                    );
                    assert_eq!(actual_lists, expected_lists);
                }
            }
        }
        Ok(())
    }

    #[test]
    fn differential_views_oracle_with_overlaps_and_reordering() -> VortexResult<()> {
        let mut rng = XorShift64(0xfeed_face_cafe_beef);
        let selectivities = [0_u64, 1, 500, 999, 1000];
        let elem_count = 200_u64;
        let n_parents = 500_usize;

        let mut full_offsets = Vec::with_capacity(n_parents);
        let mut full_sizes = Vec::with_capacity(n_parents);
        let mut full_valid = Vec::with_capacity(n_parents);
        for _ in 0..n_parents {
            let size = if rng.gen_range(4) == 0 {
                0
            } else {
                rng.gen_range(12)
            };
            let start = rng.gen_range(elem_count - size + 1);
            full_offsets.push(start);
            full_sizes.push(size);
            full_valid.push(rng.gen_range(8) != 0);
        }

        for &sel_permille in &selectivities {
            for use_validity in [false, true] {
                let mut chosen = Vec::new();
                for p in 0..n_parents {
                    if sel_permille == 1000
                        || (sel_permille > 0 && rng.gen_range(1000) < sel_permille)
                    {
                        chosen.push(p as u64);
                    }
                }
                let parent_rows = RowSet::from_indices(chosen.clone())?;
                let runs = parent_rows.to_runs_vec();

                let packed_offsets: Vec<u64> =
                    chosen.iter().map(|&p| full_offsets[p as usize]).collect();
                let packed_sizes: Vec<u64> =
                    chosen.iter().map(|&p| full_sizes[p as usize]).collect();
                let packed_valid = use_validity
                    .then(|| BitBuffer::from_iter(chosen.iter().map(|&p| full_valid[p as usize])));

                let compacted = resolve_list_rows(
                    &runs,
                    ListMappingSlice::Views {
                        offsets: &packed_offsets,
                        sizes: &packed_sizes,
                    },
                    packed_valid.as_ref(),
                    elem_count,
                )?;

                let mut expected_lists = Vec::with_capacity(chosen.len());
                let mut expected_elems = Vec::new();
                for &p in &chosen {
                    if use_validity && !full_valid[p as usize] {
                        expected_lists.push(None);
                    } else {
                        let s = full_offsets[p as usize];
                        let e = s + full_sizes[p as usize];
                        expected_lists.push(Some((s..e).collect::<Vec<_>>()));
                        expected_elems.extend(s..e);
                    }
                }
                expected_elems.sort_unstable();
                expected_elems.dedup();

                assert_eq!(materialize_elem_rows(&compacted.elem_rows), expected_elems);
                let actual_lists =
                    reconstruct_from_compacted(&compacted, &[], packed_valid.as_ref());
                assert_eq!(actual_lists, expected_lists);
            }
        }
        Ok(())
    }

    #[test]
    #[expect(clippy::single_range_in_vec_init)]
    fn rejects_invalid_bounds_and_decreasing_offsets() {
        // Out of bounds element end.
        assert!(resolve_list_rows(&[0..1], ListMappingSlice::Offsets(&[0, 10]), None, 5).is_err());
        // Reversed single-span offset.
        assert!(resolve_list_rows(&[0..1], ListMappingSlice::Offsets(&[4, 2]), None, 5).is_err());
        // Non-monotone across disjoint runs.
        assert!(
            resolve_list_rows(
                &[0..1, 2..3],
                ListMappingSlice::Offsets(&[3, 5, 1, 2]),
                None,
                10
            )
            .is_err()
        );
        // View endpoint overflow.
        assert!(
            resolve_list_rows(
                &[0..1],
                ListMappingSlice::Views {
                    offsets: &[u64::MAX - 1],
                    sizes: &[4],
                },
                None,
                u64::MAX
            )
            .is_err()
        );
        // Validity length mismatch.
        let short = BitBuffer::from_iter([true]);
        assert!(
            resolve_list_rows(
                &[0..2],
                ListMappingSlice::Offsets(&[0, 1, 2]),
                Some(&short),
                5
            )
            .is_err()
        );
    }
}
