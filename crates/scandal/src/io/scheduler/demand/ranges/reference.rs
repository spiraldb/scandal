//! Frozen selection policy from 3c6c3fb, instrumented for comparison.

use super::{
    Alignment, ByteRead, CoalesceConfig, Counts, MemoryPlacement, ReadMemberKeys, SessionId,
    StripeDemand,
};

impl StripeDemand {
    #[expect(
        clippy::too_many_arguments,
        reason = "Preserve the original signature plus a test counter"
    )]
    pub(super) fn reference(
        &self,
        counts: &mut Counts,
        seed_placement: MemoryPlacement,
        seed_offset: u64,
        seed_len: u32,
        seed_align: Alignment,
        cfg: Option<CoalesceConfig>,
        session_filter: Option<SessionId>,
    ) -> (ByteRead, ReadMemberKeys) {
        let mut start = seed_offset;
        let mut end = seed_offset.saturating_add(u64::from(seed_len));
        let mut max_align = seed_align;
        let mut members = ReadMemberKeys::new();
        members.push((
            ByteRead::range_aligned(seed_offset, seed_len, seed_align),
            seed_placement,
        ));

        let Some(config) = cfg else {
            return (ByteRead::range_aligned(start, seed_len, max_align), members);
        };

        if u64::from(seed_len) < config.max_span_bytes {
            let alignment = |off, len| {
                let entry = &self.entries[&(ByteRead::range(off, len), seed_placement)];
                session_filter
                    .is_none_or(|id| entry.has_session(id))
                    .then(|| entry.alignment())
            };
            let first = (seed_placement, 0, 0);
            let pivot = (seed_placement, seed_offset, 0);
            let last = (seed_placement, u64::MAX, u32::MAX);
            let mut skipped_right: Vec<(u64, u32, Alignment)> = Vec::new();
            let mut skipped_left: Vec<(u64, u32, Alignment)> = Vec::new();

            let seed_start = start;
            let mut useful_bytes = end.saturating_sub(start);
            let mut right_cov_end = end;
            let mut left_cov_start = seed_start;

            // Grow right across offsets >= seed_offset within `seed_placement`.
            for &(_, off, len) in self.wanted_ranges.range(pivot..=last) {
                if off == seed_offset && len == seed_len {
                    continue;
                }
                counts.inspected += 1;
                let gap = off.saturating_sub(end);
                if gap > config.max_gap_bytes {
                    break;
                }
                let Some(align) = alignment(off, len) else {
                    continue;
                };
                let mut cand_align = max_align.max(align);
                let cand_right = off.saturating_add(u64::from(len));
                let mut cand_end = end.max(cand_right);
                for &(so, sl, sa) in &skipped_right {
                    counts.inspected += 1;
                    cand_end = cand_end.max(so.saturating_add(u64::from(sl)));
                    cand_align = cand_align.max(sa);
                }
                let align_mask = (cand_align.exponent() as u64).min(62);
                let step = 1u64 << align_mask;
                let aligned_start = start & !(step - 1);
                let span = cand_end.saturating_sub(aligned_start);
                if span <= config.max_span_bytes && span <= u64::from(u32::MAX) {
                    let mut total_useful = useful_bytes;
                    let mut cov_e = right_cov_end;
                    for &(so, sl, _) in &skipped_right {
                        counts.inspected += 1;
                        let se = so.saturating_add(u64::from(sl));
                        total_useful =
                            total_useful.saturating_add(se.saturating_sub(so.max(cov_e)));
                        cov_e = cov_e.max(se);
                    }
                    total_useful =
                        total_useful.saturating_add(cand_right.saturating_sub(off.max(cov_e)));
                    cov_e = cov_e.max(cand_right);

                    let allows = gap <= config.unconditional_gap_bytes
                        || span <= total_useful.saturating_mul(2);
                    if allows {
                        for (so, sl, sa) in skipped_right.drain(..) {
                            members.push((ByteRead::range_aligned(so, sl, sa), seed_placement));
                        }
                        start = aligned_start;
                        end = cand_end;
                        max_align = cand_align;
                        useful_bytes = total_useful;
                        right_cov_end = cov_e;
                        members.push((ByteRead::range_aligned(off, len, align), seed_placement));
                    } else {
                        counts.staged += 1;
                        skipped_right.push((off, len, align));
                    }
                }
            }

            // Grow left across offsets < seed_offset in reverse order within `seed_placement`.
            for &(_, off, len) in self.wanted_ranges.range(first..pivot).rev() {
                counts.inspected += 1;
                let Some(align) = alignment(off, len) else {
                    continue;
                };
                let cand_right = off.saturating_add(u64::from(len));
                let gap = start.saturating_sub(cand_right);
                if gap > config.max_gap_bytes {
                    break;
                }
                let mut cand_align = max_align.max(align);
                let mut raw_start = start.min(off);
                let mut cand_end = end.max(cand_right);
                for &(so, sl, sa) in &skipped_left {
                    counts.inspected += 1;
                    raw_start = raw_start.min(so);
                    cand_end = cand_end.max(so.saturating_add(u64::from(sl)));
                    cand_align = cand_align.max(sa);
                }
                let step = 1u64 << (cand_align.exponent() as u64).min(62);
                let aligned_start = raw_start & !(step - 1);
                let span = cand_end.saturating_sub(aligned_start);
                if span <= config.max_span_bytes && span <= u64::from(u32::MAX) {
                    let mut total_useful = useful_bytes;
                    let mut cov_s = left_cov_start;
                    for &(so, sl, _) in &skipped_left {
                        counts.inspected += 1;
                        let se = so.saturating_add(u64::from(sl));
                        total_useful =
                            total_useful.saturating_add(se.min(cov_s).saturating_sub(so));
                        cov_s = cov_s.min(so);
                    }
                    total_useful =
                        total_useful.saturating_add(cand_right.min(cov_s).saturating_sub(off));
                    cov_s = cov_s.min(off);

                    let allows = gap <= config.unconditional_gap_bytes
                        || span <= total_useful.saturating_mul(2);
                    if allows {
                        for (so, sl, sa) in skipped_left.drain(..) {
                            members.push((ByteRead::range_aligned(so, sl, sa), seed_placement));
                        }
                        start = aligned_start;
                        end = cand_end;
                        max_align = cand_align;
                        useful_bytes = total_useful;
                        left_cov_start = cov_s;
                        members.push((ByteRead::range_aligned(off, len, align), seed_placement));
                    } else {
                        counts.staged += 1;
                        skipped_left.push((off, len, align));
                    }
                }
            }
        }

        let phys_len = u32::try_from(end - start).unwrap_or(u32::MAX);
        let physical = ByteRead::range_aligned(start, phys_len, max_align);
        counts.emitted += members.len() as u64;
        (physical, members)
    }
}
