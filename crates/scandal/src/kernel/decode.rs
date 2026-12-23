//! Batch geometry and live admission for ordered decoders.

use super::morsel::{DEFAULT_CHUNK_ROWS, DEFAULT_WORKERS};

#[derive(Debug)]
pub(crate) struct DecodeWindow {
    pub(crate) rows: u32,
    pub(crate) bytes: usize,
    pipeline_share: usize,
}

impl DecodeWindow {
    pub(crate) fn new(
        rows: u64,
        max_rows: u32,
        row_bytes: usize,
        expected_workers: usize,
        capacity: usize,
    ) -> Self {
        // A decoder generally fixes its geometry before producing any tasks.
        // Size one useful batch against stable limits. Transient pressure
        // reduces overlap instead of fragmenting the whole stream.
        let row_bytes = row_bytes.max(1);
        // Byte limits apply to physical reads and optional work. A tiny
        // limit must not turn a vectorized decode into one task per row.
        // For small inputs keep at least 1/16 of the input together.
        let minimum = rows.div_ceil(16).min(1024);
        let rows = rows
            .min(DEFAULT_CHUNK_ROWS)
            .min(u64::from(max_rows))
            .min(((capacity / row_bytes) as u64).max(minimum))
            .max(1) as u32;
        Self {
            rows,
            bytes: (rows as usize).saturating_mul(row_bytes),
            // One scan worker can drive many independent decoder futures.
            // Divide the pipeline target among expected consumers, rounding
            // up so even oversized worker pools can make progress.
            pipeline_share: DEFAULT_WORKERS.div_ceil(expected_workers.max(1)),
        }
    }

    pub(crate) fn width(&self, read_slots: usize, headroom: usize) -> usize {
        // The next result is mandatory. Waiting for capacity here could
        // strand the very task that releases the current inputs.
        self.pipeline_share
            .min(read_slots)
            .min(headroom / self.bytes)
            .max(1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admission_respects_all_limits_except_for_the_minimum_progress_quantum() {
        for rows in [1, 200, u64::MAX] {
            for width in [0, 1, 8, usize::MAX] {
                for capacity in [0, 7, 512, usize::MAX] {
                    let window = DecodeWindow::new(rows, 100, width, 4, capacity);
                    let bytes = width.max(1) as u128;
                    let expected_rows = (1..=rows.min(100))
                        .rfind(|&n| u128::from(n) * bytes <= capacity as u128)
                        .unwrap_or(1)
                        .max(rows.div_ceil(16).min(100));
                    assert_eq!(u64::from(window.rows), expected_rows);
                    for slots in [0, 2, usize::MAX] {
                        for available in [0, 1024, usize::MAX] {
                            let expected = (1..=slots.min(4))
                                .rfind(|&n| {
                                    n as u128 * u128::from(expected_rows) * bytes
                                        <= available as u128
                                })
                                .unwrap_or(1);
                            assert_eq!(window.width(slots, available), expected);
                        }
                    }
                }
            }
        }
    }
}
