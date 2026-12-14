//! One bounded choice using only the opened indexes and the entering order.
//! All masks index 1024-row units, not individual rows. No sample estimates
//! or exact answers from this domain are available to this function.

use parquet::file::page_index::column_index::ColumnIndexMetaData;
use scandal::kernel::ObjectLatencyProfile;
use scandal_parquet::ParquetFile;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::COLUMNS;
use super::fixture::UNIT;

pub(super) fn label(order: &[usize]) -> String {
    order.iter().map(|&i| COLUMNS[i]).collect()
}

pub(super) struct Decision {
    pub order: Vec<usize>,
    pub potential_ns: u64,
}

#[derive(Default)]
struct Input {
    unresolved: u32,
    pages: Vec<(u32, u64)>,
}

impl Input {
    fn read(file: &ParquetFile, i: usize, live: &mut u32) -> VortexResult<Self> {
        let indexes = file
            .metadata()
            .page_index()
            .ok_or_else(|| vortex_err!("missing indexes"))?;
        let Some(ColumnIndexMetaData::INT64(index)) = indexes.column_index(0, i) else {
            vortex_bail!("expected INT64 index")
        };
        let locations = indexes
            .offset_index(0, i)
            .ok_or_else(|| vortex_err!("missing offsets"))?
            .page_locations();
        let mut input = Self::default();
        for (page, location) in locations.iter().enumerate() {
            let start = usize::try_from(location.first_row_index)?;
            let end = locations
                .get(page + 1)
                .map_or(Ok(24 * UNIT), |next| usize::try_from(next.first_row_index))?;
            assert_eq!(start % UNIT, 0);
            assert_eq!(end % UNIT, 0);
            let mask = (1_u32 << (end / UNIT)) - (1_u32 << (start / UNIT));
            if index.max_value(page) == Some(&0) {
                *live &= !mask;
            } else if index.min_value(page).is_none_or(|&v| v <= 0) {
                input.unresolved |= mask;
                input
                    .pages
                    .push((mask, u64::try_from(location.compressed_page_size)?));
            }
        }
        Ok(input)
    }

    fn bytes(&self) -> u64 {
        self.pages
            .iter()
            .filter(|(mask, _)| self.unresolved & mask != 0)
            .map(|(_, size)| size)
            .sum()
    }

    // A single potential later cold wave. No credit for partial coverage,
    // equal scopes, or retiring the filter on a projected input. Subtract
    // a full first read, with page bytes used as a conservative transfer
    // price even though the host only delays by RTT.
    fn potential(&self, inputs: &[Self], project_a: bool) -> u64 {
        let profile = ObjectLatencyProfile::object_store();
        let price =
            |bytes| profile.rtt_ns + bytes * 1_000_000_000 / profile.bandwidth_bytes_per_sec;
        let cost = price(self.bytes());
        inputs
            .iter()
            .enumerate()
            .filter(|(i, other)| {
                !(project_a && *i == 0)
                    && other.unresolved != 0
                    && other.unresolved != self.unresolved
                    && other.unresolved & !self.unresolved == 0
            })
            .map(|(_, other)| {
                // Compare two acquisitions to one if this candidate kills the
                // entire other scope. The baseline also incurs one first-wave RTT.
                (profile.rtt_ns + price(other.bytes())).saturating_sub(cost)
            })
            .max()
            .unwrap_or(0)
    }
}

impl Decision {
    pub fn new(
        file: &ParquetFile,
        current: &[usize],
        project_a: bool,
        input_count: usize,
    ) -> VortexResult<Self> {
        assert_eq!(file.metadata().num_row_groups(), 1);
        // Ordering two consumers of a single input cannot retire its read.
        if input_count == 1 {
            return Ok(Self {
                order: current.to_vec(),
                potential_ns: 0,
            });
        }
        assert_eq!(input_count, current.len());
        let mut live = (1 << 24) - 1;
        let mut inputs = (0..current.len())
            .map(|i| Input::read(file, i, &mut live))
            .collect::<VortexResult<Vec<_>>>()?;
        for input in &mut inputs {
            input.unresolved &= live;
            assert_ne!(input.unresolved, 0);
        }
        let mut order = current.to_vec();
        let mut best = 0;
        let mut potential_ns = 0;
        for (rank, &i) in current.iter().take(3).enumerate() {
            let gain = inputs[i].potential(&inputs, project_a);
            if gain > potential_ns {
                best = rank;
                potential_ns = gain;
            }
        }
        order[..=best].rotate_right(1);
        Ok(Self {
            order,
            potential_ns,
        })
    }
}
