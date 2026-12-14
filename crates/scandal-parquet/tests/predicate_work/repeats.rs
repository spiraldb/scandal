//! One file and row group. Only layouts without pruned runs can use
//! delivery starts as physical starts. Verify both against the page index.
use std::collections::BTreeMap;
use std::ops::Range;

use parquet::file::metadata::ParquetMetaData;
use scandal_parquet::page_trace::PageDecode;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::{Case, ROWS};

#[derive(Default)]
pub(super) struct Decodes(Vec<(u64, PageDecode)>);

impl Decodes {
    pub(super) fn record(&mut self, start: Option<u64>, pages: &[PageDecode]) -> VortexResult<()> {
        for &page in pages {
            let start = start.ok_or_else(|| vortex_err!("page outside a morsel"))?;
            self.0.push((start, page));
        }
        Ok(())
    }

    pub(super) fn report(
        self,
        case: Case,
        meta: &ParquetMetaData,
        transfers: &[Range<u64>],
    ) -> VortexResult<()> {
        let (anchor, stride) = match case {
            Case::Misaligned => ("row", 512),
            Case::Wide => ("b", 256),
            _ => return Ok(()),
        };
        let index = meta
            .page_index()
            .ok_or_else(|| vortex_err!("missing indexes"))?;
        let mut pages = BTreeMap::new();
        for (col, field) in ["row", "a", "b"].into_iter().enumerate() {
            let locations = index
                .offset_index(0, col)
                .ok_or_else(|| vortex_err!("missing offsets"))?
                .page_locations();
            for (i, page) in locations.iter().enumerate() {
                let first = u64::try_from(page.first_row_index)?;
                let end = locations
                    .get(i + 1)
                    .map(|p| u64::try_from(p.first_row_index))
                    .transpose()?
                    .unwrap_or(ROWS);
                let offset = u64::try_from(page.offset)?;
                let len = usize::try_from(page.compressed_page_size)?;
                assert!(
                    pages
                        .insert(offset, (field, i, first..end, len, Vec::new()))
                        .is_none()
                );
            }
        }
        for (start, page) in self.0 {
            let PageDecode::Indexed {
                offset,
                dictionary: false,
                stored_bytes,
                body_bytes,
                codec_bytes,
            } = page
            else {
                vortex_bail!("unexpected page on plain fixture")
            };
            let (_, _, rows, len, visits) = pages
                .get_mut(&offset)
                .ok_or_else(|| vortex_err!("unknown offset {offset}"))?;
            assert_eq!(stored_bytes, *len);
            assert_eq!(start % stride, 0);
            assert!(start < rows.end && start + stride > rows.start);
            visits.push((start, body_bytes, codec_bytes.unwrap_or_default()));
        }
        // The dense misaligned case and the sparse wide case both need
        // every intersecting page. Check that explanation one page at a time.
        for (offset, (field, page, rows, len, mut visits)) in pages {
            visits.sort_unstable();
            let expected = (rows.start / stride..=(rows.end - 1) / stride).map(|i| i * stride);
            assert!(
                visits.iter().map(|v| v.0).eq(expected),
                "{case:?} {field} page {page}"
            );
            let end = offset + u64::try_from(len)?;
            let covering = transfers
                .iter()
                .filter(|r| r.start <= offset && r.end >= end)
                .count();
            assert!(covering > 0);
            for pair in visits.windows(2) {
                let (prev, _, _) = pair[0];
                let (next, body, codec) = pair[1];
                println!(
                    "repeat,{case:?},0,{anchor},{field},{page},{offset},{},{},{prev},{next},cross_window,{len},{body},{codec},{covering}",
                    rows.start, rows.end
                );
            }
        }
        Ok(())
    }
}
