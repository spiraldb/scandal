use vortex_error::{VortexResult, vortex_ensure};

use crate::Layout;

pub(crate) const MAGIC: &[u8; 4] = b"TINY";
pub(crate) const TRAILER: usize = 8;

#[derive(Clone, Copy)]
pub(crate) struct Range {
    pub off: u64,
    pub len: u64,
}

pub(crate) struct Group {
    pub rows: u64,
    pub ids: Range,
    pub statuses: Range,
    pub dictionary: Option<(Range, u64)>,
}

pub(crate) struct Footer {
    pub groups: Vec<Group>,
    pub bounds: Vec<(i64, i64)>,
}

impl Layout {
    fn dictionary(self) -> bool {
        matches!(self, Self::Dictionary | Self::Paged)
    }

    pub(crate) fn parse_footer(self, bytes: &[u8]) -> VortexResult<Footer> {
        let width = match self {
            Self::Plain => 5,
            Self::Statistics => 7,
            Self::Dictionary | Self::Paged => 10,
        };
        vortex_ensure!(bytes.len().is_multiple_of(width * 8), "truncated footer");
        let mut groups = Vec::new();
        let mut bounds = Vec::new();
        for words in bytes.as_chunks::<8>().0.chunks_exact(width) {
            let word = |i: usize| u64::from_le_bytes(words[i]);
            let range = |i| Range {
                off: word(i),
                len: word(i + 1),
            };
            let dictionary = self.dictionary().then(|| (range(3), word(5)));
            groups.push(Group {
                rows: word(0),
                ids: range(1),
                statuses: if dictionary.is_some() {
                    range(6)
                } else {
                    range(3)
                },
                dictionary,
            });
            if self != Self::Plain {
                bounds.push((word(width - 2) as i64, word(width - 1) as i64));
            }
        }
        Ok(Footer { groups, bounds })
    }

    pub fn sample(self) -> VortexResult<Vec<u8>> {
        let mut data = Vec::new();
        let mut footer = Vec::new();
        let mut groups = Vec::new();
        let labels = ["paid", "shipped", "pending", "refunded"];
        let rows = 20_000u64;
        for group in 0..4 {
            let first = group * rows;
            let ids = data.len() as u64;
            for id in first..first + rows {
                data.extend(id.to_le_bytes());
            }
            let statuses = data.len() as u64;
            for row in 0..rows {
                let code = if first + row == 40_500 {
                    3
                } else {
                    u16::try_from(row % 3)?
                };
                if self.dictionary() {
                    data.extend(code.to_le_bytes());
                } else {
                    write_string(&mut data, labels[usize::from(code)])?;
                }
            }
            groups.push((first, ids, statuses, data.len() as u64 - statuses));
        }

        // Put all dictionaries in the initial tail read.
        for (first, ids, statuses, len) in groups {
            let mut record = vec![rows, ids, statuses - ids];
            if self.dictionary() {
                let start = data.len() as u64;
                let count = if (first..first + rows).contains(&40_500) {
                    4
                } else {
                    3
                };
                for label in &labels[..count] {
                    write_string(&mut data, label)?;
                }
                record.extend([start, data.len() as u64 - start, count as u64]);
            }
            record.extend([statuses, len]);
            if self != Self::Plain {
                record.extend([first, first + rows - 1]);
            }
            footer.extend(record.into_iter().flat_map(u64::to_le_bytes));
        }
        data.extend_from_slice(&footer);
        data.extend(u32::try_from(footer.len())?.to_le_bytes());
        data.extend(MAGIC);
        Ok(data)
    }
}

fn write_string(data: &mut Vec<u8>, value: &str) -> VortexResult<()> {
    data.extend(u32::try_from(value.len())?.to_le_bytes());
    data.extend(value.as_bytes());
    Ok(())
}
