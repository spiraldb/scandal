//! One physical leaf path through a nested schema. Input is a resident
//! uncompressed page. Output positions are packed in selected parent order.

mod counts;
mod runs;

use std::ops::Range;
use vortex_error::VortexExpect;

use crate::pages::PageValidity;
use arrow_buffer::BooleanBufferBuilder;
use parquet::basic::Encoding;
use parquet::column::page::Page;
use scandal::kernel::RowSet;
use vortex_buffer::BitBuffer;

pub use counts::{Counts, indexed_rows};
use runs::Runs;

type Result<T> = std::result::Result<T, &'static str>;

/// Mask below the first set bit, or the whole word if there is none.
fn before(bits: u64) -> u64 {
    !bits & bits.wrapping_sub(1)
}

/// Logical nodes, outermost first. True means optional. A map has a
/// required entry struct below it. Omit Parquet's repeated wrapper groups.
#[derive(Clone, Copy, Debug)]
pub enum Node {
    Struct(bool),
    List(bool),
    Map(bool),
    Leaf(bool),
}

struct Step {
    defined: u16,
    repeated: bool,
}

/// Compiled once per leaf. Repetition r resumes at the child of list r.
pub struct Path {
    steps: Vec<Step>,
    lists: Vec<u16>,
    max_def: u16,
}

/// The preceding definition determines which repeated ancestors are open.
/// Use the same path and immutable selection throughout a page chain.
#[derive(Clone, Copy, Debug, Default)]
pub struct Carry {
    next: u64,
    previous: u16,
}

impl Carry {
    /// Start at a proven row boundary.
    pub fn at(row: u64) -> Self {
        Self {
            next: row,
            previous: 0,
        }
    }

    pub fn next_row(self) -> u64 {
        self.next
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Layer<T = Vec<bool>> {
    /// Effective validity, including null struct ancestors.
    pub valid: T,
    /// Lists and maps only. The first bound counts children continuing
    /// the previous piece's last parent. Zero at a row boundary.
    pub offsets: Vec<u64>,
}

impl Layer {
    /// Join consecutive pieces of the same layer and selection.
    pub fn append(&mut self, next: Self) {
        if self.valid.is_empty() && self.offsets == [0] {
            *self = next;
            return;
        }
        self.valid.extend(next.valid);
        if let Some(last) = self.offsets.pop() {
            self.offsets
                .extend(next.offsets.into_iter().map(|v| last + v));
        }
    }
}

pub struct Piece<'a> {
    pub layers: Vec<Layer>,
    /// Runs of dense, non-null value ordinals within this page.
    pub values: Vec<Range<usize>>,
    /// Borrowed encoded payload, untouched even when the selection is full.
    pub data: &'a [u8],
    pub carry: Carry,
}

impl Path {
    pub fn new(nodes: &[Node]) -> Result<Self> {
        if !matches!(nodes.last(), Some(Node::Leaf(_))) {
            return Err("missing leaf");
        }
        let mut steps = Vec::with_capacity(nodes.len());
        let mut lists = Vec::new();
        let mut def = 0_u16;
        for (i, &node) in nodes.iter().enumerate() {
            if matches!(node, Node::Leaf(_)) && i + 1 != nodes.len() {
                return Err("interior leaf");
            }
            let optional = match node {
                Node::List(v) | Node::Map(v) | Node::Leaf(v) | Node::Struct(v) => v,
            };
            def += u16::from(optional);
            let repeated = matches!(node, Node::List(_) | Node::Map(_));
            steps.push(Step {
                defined: def,
                repeated,
            });
            if repeated {
                lists.push(def);
                def += 1;
            }
            if def > i16::MAX as u16 {
                return Err("level exceeds Parquet limit");
            }
        }
        Ok(Self {
            steps,
            lists,
            max_def: def,
        })
    }

    pub(crate) fn matches(&self, rep: i16, def: i16) -> bool {
        self.lists.len() == rep as usize && self.max_def == def as u16
    }

    pub(crate) fn depth(&self) -> usize {
        self.steps.len() - 1
    }

    pub(crate) fn thresholds(&self) -> &[u16] {
        &self.lists
    }

    pub fn decode<'a>(&self, page: &'a Page, carry: Carry, keep: &RowSet) -> Result<Piece<'a>> {
        let mut layers = self.layers(0);
        let mut values = Vec::new();
        let mut carry = carry;
        let (data, valid) = self.decode_page(
            page,
            &mut carry,
            u64::MAX,
            &mut layers,
            Some((keep, &mut values)),
        )?;
        layers.push(Layer {
            valid,
            offsets: vec![],
        });
        let layers = layers
            .into_iter()
            .map(|l| Layer {
                valid: match l.valid.finish() {
                    PageValidity::Nullable { valid, .. } => valid.iter().collect(),
                    all => vec![true; all.logical_len()],
                },
                offsets: l.offsets,
            })
            .collect();
        Ok(Piece {
            layers,
            values,
            data,
            carry,
        })
    }

    pub(crate) fn layers(&self, first: usize) -> Vec<Layer<Bits>> {
        self.steps[first..self.depth()]
            .iter()
            .map(|step| Layer {
                valid: Bits::default(),
                offsets: if step.repeated { vec![0] } else { vec![] },
            })
            .collect()
    }

    /// Append to the same offsets across page boundaries. Only a caller
    /// selecting parents here needs physical value ranges.
    pub(crate) fn decode_page<'a>(
        &self,
        page: &'a Page,
        carry: &mut Carry,
        limit: u64,
        layers: &mut [Layer<Bits>],
        mut selection: Option<(&RowSet, &mut Vec<Range<usize>>)>,
    ) -> Result<(&'a [u8], Bits)> {
        let max_rep = u16::try_from(self.lists.len()).map_err(|_| "level exceeds Parquet limit")?;
        let counts = Counts::page(page, max_rep != 0)?;
        let mut left = usize::try_from(counts.entries).map_err(|_| "page too large")?;
        let mut data = page.buffer().as_ref();
        let mut reps = stream(page, &mut data, max_rep, true)?;
        let mut defs = stream(page, &mut data, self.max_def, false)?;
        let first = self.depth() - layers.len();
        let parents = &self.steps[first..self.depth()];
        let enclosing = self.steps[..first].iter().filter(|s| s.repeated).count();
        let resume = u16::try_from(enclosing).map_err(|_| "level exceeds Parquet limit")?;
        let mut leaf = Bits::default();
        let start = carry.next;
        let mut physical = 0;
        if counts.rows.is_some() && left != 0 {
            carry.previous = 0;
        }
        let end = counts
            .rows
            .and_then(|rows| start.checked_add(rows))
            .unwrap_or(limit)
            .min(limit);
        while left != 0 {
            reps.fill()?;
            defs.fill()?;
            let mut n = reps.len.min(defs.len);
            let row = carry.next;
            let continuation = reps.ge(1);
            if selection.is_some() && continuation == 0 {
                n = n.min(64);
            }
            let repeat = n > 64;
            let (lanes, copies) = if repeat { (1, n) } else { (n, 1) };
            let mask = u64::MAX >> (64 - lanes);
            let roots = mask & !continuation;
            carry.next = row
                .checked_add(roots.count_ones() as u64 * copies as u64)
                .filter(|&next| next <= end)
                .ok_or("too many rows in Parquet page")?;
            let mut selected = mask;
            if let Some((keep, _)) = &selection {
                let mut bits = roots;
                selected = if row > 0 && keep.contains(row - 1) {
                    before(bits) & mask
                } else {
                    0
                };
                for at in row..carry.next {
                    let prefix = before(bits);
                    bits &= bits - 1;
                    if keep.contains(at) {
                        selected |= before(bits) & !prefix & mask;
                    }
                }
            }
            for (i, &threshold) in self.lists.iter().enumerate() {
                let open = defs.ge(threshold + 1);
                let prior = (open << 1) | u64::from(carry.previous > threshold);
                if reps.ge(u16::try_from(i).map_err(|_| "level exceeds Parquet limit")? + 1)
                    & mask
                    & !(open & prior)
                    != 0
                {
                    return Err("repetition without open list");
                }
            }
            // A list's child starts become the next layer's slots. Prefix
            // counts give bounds even when this word starts inside a list.
            let mut depth = resume;
            let mut starts = if enclosing == 0 {
                roots & selected
            } else {
                selected & !reps.ge(depth + 1) & defs.ge(self.lists[enclosing - 1] + 1)
            };
            for (s, layer) in parents.iter().zip(layers.iter_mut()) {
                if selected == 0 {
                    break;
                }
                layer.valid.append(starts, defs.ge(s.defined), copies);
                if s.repeated {
                    depth += 1;
                    let open = defs.ge(s.defined + 1);
                    let child = selected & !reps.ge(depth + 1) & open;
                    let last = *layer.offsets.last().vortex_expect("offsets start at zero");
                    if repeat && starts != 0 {
                        layer
                            .offsets
                            .extend((1..=n as u64).map(|i| last + i * child));
                    } else {
                        while starts != 0 {
                            let prefix = before(starts);
                            *layer
                                .offsets
                                .last_mut()
                                .vortex_expect("offsets start at zero") =
                                last + (child & prefix).count_ones() as u64;
                            layer.offsets.push(last);
                            starts &= starts - 1;
                        }
                        *layer
                            .offsets
                            .last_mut()
                            .vortex_expect("offsets start at zero") =
                            last + child.count_ones() as u64 * copies as u64;
                    }
                    starts = child;
                }
            }
            let present = defs.ge(self.max_def) & mask;
            leaf.append(starts, present, copies);
            // Only rejected physical values interrupt a range. Null markers
            // do not advance the rank.
            if let Some((_, values)) = &mut selection {
                let mut chosen = present & selected;
                while chosen != 0 {
                    let prefix = before(chosen);
                    let gap = present & !selected & !prefix;
                    let end = before(gap);
                    let a = physical + (present & prefix).count_ones() as usize * copies;
                    let b = physical + (present & end).count_ones() as usize * copies;
                    if let Some(last) = values.last_mut()
                        && last.end == a
                    {
                        last.end = b;
                    } else {
                        values.push(a..b);
                    }
                    chosen &= !end;
                }
            }
            physical += present.count_ones() as usize * copies;
            carry.previous = defs.level(lanes - 1);
            reps.advance(n);
            defs.advance(n);
            left -= n;
        }
        reps.finish()?;
        defs.finish()?;
        if counts.rows.is_some_and(|n| n != carry.next - start)
            || counts.present().is_some_and(|n| n != physical as u64)
        {
            return Err("levels disagree with page header");
        }
        Ok((data, leaf))
    }
}

#[derive(Default)]
pub(crate) struct Bits {
    pub len: usize,
    bits: Option<BooleanBufferBuilder>,
}

impl Bits {
    fn append(&mut self, mut starts: u64, present: u64, copies: usize) {
        let n = starts.count_ones() as usize * copies;
        let all = starts & !present == 0;
        if !all || self.bits.is_some() {
            let bits = self.bits.get_or_insert_with(|| {
                let mut bits = BooleanBufferBuilder::new(self.len + n);
                bits.append_n(self.len, true);
                bits
            });
            if all || starts & present == 0 {
                bits.append_n(n, all);
            } else if starts.trailing_ones() as usize == n {
                // Every level in this literal word starts a selected slot.
                bits.append_word(present, n);
            } else {
                while starts != 0 {
                    bits.append(present & (starts & starts.wrapping_neg()) != 0);
                    starts &= starts - 1;
                }
            }
        }
        self.len += n;
    }

    pub fn finish(self) -> PageValidity {
        match self.bits {
            None => PageValidity::AllValid(self.len),
            Some(bits) => {
                let valid = BitBuffer::from(bits.build());
                PageValidity::Nullable {
                    present_count: valid.true_count(),
                    valid,
                }
            }
        }
    }
}

#[expect(deprecated, reason = "v1 permits legacy BIT_PACKED levels")]
fn stream<'a>(page: &Page, data: &mut &'a [u8], max: u16, rep: bool) -> Result<Runs<'a>> {
    let count = page.num_values() as usize;
    let (len, legacy) = match page {
        Page::DataPage { .. } if max == 0 => (0, false),
        Page::DataPage {
            rep_level_encoding,
            def_level_encoding,
            ..
        } => {
            match if rep {
                rep_level_encoding
            } else {
                def_level_encoding
            } {
                Encoding::RLE => {
                    let prefix = data.split_off(..4).ok_or("missing level length")?;
                    (
                        u32::from_le_bytes(prefix.try_into().map_err(|_| "invalid size prefix")?)
                            as usize,
                        false,
                    )
                }
                Encoding::BIT_PACKED => ((count * (max.ilog2() as usize + 1)).div_ceil(8), true),
                _ => return Err("invalid level encoding"),
            }
        }
        Page::DataPageV2 {
            rep_levels_byte_len,
            def_levels_byte_len,
            ..
        } => {
            let n = if rep {
                *rep_levels_byte_len
            } else {
                *def_levels_byte_len
            };
            (n as usize, false)
        }
        Page::DictionaryPage { .. } => return Err("expected data page"),
    };
    Ok(Runs::new(
        data.split_off(..len).ok_or("short level stream")?,
        max,
        count,
        legacy,
    ))
}
