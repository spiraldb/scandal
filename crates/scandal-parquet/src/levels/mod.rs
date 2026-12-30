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
pub struct Layer {
    /// Effective validity, including null struct ancestors.
    pub valid: Vec<bool>,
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
        let (mut piece, leaf) = self.decode_page(page, carry, keep, 0)?;
        piece.layers.push(Layer {
            valid: match leaf {
                PageValidity::Nullable { valid, .. } => valid.iter().collect(),
                _ => vec![true; leaf.logical_len()],
            },
            offsets: vec![],
        });
        Ok(piece)
    }

    /// Keep leaf runs compressed until a missing value requires a bitmap.
    pub(crate) fn decode_page<'a>(
        &self,
        page: &'a Page,
        mut carry: Carry,
        keep: &RowSet,
        first: usize,
    ) -> Result<(Piece<'a>, PageValidity)> {
        let max_rep = u16::try_from(self.lists.len()).map_err(|_| "level exceeds Parquet limit")?;
        let counts = Counts::page(page, max_rep != 0)?;
        let mut left = usize::try_from(counts.entries).map_err(|_| "page too large")?;
        let mut data = page.buffer().as_ref();
        let mut reps = stream(page, &mut data, max_rep, true)?;
        let mut defs = stream(page, &mut data, self.max_def, false)?;
        let parents = &self.steps[first..self.depth()];
        let enclosing = self.steps[..first].iter().filter(|s| s.repeated).count();
        let resume = u16::try_from(enclosing).map_err(|_| "level exceeds Parquet limit")?;
        let mut leaf = Leaf::default();
        let mut layers: Vec<_> = parents
            .iter()
            .map(|s| Layer {
                valid: Vec::new(),
                offsets: if s.repeated { vec![0] } else { Vec::new() },
            })
            .collect();
        let mut values: Vec<Range<usize>> = Vec::new();
        let start = carry.next;
        let mut physical = 0;
        let dense = keep
            .bounds()
            .filter(|b| b.end - b.start == keep.len())
            .unwrap_or(0..0);
        let mut next = keep.first_at_or_after(start).unwrap_or(u64::MAX);
        let bitmap = keep.is_bitmap();
        let mut hit = start != 0 && keep.contains(start - 1);
        if counts.rows.is_some() && left != 0 {
            carry.previous = 0;
        }
        // With one repeated level and all definitions present the root
        // starts are the offsets themselves. Consume repetition runs once,
        // without producing and counting a selection word per ancestor.
        if left != 0
            && enclosing == 0
            && max_rep == 1
            && dense.start == 0
            && dense.end.saturating_sub(start) >= left as u64
        {
            defs.fill()?;
            if defs.len == left && defs.ge(self.max_def).trailing_ones() as usize >= left.min(64) {
                let depth = parents
                    .iter()
                    .position(|s| s.repeated)
                    .ok_or("missing list")?;
                let offsets = &mut layers[depth].offsets;
                offsets.clear();
                while left != 0 {
                    reps.fill()?;
                    let n = reps.len;
                    let word = reps.ge(1);
                    if physical == 0 && word & 1 != 0 && carry.previous <= self.lists[0] {
                        return Err("repetition without open list");
                    }
                    if word == 0 {
                        offsets.extend((physical as u64)..(physical + n) as u64);
                    } else {
                        let mut roots = !word & (u64::MAX >> (64 - n.min(64)));
                        while roots != 0 {
                            offsets.push((physical + roots.trailing_zeros() as usize) as u64);
                            roots &= roots - 1;
                        }
                    }
                    reps.advance(n);
                    physical += n;
                    left -= n;
                }
                let parents = offsets.len();
                // The first offset is also the continuation count for the
                // parent's tail on the previous page.
                offsets.push(physical as u64);
                for (i, layer) in layers.iter_mut().enumerate() {
                    layer
                        .valid
                        .resize(if i <= depth { parents } else { physical }, true);
                }
                leaf.len = physical;
                defs.advance(physical);
                carry.next = start.checked_add(parents as u64).ok_or("row overflow")?;
                carry.previous = self.max_def;
                values.push(0..physical);
            }
        }
        while left != 0 {
            reps.fill()?;
            defs.fill()?;
            let mut n = reps.len.min(defs.len);
            let row = carry.next;
            let continuation = reps.ge(1);
            // Only joint repeats can exceed a word. Split at a selection
            // boundary when the repeat represents new parents.
            let repeat = n > 64;
            if continuation == 0 && repeat {
                let stop = if row < next {
                    next
                } else if dense.contains(&row) {
                    dense.end
                } else {
                    row.saturating_add(1)
                };
                n = n
                    .min(usize::try_from(stop - row).unwrap_or(usize::MAX))
                    .max(1);
            }
            let (lanes, copies) = if repeat { (1, n) } else { (n, 1) };
            let mask = u64::MAX >> (64 - lanes);
            let roots = mask & !continuation;
            carry.next = row
                .checked_add(roots.count_ones() as u64 * copies as u64)
                .ok_or("row overflow")?;
            // Bits preceding the first new parent belong to the previous one.
            let mut selected = if hit { mask & before(roots) } else { 0 };
            if roots != 0 && carry.next > next {
                if row >= dense.start && carry.next <= dense.end {
                    selected |= mask & !before(roots);
                    next = if carry.next == dense.end {
                        u64::MAX
                    } else {
                        carry.next
                    };
                } else {
                    let mut bits = roots;
                    let mut at = row;
                    while bits != 0 && next < carry.next {
                        let prior = before(bits);
                        bits &= bits - 1;
                        let take = if bitmap {
                            keep.contains(at)
                        } else {
                            at == next
                        };
                        if take {
                            selected |= mask & before(bits) & !prior;
                            if !bitmap {
                                next = keep.first_at_or_after(at + 1).unwrap_or(u64::MAX);
                            }
                        }
                        at += 1;
                    }
                    if bitmap {
                        next = keep.first_at_or_after(carry.next).unwrap_or(u64::MAX);
                    }
                }
            }
            hit = selected >> (lanes - 1) != 0;
            // Rejected repetitions still need both neighbouring definitions.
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
            for (s, layer) in parents.iter().zip(&mut layers) {
                if selected == 0 {
                    break;
                }
                let valid = defs.ge(s.defined);
                let size = starts.count_ones() as usize * copies;
                if starts & !valid == 0 || repeat {
                    layer
                        .valid
                        .resize(layer.valid.len() + size, starts & valid != 0);
                } else {
                    let mut bits = starts;
                    while bits != 0 {
                        layer.valid.push(valid & (bits & bits.wrapping_neg()) != 0);
                        bits &= bits - 1;
                    }
                }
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
        Ok((
            Piece {
                layers,
                values,
                data,
                carry,
            },
            leaf.finish(),
        ))
    }
}

#[derive(Default)]
struct Leaf {
    len: usize,
    bits: Option<BooleanBufferBuilder>,
}

impl Leaf {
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

    fn finish(self) -> PageValidity {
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
