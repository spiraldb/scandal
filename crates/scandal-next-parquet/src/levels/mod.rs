//! One physical leaf path through a nested schema. Input is a resident
//! uncompressed page. Output positions are packed in selected parent order.

mod counts;
mod runs;

use std::ops::Range;

use parquet::basic::Encoding;
use parquet::column::page::Page;
use scandal::kernel::RowSet;

pub use counts::{Counts, indexed_rows};
use runs::Runs;

type Result<T> = std::result::Result<T, &'static str>;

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
    resume: Vec<usize>,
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
    pub fn at(row: u64) -> Self { Self { next: row, previous: 0 } }

    pub fn next_row(self) -> u64 { self.next }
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
        self.valid.extend(next.valid);
        if let Some(last) = self.offsets.pop() {
            self.offsets.extend(next.offsets.into_iter().map(|v| last + v));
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
        if !matches!(nodes.last(), Some(Node::Leaf(_))) { return Err("missing leaf"); }
        let mut steps = Vec::with_capacity(nodes.len());
        let mut resume = vec![0];
        let mut def = 0;
        for (i, &node) in nodes.iter().enumerate() {
            if matches!(node, Node::Leaf(_)) && i+1 != nodes.len() { return Err("interior leaf"); }
            let optional = match node {
                Node::List(v) | Node::Map(v) | Node::Leaf(v) | Node::Struct(v) => v,
            };
            def += usize::from(optional);
            let repeated = matches!(node, Node::List(_) | Node::Map(_));
            steps.push(Step { defined: def as u16, repeated });
            if repeated {
                resume.push(i+1);
                def += 1;
            }
            if def > i16::MAX as usize { return Err("level exceeds Parquet limit"); }
        }
        Ok(Self { steps, resume, max_def: def as u16 })
    }

    pub fn decode<'a>(&self, page: &'a Page, mut carry: Carry, keep: &RowSet) -> Result<Piece<'a>> {
        let max_rep = (self.resume.len()-1) as u16;
        let counts = Counts::page(page, max_rep != 0)?;
        let count = counts.entries as usize;
        let mut data = page.buffer().as_ref();
        let mut reps = stream(page, &mut data, max_rep, true)?;
        let mut defs = stream(page, &mut data, self.max_def, false)?;
        let mut layers: Vec<_> = self.steps.iter().map(|s| Layer {
            valid: Vec::new(), offsets: if s.repeated { vec![0] } else { Vec::new() },
        }).collect();
        let mut values: Vec<Range<usize>> = Vec::new();
        let start = carry.next;
        let dense = keep.bounds().filter(|rows| rows.end - rows.start == keep.len());
        let mut physical = 0;
        let mut left = count;
        let (mut r, mut nr) = (0,0);
        let (mut d, mut nd) = (0,0);
        while left != 0 {
            if nr == 0 { (r,nr) = reps.next()?; }
            if nd == 0 { (d,nd) = defs.next()?; }
            let mut n = nr.min(nd);
            let first = self.resume[r as usize];
            let selected = if r == 0 {
                // Jump over whole runs of rejected parents, even for a
                // billion null or empty lists encoded as one pair of runs.
                let row = carry.next;
                let hit = if let Some(rows) = &dense {
                    if row < rows.start {
                        n = n.min((rows.start - row) as usize);
                        false
                    } else if row < rows.end {
                        n = n.min((rows.end - row) as usize);
                        true
                    } else {
                        false
                    }
                } else if n == 1 {
                    keep.contains(row)
                } else {
                    match keep.first_at_or_after(row) {
                        Some(next) if next == row => { n = 1; true }
                        Some(next) => { n = n.min((next-row) as usize); false }
                        None => false,
                    }
                };
                carry.next = row.checked_add(n as u64).ok_or("row overflow")?;
                hit
            } else {
                let threshold = self.steps[first-1].defined;
                if carry.previous <= threshold || d <= threshold || (left == count && counts.rows.is_some()) {
                    return Err("repetition without open list");
                }
                keep.contains(carry.next-1)
            };
            if selected {
                if first != 0 {
                    let offsets = &mut layers[first-1].offsets;
                    *offsets.last_mut().unwrap() += n as u64;
                }
                for (s, layer) in self.steps[first..].iter().zip(&mut layers[first..]) {
                    layer.valid.extend(std::iter::repeat_n(d >= s.defined, n));
                    if s.repeated {
                        let last = *layer.offsets.last().unwrap();
                        if d <= s.defined {
                            layer.offsets.extend(std::iter::repeat_n(last,n));
                            break;
                        }
                        layer.offsets.extend(last+1..=last+n as u64);
                    }
                }
                if d == self.max_def {
                    if let Some(last) = values.last_mut() && last.end == physical {
                        last.end += n;
                    } else {
                        values.push(physical..physical+n);
                    }
                }
            }
            if d == self.max_def { physical += n; }
            carry.previous = d;
            nr -= n;
            nd -= n;
            left -= n;
        }
        reps.finish()?;
        defs.finish()?;
        if counts.rows.is_some_and(|n| n != carry.next-start)
            || counts.present().is_some_and(|n| n != physical as u64)
        {
            return Err("levels disagree with page header");
        }
        Ok(Piece { layers, values, data, carry })
    }
}

#[expect(deprecated, reason = "v1 permits legacy BIT_PACKED levels")]
fn stream<'a>(page: &Page, data: &mut &'a [u8], max: u16, rep: bool) -> Result<Runs<'a>> {
    let count = page.num_values() as usize;
    let (len, legacy) = match page {
        Page::DataPage { .. } if max == 0 => (0,false),
        Page::DataPage { rep_level_encoding, def_level_encoding, .. } => {
            match if rep { rep_level_encoding } else { def_level_encoding } {
                Encoding::RLE => {
                    let prefix = data.split_off(..4).ok_or("missing level length")?;
                    (u32::from_le_bytes(prefix.try_into().unwrap()) as usize,false)
                }
                Encoding::BIT_PACKED => ((count * (max.ilog2() as usize+1)).div_ceil(8),true),
                _ => return Err("invalid level encoding"),
            }
        }
        Page::DataPageV2 { rep_levels_byte_len, def_levels_byte_len, .. } => {
            let n = if rep { *rep_levels_byte_len } else { *def_levels_byte_len };
            (n as usize,false)
        }
        Page::DictionaryPage { .. } => return Err("expected data page"),
    };
    Ok(Runs::new(data.split_off(..len).ok_or("short level stream")?,max,count,legacy))
}
