//! A physical leaf stores nulls as slots. Empty and absent lists have a
//! level but no slot. The highest repetition marks the start of a row.
use std::ops::Range;
use std::sync::Arc;

use lance_encoding::format::EncodingUtils;
use lance_encoding::repdef::DefinitionInterpretation as Meaning;
use scandal::plan::{Children, ColumnPlan as Plan};
use vortex_array::IntoArray;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::memory::MemorySessionExt;
use vortex_buffer::{BitBuffer, BitBufferMut, Buffer};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::page::Pages;

/// One independently readable block. Values stay compressed until selected.
pub(crate) struct Parts {
    rep: Vec<u16>,
    /// Level and value positions at each new row in a repeated stream.
    starts: Vec<(usize, usize)>,
    def: Vec<u16>,
    meanings: Vec<Meaning>,
    values: Arc<Plan>,
    dictionary: Option<Arc<Plan>>,
}

#[derive(PartialEq)]
pub(super) struct Layer {
    pub valid: BitBuffer,
    pub offsets: Buffer<u64>,
}

impl Layer {
    pub fn flags(&self) -> Arc<Plan> {
        Plan::resident(self.valid.clone().into_array())
    }
}

pub(super) struct Path {
    pub object: u32,
    pub layers: Vec<Layer>,
    pub values: Arc<Plan>,
}

impl Parts {
    fn meanings(layers: &[i32]) -> Vec<Meaning> {
        layers
            .iter()
            .copied()
            .map(EncodingUtils::repdef_layer_to_def_interp)
            .collect()
    }

    pub fn visible(layers: &[i32]) -> u16 {
        lance_encoding::repdef::max_visible_level(&Self::meanings(layers))
    }

    pub fn new(
        layers: &[i32],
        rep: Option<Vec<u16>>,
        def: Option<Vec<u16>>,
        values: Plan,
        dictionary: Option<Arc<Plan>>,
    ) -> VortexResult<Self> {
        let meanings = Self::meanings(layers);
        let rep = rep.unwrap_or_default();
        let def = def.unwrap_or_default();
        vortex_ensure!(
            rep.is_empty() || def.is_empty() || rep.len() == def.len(),
            "inconsistent Lance levels"
        );
        let mut starts = Vec::new();
        if !rep.is_empty() {
            let max_rep = u16::try_from(meanings.iter().filter(|m| m.is_list()).count())?;
            let visible = lance_encoding::repdef::max_visible_level(&meanings);
            let mut slot = 0;
            for (i, &level) in rep.iter().enumerate() {
                if level == max_rep {
                    starts.push((i, slot));
                }
                slot += usize::from(def.get(i).is_none_or(|&d| d <= visible));
            }
            vortex_ensure!(
                slot as u64 == values.rows(),
                "Lance repetition stream and value count disagree"
            );
        }
        Ok(Self {
            starts,
            rep,
            def,
            meanings,
            values: Arc::new(values),
            dictionary,
        })
    }

    fn position(&self, row: usize, items: usize) -> (usize, usize) {
        if self.rep.is_empty() {
            (row, row)
        } else {
            self.starts
                .get(row)
                .copied()
                .unwrap_or((self.rep.len(), items))
        }
    }

    /// Slice in physical value coordinates, before attaching validity and dictionary.
    fn slice(&self, range: Range<usize>) -> VortexResult<Arc<Plan>> {
        vortex_ensure!(
            range.end as u64 <= self.values.rows(),
            "Lance levels exceed values"
        );
        // A packed struct has one value decoder but the plan must expose
        // independent children. All requested children share that decode.
        if let Some(fields) = self.values.dtype().as_struct_fields_opt() {
            let values = self.values.array_value()?;
            let n = range.len() as u64;
            let columns = fields
                .names()
                .iter()
                .cloned()
                .zip(fields.fields())
                .map(|(name, ty)| {
                    let range = range.clone();
                    Arc::new(Plan::array(n, ty, values.clone(), move |a| {
                        a.get_item(name.clone())?.slice(range.clone())
                    }))
                })
                .collect();
            return Ok(Arc::new(Plan::structure(
                n,
                self.values.dtype().clone(),
                Children::resident(columns),
                None,
            )?));
        }
        if range.start == 0 && range.end as u64 == self.values.rows() {
            return Ok(Arc::clone(&self.values));
        }
        Ok(Arc::new(Plan::array(
            range.len() as u64,
            self.values.dtype().clone(),
            self.values.array_value()?,
            move |a| a.slice(range.clone()),
        )))
    }
}

impl Path {
    /// Rows may start in the middle of a block or cross several blocks.
    /// All blocks in this window belong to the same page and share its dictionary.
    pub fn decode(
        blocks: &[Arc<Parts>],
        rows: Range<usize>,
        sizes: &[(Option<usize>, bool)],
        pages: &Pages,
    ) -> VortexResult<Self> {
        let first = blocks
            .first()
            .ok_or_else(|| vortex_err!("no Lance block"))?;
        let meanings = &first.meanings;
        vortex_ensure!(
            sizes.len() == meanings.len(),
            "Lance path of {} fields has layers {meanings:?}",
            sizes.len()
        );
        let (mut levels, mut values) = (Vec::new(), Vec::new());
        let mut starts = 0;
        for block in blocks {
            let items = usize::try_from(block.values.rows())?;
            let count = if block.rep.is_empty() {
                items
            } else {
                block.starts.len()
            };
            // A continuation at the head of a block belongs to the last
            // row of its predecessor. Only the first block needs trimming.
            let (begin, from) = if starts > rows.start {
                (0, 0)
            } else {
                block.position(rows.start - starts, items)
            };
            let (end, to) = block.position((rows.end - starts).min(count), items);
            levels.extend((begin..end).map(|i| {
                (
                    block.rep.get(i).copied().unwrap_or(0),
                    block.def.get(i).copied().unwrap_or(0),
                )
            }));
            if to > from {
                values.push(block.slice(from..to)?);
            }
            starts += count;
            if starts > rows.end {
                break;
            }
        }
        let allocator = pages.session.allocator();
        let mut layers = Vec::with_capacity(meanings.len());
        let mut base = 0;
        // Collapse one repeated domain at a time. Retain outer null/empty
        // markers until their own layer consumes them. Fixed lists group
        // only visible slots, so an empty parent never shifts the next row.
        for (i, (&meaning, &(size, nullable))) in
            meanings.iter().zip(sizes.iter().rev()).enumerate()
        {
            // Only this layer's null marker is illegal. Null ancestors still mask it.
            if !nullable && !meaning.is_all_valid() {
                vortex_ensure!(
                    !levels.iter().any(|&(_, def)| def == base + 1),
                    "null in a required Lance field"
                );
            }
            let end = base + meaning.num_def_levels();
            let limit = end + lance_encoding::repdef::max_visible_level(&meanings[i + 1..]);
            let mut valid = BitBufferMut::empty_in(allocator.clone());
            let mut offsets = allocator.with_capacity(0);
            if meaning.is_list() {
                let mut child = 0;
                levels.retain_mut(|(rep, def)| {
                    let start = *rep != 0;
                    if start {
                        *rep -= 1;
                        if *def <= limit {
                            offsets.push(child);
                            valid.append(
                                *def <= base
                                    || (*def == end
                                        && matches!(
                                            meaning,
                                            Meaning::EmptyableList
                                                | Meaning::NullableAndEmptyableList
                                        )),
                            );
                        }
                    }
                    child += u64::from(*def <= base);
                    start
                });
                offsets.push(child);
            } else {
                if let Some(size) = size {
                    let mut items = 0;
                    vortex_ensure!(size > 0, "zero Lance dimension");
                    levels.retain(|&(_, def)| {
                        if def > limit {
                            return true;
                        }
                        items += 1;
                        (items - 1) % size == 0
                    });
                    vortex_ensure!(items % size == 0, "incomplete fixed-size list");
                }
                for &(_, def) in &levels {
                    if def <= limit {
                        valid.append(def <= base);
                    }
                }
            }
            layers.push(Layer {
                valid: valid.freeze(),
                offsets: offsets.freeze(),
            });
            base = end;
        }
        layers.reverse();
        let leaf = layers
            .last()
            .ok_or_else(|| vortex_err!("missing Lance leaf"))?;
        let values = if let Some(chunk) = values.first() {
            let ty = chunk.dtype().clone();
            let mut values = Arc::new(Plan::concat(ty, values)?);
            vortex_ensure!(
                values.rows() == leaf.valid.len() as u64,
                "Lance leaf length mismatch"
            );
            if pages.dtype.is_nullable() && pages.dtype != vortex_array::dtype::DType::Null {
                values = Arc::new(Plan::nullable(values, leaf.flags())?);
            }
            if let Some(table) = &first.dictionary {
                values = Arc::new(Plan::dict(values, Arc::clone(table))?);
            }
            values
        } else {
            Arc::new(Plan::concat(pages.dtype.clone(), vec![])?)
        };
        Ok(Self {
            object: pages.object,
            layers,
            values,
        })
    }
}
