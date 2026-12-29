//! Descriptors identify a single bitmap, even in a file containing several.
#[path = "../../delete_flags.rs"]
mod delete_flags;

use std::collections::BTreeMap;
use std::sync::Arc;

use scandal::kernel::RowSet;
use scandal_next::plan::{Cell, Plan, Span, Step};
use serde_json::Value;
use uuid::Uuid;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use crate::log::{number, string};

pub(crate) struct Vector {
    pub count: u64,
    positions: Cell<RowSet>,
}

fn decode(text: &str) -> VortexResult<Vec<u8>> {
    z85::decode(text).map_err(|e| vortex_err!("invalid Delta Z85: {e}"))
}

impl Vector {
    pub(crate) fn new(
        dv: &Value,
        headers: &mut BTreeMap<u32, Cell<()>>,
        object: impl FnOnce(&str) -> VortexResult<u32>,
    ) -> VortexResult<Option<Self>> {
        if dv.is_null() {
            return Ok(None);
        }
        let count = number(dv, "cardinality")?;
        if count == 0 {
            return Ok(None);
        }
        let size = u32::try_from(number(dv, "sizeInBytes")?)?;
        let path = string(dv, "pathOrInlineDv")?;
        let kind = string(dv, "storageType")?;
        let positions = match kind {
            "i" => {
                vortex_ensure!(dv["offset"].is_null(), "inline Delta vector with offset");
                Cell::read(Cell::ready(path.to_owned()), move |encoded| {
                    let body = decode(&encoded)?;
                    let size = size as usize;
                    vortex_ensure!(
                        body.len() >= size && body.len() - size < 4,
                        "invalid Delta vector size"
                    );
                    let set = RowSet::deletion_vector(&body[..size])?;
                    let weight = set.memory_bytes();
                    Ok(Step::Ready(set, weight))
                })
            }
            "p" | "u" => {
                let id = if kind == "u" {
                    let (prefix, encoded) = path
                        .split_at_checked(
                            path.len()
                                .checked_sub(20)
                                .ok_or_else(|| vortex_err!("short Delta vector UUID"))?,
                        )
                        .ok_or_else(|| vortex_err!("invalid Delta vector UUID"))?;
                    let uuid = Uuid::from_slice(&decode(encoded)?)
                        .map_err(|e| vortex_err!("invalid Delta vector UUID: {e}"))?;
                    let sep = if prefix.is_empty() { "" } else { "/" };
                    object(&format!("{prefix}{sep}deletion_vector_{uuid}.bin"))?
                } else {
                    object(path)?
                };
                let offset = if dv["offset"].is_null() {
                    1
                } else {
                    number(dv, "offset")?
                };
                vortex_ensure!(offset > 0, "invalid Delta vector offset");
                let len = size
                    .checked_add(8)
                    .ok_or_else(|| vortex_err!("oversized Delta vector"))?;
                offset
                    .checked_add(u64::from(len))
                    .ok_or_else(|| vortex_err!("invalid Delta vector offset"))?;
                let span = Span {
                    object: id,
                    offset,
                    len,
                };
                let header = Span {
                    object: id,
                    offset: 0,
                    len: 1,
                };
                let version = headers.entry(id).or_insert_with(|| {
                    Cell::read(header, |version| {
                        vortex_ensure!(
                            version.as_slice() == [1],
                            "unsupported Delta deletion vector file version"
                        );
                        Ok(Step::Ready((), 0))
                    })
                    .keyed_range::<Self>(header, 0)
                });
                Cell::read((version.clone(), span), |(_, bytes)| {
                    let set = RowSet::framed_deletion_vector(bytes)?;
                    let weight = set.memory_bytes();
                    Ok(Step::Ready(set, weight))
                })
                .keyed_range::<Self>(span, 0)
            }
            _ => vortex_bail!("unsupported Delta deletion vector storageType {kind}"),
        };
        Ok(Some(Self { count, positions }))
    }

    pub fn apply(&self, file: Arc<Plan>, session: &VortexSession) -> VortexResult<Arc<Plan>> {
        let rows = file.rows();
        let count = self.count;
        let checked = Cell::read(self.positions.clone(), move |set| {
            vortex_ensure!(
                set.len() == count && set.bounds().is_none_or(|r| r.end <= rows),
                "invalid Delta vector positions or cardinality"
            );
            Ok(Step::Ready(set.as_ref().clone(), 0))
        });
        let flags = delete_flags::flags(rows, checked, Some(count), session)?;
        Plan::deletes_over_exact(file, Arc::new(flags)).map(Arc::new)
    }
}
