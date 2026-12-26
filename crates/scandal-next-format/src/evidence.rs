use std::fmt;
use std::sync::Arc;

use scandal::compile::MembershipClause;
use scandal_next::condition::Membership;
use scandal_next::plan::{Evidence as Fact, Step};
use vortex_array::{ExecutionCtx, scalar::Scalar};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use crate::node::Edge;
use crate::{Cell, Input, Node, Parse, ZoneColumns, ZoneTable};

/// True proves absence. Clause-aware tests can account for floating point equality.
#[derive(Clone)]
pub struct Bloom(Arc<dyn Fn(&MembershipClause) -> bool + Send + Sync>);

impl Bloom {
    pub fn new(absent: impl Fn(&Scalar) -> bool + Send + Sync + 'static) -> Self {
        Self::clause(move |c| c.literals.iter().all(&absent))
    }

    pub fn clause(absent: impl Fn(&MembershipClause) -> bool + Send + Sync + 'static) -> Self {
        Self(Arc::new(absent))
    }
}

impl fmt::Debug for Bloom {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str("Bloom") }
}

impl Membership for Bloom {
    fn excludes(&self, query: &MembershipClause) -> bool { (self.0)(query) }
}

pub enum Evidence {
    Zones(Cell<ZoneTable>),
    Bloom(Cell<Bloom>),
    Parsed(Zones),
}

pub struct Zones(Box<dyn FnOnce(Edge) -> Cell<ZoneTable> + Send + Sync>);

fn validate(e: &Edge, table: &ZoneTable) -> VortexResult<()> {
    vortex_ensure!(table.dtype() == &e.dtype, "{} evidence has {}, expected {}", e.path, table.dtype(), e.dtype);
    let ends = table.row_ends();
    vortex_ensure!(table.covers(e.rows()?) && ends.first() != Some(&0) && ends.windows(2).all(|p| p[0] < p[1]),
        "{} evidence does not partition {} rows", e.path, e.rows()?);
    Ok(())
}

impl Evidence {
    /// Keep both indexes directly visible in the zone recipe.
    pub fn zones<I: Input>(p: Parse<I, ZoneTable>) -> Self {
        Self::Parsed(Zones(Box::new(move |edge| Cell::read(p.input.lower(), move |raw| {
            let table = (p.read)(I::value(raw)).map_err(|err| err.with_context(edge.path.clone()))?;
            validate(&edge, &table)?;
            let weight = table.weight();
            Ok(Step::Ready(table, weight))
        }))))
    }
}

impl<const R: bool> Node<R> {
    pub fn evidence(self, path: impl Into<Vec<usize>>, fact: Evidence) -> Self {
        let path = path.into();
        Self::new(move |edge| {
            vortex_ensure!(edge.logical, "place evidence on the assembled logical field");
            let plan = self.bind(edge.clone())?;
            let mut e = Edge { count: crate::Exact(plan.rows()), ..edge };
            for &i in &path {
                let ty = e.dtype.as_struct_fields_opt().and_then(|s| s.field_by_index(i))
                    .ok_or_else(|| vortex_err!("{} has no field {i}", e.path))?;
                e = e.child(&format!("[{i}]"), ty);
            }
            vortex_ensure!(!e.dtype.is_struct(), "{} needs a scalar evidence target", e.path);
            let cell = match fact {
                Evidence::Zones(cell) => {
                    if let Some(table) = cell.resident() {
                        validate(&e, table)?;
                        cell
                    } else {
                        Cell::read(cell, move |table| {
                            validate(&e, &table)?;
                            Ok(Step::Ready(table.as_ref().clone(), 0))
                        })
                    }
                }
                Evidence::Parsed(make) => make.0(e),
                Evidence::Bloom(cell) => {
                    vortex_ensure!(path.is_empty(), "engine needs Bloom on its own column");
                    let n = e.rows()?;
                    let filter = Cell::read(cell, move |test| {
                        let mut ctx = ExecutionCtx::new(VortexSession::empty());
                        let table = ZoneTable::try_new(e.dtype.clone(), [n].into(), ZoneColumns::default(), &mut ctx)?;
                        Ok(Step::Ready(table.with_membership(test.as_ref().clone()), 0))
                    });
                    return Ok(plan.with_evidence(Fact::Membership(filter)))
                }
            };
            Ok(plan.with_evidence(Fact::Zones(Arc::new(move |p| {
                p.iter().map(|f| f.0).eq(path.iter().copied()).then(|| cell.clone())
            }))))
        })
    }
}
