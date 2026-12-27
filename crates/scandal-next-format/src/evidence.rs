use std::fmt;
use std::sync::Arc;

use scandal::compile::MembershipClause;
use scandal_next::condition::Membership;
use scandal_next::plan::{Evidence as Fact, FieldPath, Step};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::node::Edge;
use crate::{Cell, Ends, Input, Literal, Node, Parse, ZoneColumns, ZoneTable};

/// True proves absence. Clause-aware tests can account for floating point equality.
#[derive(Clone)]
pub struct Bloom(Arc<dyn Fn(&MembershipClause) -> bool + Send + Sync>);

impl Literal for Bloom {}

impl Bloom {
    pub fn new(absent: impl Fn(&Scalar) -> bool + Send + Sync + 'static) -> Self {
        Self::clause(move |c| c.literals.iter().all(&absent))
    }

    pub fn clause(absent: impl Fn(&MembershipClause) -> bool + Send + Sync + 'static) -> Self {
        Self(Arc::new(absent))
    }
}

impl fmt::Debug for Bloom {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Bloom")
    }
}

impl Membership for Bloom {
    fn excludes(&self, query: &MembershipClause) -> bool {
        (self.0)(query)
    }
}

pub enum Evidence {
    Zones(Zones),
    Bloom(Cell<Bloom>),
}

pub struct Zones(Box<dyn FnOnce(Edge) -> VortexResult<Cell<ZoneTable>> + Send + Sync>);

fn validate(e: &Edge, table: &ZoneTable) -> VortexResult<()> {
    vortex_ensure!(
        table.dtype() == &e.dtype,
        "{} evidence has {}, use {} including its nullability",
        e.path,
        table.dtype(),
        e.dtype
    );
    let ends = table.row_ends();
    vortex_ensure!(
        table.covers(e.rows()?) && ends.first() != Some(&0) && ends.windows(2).all(|p| p[0] < p[1]),
        "{} evidence does not partition {} rows. Use the same Ends as the column",
        e.path,
        e.rows()?
    );
    Ok(())
}

impl From<Cell<ZoneTable>> for Zones {
    fn from(cell: Cell<ZoneTable>) -> Self {
        Self(Box::new(move |e| {
            if let Some(table) = cell.resident() {
                validate(&e, table)?;
                return Ok(cell);
            }
            Ok(Cell::read(cell, move |table| {
                validate(&e, &table)?;
                Ok(Step::Ready(table.as_ref().clone(), 0))
            }))
        }))
    }
}

impl<I: Input> From<Parse<I, ZoneTable>> for Zones {
    /// Keep both indexes directly visible in the zone recipe.
    fn from(p: Parse<I, ZoneTable>) -> Self {
        Self(Box::new(move |edge| {
            Ok(Cell::read(p.input.lower(), move |raw| {
                let table =
                    (p.read)(I::value(raw)).map_err(|err| err.with_context(edge.path.clone()))?;
                validate(&edge, &table)?;
                let weight = table.weight();
                Ok(Step::Ready(table, weight))
            }))
        }))
    }
}

impl<const R: bool> Node<R> {
    pub fn evidence(self, path: impl Into<Vec<usize>>, fact: Evidence) -> Self {
        let path = path.into();
        Self::new(move |edge| {
            vortex_ensure!(
                edge.logical,
                "attach evidence after dict or nullable, on the assembled field"
            );
            let plan = self.bind(edge.clone())?;
            let mut e = Edge {
                count: crate::Exact(plan.rows()),
                ..edge
            };
            for &i in &path {
                let Some(fields) = e.dtype.as_struct_fields_opt() else {
                    return Err(vortex_err!(
                        "{} has no field {i}. Use [] for the column itself",
                        e.path
                    ));
                };
                let ty = fields.field_by_index(i).ok_or_else(|| {
                    vortex_err!(
                        "{} has no field {i}. Use zero-based ordinals from this node",
                        e.path
                    )
                })?;
                e = e.child(fields.names()[i].as_ref(), ty);
            }
            vortex_ensure!(
                !e.dtype.is_struct(),
                "{} is a struct. Give the ordinal path to a scalar field",
                e.path
            );
            let bloom = matches!(fact, Evidence::Bloom(_));
            let cell = match fact {
                Evidence::Zones(make) => make.0(e)?,
                Evidence::Bloom(cell) => {
                    let n = e.rows()?;
                    let ends = Ends::lengths((n != 0).then_some(n))?;
                    Cell::read(cell, move |test| {
                        let table = ends.zones(e.dtype.clone(), ZoneColumns::default())?;
                        Ok(Step::Ready(table.with_membership(test.as_ref().clone()), 0))
                    })
                }
            };
            let get = Arc::new(move |p: &FieldPath| {
                p.iter()
                    .map(|f| f.0)
                    .eq(path.iter().copied())
                    .then(|| cell.clone())
            });
            Ok(plan.with_evidence(if bloom {
                Fact::Membership(get)
            } else {
                Fact::Zones(get)
            }))
        })
    }
}
