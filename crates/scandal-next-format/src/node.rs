use std::sync::Arc;

use scandal_next::fields::all_valid;
use scandal_next::plan::{Bound, Children, ColumnPlan, Plan, Shape, Step};
use vortex_array::ArrayRef;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, Nullability::NonNullable};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::{Cell, Ends, Input, Parse, Part};

#[derive(Clone, Copy)]
pub enum Count {
    Exact(u64),
    Unknown,
}

#[derive(Clone)]
pub(crate) struct Edge {
    pub dtype: DType,
    pub count: Count,
    pub path: String,
    pub logical: bool,
}

impl Edge {
    pub fn rows(&self) -> VortexResult<u64> {
        match self.count {
            Count::Exact(n) => Ok(n),
            Count::Unknown => Err(vortex_err!(
                "{} needs a row count. Use Exact(n) at the root or supply concat ends",
                self.path
            )),
        }
    }

    pub fn child(&self, name: &str, dtype: DType) -> Self {
        Self {
            path: format!("{}.{name}", self.path),
            dtype,
            ..self.clone()
        }
    }

    pub fn fit(&self, plan: ColumnPlan) -> VortexResult<ColumnPlan> {
        if self.dtype.is_nullable() && plan.dtype() == &self.dtype.as_nonnullable() {
            let valid = all_valid(plan.rows());
            return ColumnPlan::nullable(Arc::new(plan), valid);
        }
        Ok(plan)
    }

    fn bits(&self, name: &str) -> Self {
        Self {
            logical: false,
            ..self.child(name, DType::Bool(NonNullable))
        }
    }
}

/// A description awaiting its parent edge. Only independent roots accept a count.
pub struct Node<const R: bool = false>(
    pub(crate) Box<dyn FnOnce(Edge) -> VortexResult<Plan<R>> + Send + Sync>,
);

impl<const R: bool> Node<R> {
    pub(crate) fn new(
        f: impl FnOnce(Edge) -> VortexResult<Plan<R>> + Send + Sync + 'static,
    ) -> Self {
        Self(Box::new(f))
    }

    pub(crate) fn bind(self, edge: Edge) -> VortexResult<Plan<R>> {
        let plan = (self.0)(edge.clone()).map_err(|e| e.with_context(edge.path.clone()))?;
        if let Count::Exact(n) = edge.count {
            vortex_ensure!(
                n == plan.rows(),
                "{} expected {n} rows, got {}. Match the parent count or part length",
                edge.path,
                plan.rows()
            );
        }
        vortex_ensure!(
            plan.dtype() == &edge.dtype,
            "{} expected {}, got {}. Match the field type and nullability",
            edge.path,
            edge.dtype,
            plan.dtype()
        );
        Ok(plan)
    }

    /// Temporary until declaration scope comes from the creating callback.
    pub fn holding<T: Send + Sync + 'static>(self, cell: &Cell<T>) -> Self {
        let cell = cell.clone();
        Self::new(move |e| Ok(self.bind(e)?.holding(&cell)))
    }

    pub fn holding_column(self, entries: &Col) -> Self {
        let entries = entries.clone();
        Self::new(move |e| self.bind(e)?.holding_column(&entries.0))
    }
}

pub struct Rows;

impl Rows {
    #[expect(
        clippy::new_ret_no_self,
        reason = "This constructor assembles a Plan from the format declaration."
    )]
    pub fn new(schema: DType, count: Count, root: Node<true>) -> VortexResult<Plan> {
        vortex_ensure!(
            schema.is_struct() && !schema.is_nullable(),
            "rows need a non-null struct. Use Col::new for a column"
        );
        root.bind(Edge {
            dtype: schema,
            count,
            path: "rows".into(),
            logical: true,
        })
    }

    pub fn deletes(rows: Node<true>, Deleted(flags): Deleted) -> Node<true> {
        Node::new(move |e| {
            let rows = rows.bind(e.clone())?;
            vortex_ensure!(
                !matches!(rows.shape(), Shape::Unopened(_)),
                "attach Rows::deletes inside the table parse after its row count is known"
            );
            let flags = flags.bind(Edge {
                count: Count::Exact(rows.rows()),
                ..e.bits("deleted")
            })?;
            Plan::deletes(Arc::new(rows), Arc::new(flags))
        })
    }
}

#[derive(Clone)]
pub struct Col(pub(crate) Arc<ColumnPlan>);

impl Col {
    pub fn new(dtype: DType, count: Count, root: Node) -> VortexResult<Self> {
        Self::at("column", dtype, count, root).map(|p| Self(Arc::new(p)))
    }

    pub fn at(
        path: impl Into<String>,
        dtype: DType,
        count: Count,
        root: Node,
    ) -> VortexResult<ColumnPlan> {
        root.bind(Edge {
            path: path.into(),
            dtype,
            count,
            logical: true,
        })
    }

    pub fn array(input: impl Into<Array>) -> Node {
        input.into().0
    }
}

pub struct Array(Node);

impl From<Cell<ArrayRef>> for Array {
    fn from(input: Cell<ArrayRef>) -> Self {
        Self::from(crate::parse(input, |a| Ok(a.as_ref().clone())).weighing(|_| 0))
    }
}

impl<I: Input> From<Parse<I, ArrayRef>> for Array {
    fn from(p: Parse<I, ArrayRef>) -> Self {
        Self(Node::new(move |e| {
            let dtype = e.dtype.clone();
            let check = move |raw: Bound<'_, I::Raw>| {
                let a = (p.read)(I::value(raw))?;
                if let Count::Exact(n) = e.count {
                    vortex_ensure!(
                        a.len() as u64 == n,
                        "expected {n} rows, array has {}. Return the full array before selection",
                        a.len()
                    );
                }
                if a.dtype() == &dtype {
                    return Ok(a);
                }
                vortex_ensure!(
                    dtype.is_nullable() && a.dtype() == &dtype.as_nonnullable(),
                    "expected {dtype}, array has {}. Match the logical type and nullability",
                    a.dtype()
                );
                a.cast(dtype.clone())
            };
            let read = move |raw: Bound<'_, I::Raw>| {
                check(raw).map_err(|err| err.with_context(e.path.clone()))
            };
            match e.count {
                Count::Exact(n) => Ok(Plan::array(n, e.dtype, p.input.lower(), read)),
                Count::Unknown => {
                    let plan = ColumnPlan::read_entries(e.dtype, p.input.lower(), move |raw| {
                        let a = read(raw)?;
                        let weight = (p.weight)(&a);
                        Ok(Step::Ready(a, weight))
                    });
                    Arc::try_unwrap(plan).map_err(|_| {
                        vortex_err!(
                            "unexpected shared array. Share the input cell before Col::array"
                        )
                    })
                }
            }
        }))
    }
}

pub struct Present(pub Node);
pub struct Deleted(pub Node);

pub fn nullable(values: Node, Present(flags): Present) -> Node {
    Node::new(move |e| {
        let child = Edge {
            logical: false,
            ..e.child("values", e.dtype.as_nonnullable())
        };
        ColumnPlan::nullable(
            Arc::new(values.bind(child)?),
            Arc::new(flags.bind(e.bits("present"))?),
        )
    })
}

/// Physical integer type for an edge whose type differs from its parent's.
pub struct Integer(pub DType, pub Node);

impl Integer {
    fn bind(self, parent: &Edge, name: &str, n: u64) -> VortexResult<Arc<ColumnPlan>> {
        vortex_ensure!(
            self.0.is_int(),
            "{}.{name} needs Integer with the stored integer type",
            parent.path
        );
        self.1
            .bind(Edge {
                logical: false,
                count: Count::Exact(n),
                ..parent.child(name, self.0)
            })
            .map(Arc::new)
    }
}

pub fn dict(codes: Integer, entries: Col) -> Node {
    Node::new(move |e| {
        vortex_ensure!(
            !entries.0.dtype().is_struct(),
            "dict needs scalar entries. Describe struct fields separately"
        );
        e.fit(ColumnPlan::dict(
            codes.bind(&e, "codes", e.rows()?)?,
            entries.0,
        )?)
    })
}

pub fn list(offsets: Integer, sizes: Option<Integer>, elements: Col) -> Node {
    Node::new(move |e| {
        let n = e.rows()?;
        let DType::List(element, _) = &e.dtype else {
            return Err(vortex_err!(
                "list requires a list field. Check the order in structure"
            ));
        };
        vortex_ensure!(
            element.as_ref() == elements.0.dtype(),
            "{}.elements expected {element}, got {}. Use the element type in Col::new",
            e.path,
            elements.0.dtype()
        );
        let index = |values: Integer, name, count| {
            vortex_ensure!(
                !values.0.is_nullable(),
                "{}.{name} needs non-null integers. Put list validity on nullable(list(...), Present(bits))",
                e.path
            );
            values.bind(&e, name, count)
        };
        let count = n.checked_add(u64::from(sizes.is_none())).ok_or_else(|| {
            vortex_err!(
                "offset count overflow. Check the parent count before adding the final offset"
            )
        })?;
        let offsets = index(offsets, "offsets", count)?;
        let sizes = sizes.map(|s| index(s, "sizes", n)).transpose()?;
        e.fit(ColumnPlan::list(
            e.dtype.as_nonnullable(),
            offsets,
            elements.0,
            sizes,
        )?)
    })
}

pub enum Each<A, const R: bool> {
    All(Vec<Node<R>>),
    Lazy(Box<dyn Fn(A) -> VortexResult<Node<R>> + Send + Sync>),
}

impl<A, const R: bool> From<Vec<Node<R>>> for Each<A, R> {
    fn from(nodes: Vec<Node<R>>) -> Self {
        Self::All(nodes)
    }
}

pub fn each<A, const R: bool>(
    f: impl Fn(A) -> VortexResult<Node<R>> + Send + Sync + 'static,
) -> Each<A, R> {
    Each::Lazy(Box::new(f))
}

pub fn structure<const R: bool>(fields: impl Into<Each<usize, false>>) -> Node<R> {
    let fields = fields.into();
    Node::new(move |e| {
        let schema = e.dtype.as_struct_fields_opt().ok_or_else(|| {
            vortex_err!("structure needs a struct type. Use a leaf or array for a scalar field")
        })?;
        let count = schema.names().len();
        let edge = e.clone();
        let place = move |i, node: VortexResult<Node>| {
            let fields = edge.dtype.as_struct_fields();
            let dtype = fields.field_by_index(i).ok_or_else(|| {
                vortex_err!("{} has no field {i}. Check the schema order", edge.path)
            })?;
            let field = edge.child(fields.names()[i].as_ref(), dtype);
            let node = node.map_err(|err| err.with_context(field.path.clone()))?;
            node.bind(field).map(Arc::new)
        };
        let fields = match fields {
            Each::All(nodes) => {
                vortex_ensure!(
                    nodes.len() == count,
                    "expected {count} fields, got {}. Supply one node per field in schema order",
                    nodes.len()
                );
                Children::resident(
                    nodes
                        .into_iter()
                        .enumerate()
                        .map(|(i, n)| place(i, Ok(n)))
                        .collect::<VortexResult<_>>()?,
                )
            }
            Each::Lazy(get) => Children::new(move |i| place(i, get(i))),
        };
        let n = e.rows()?;
        let validity = e.dtype.is_nullable().then(|| all_valid(n));
        Plan::structure(n, e.dtype, fields, validity)
    })
}

pub fn concat<const R: bool>(ends: Ends, parts: impl Into<Each<Part, R>>) -> Node<R> {
    let parts = parts.into();
    Node::new(move |e| {
        let dtype = e.dtype.clone();
        let row_ends = Arc::clone(&ends.rows);
        let edge = move |p: &Part| {
            let child = e.child(&format!("part[{}]", p.index), e.dtype.clone());
            Edge {
                count: Count::Exact(p.rows),
                ..child
            }
        };
        match parts {
            Each::All(nodes) => {
                vortex_ensure!(
                    nodes.len() == row_ends.len(),
                    "expected {} parts, got {}. Supply one node per end",
                    row_ends.len(),
                    nodes.len()
                );
                let nodes = nodes
                    .into_iter()
                    .enumerate()
                    .map(|(i, node)| node.bind(edge(&ends.part(i)?)).map(Arc::new));
                Plan::concat(dtype, nodes.collect::<VortexResult<_>>()?)
            }
            Each::Lazy(get) => Plan::lazy(dtype, row_ends, move |i| {
                let part = ends.part(i)?;
                let child = edge(&part);
                let node = get(part).map_err(|err| err.with_context(child.path.clone()))?;
                node.bind(child).map(Arc::new)
            }),
        }
    })
}
