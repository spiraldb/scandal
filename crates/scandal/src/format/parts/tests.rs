use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_error::VortexResult;

use super::PlanPart;
use crate::compile::Blueprint;
use crate::format::ScanRequest;
use crate::io::{IoLimits, IoScheduler};
use crate::plan::{IoCx, LazyNode, Plan};

fn int() -> DType {
    DType::Primitive(PType::I64, Nullability::NonNullable)
}

/// A piece of `rows` rows, which expands to `planned` rows (`0`: pruned).
#[derive(Debug)]
struct Piece {
    rows: u64,
    planned: u64,
}

impl LazyNode for Piece {
    fn has_exact_row_count(&self) -> bool {
        self.rows != 0
    }

    fn row_count(&self) -> u64 {
        self.rows
    }

    fn dtype(&self) -> &DType {
        const { &DType::Primitive(PType::I64, Nullability::NonNullable) }
    }

    fn expand<'a>(
        &'a self,
        _request: &'a ScanRequest,
        _io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        let plan = Arc::new(match self.planned {
            0 => Plan::Empty { dtype: int() },
            rows => Plan::Leaf(Arc::new(crate::plan::ConstantLeaf::new(
                vortex_array::scalar::Scalar::from(0_i64),
                rows,
            ))),
        });
        async move { Ok(plan) }.boxed()
    }
}

/// A node of independently planned pieces, as an Iceberg table of data files is.
#[derive(Debug)]
struct Pieces(Arc<Plan>);

impl Pieces {
    async fn plan(&self, request: &ScanRequest, io: &mut IoCx<'_>) -> VortexResult<Arc<Plan>> {
        self.0.expand_files(request, io, 2).await
    }

    async fn parts(&self, request: &ScanRequest, io: &mut IoCx<'_>) -> VortexResult<Vec<PlanPart>> {
        self.0.expand_parts(request, io, 2).await
    }
}

impl LazyNode for Pieces {
    fn row_count(&self) -> u64 {
        self.0.row_count()
    }

    fn dtype(&self) -> &DType {
        self.0.dtype()
    }

    fn expand<'a>(
        &'a self,
        request: &'a ScanRequest,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        self.plan(request, io).boxed()
    }

    fn expand_parts<'a>(
        &'a self,
        request: &'a ScanRequest,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<PlanPart>>> {
        self.parts(request, io).boxed()
    }
}

fn lazy(node: impl LazyNode) -> Arc<Plan> {
    Arc::new(Plan::Lazy(Arc::new(node)))
}

fn concat(children: Vec<Arc<Plan>>) -> Arc<Plan> {
    Plan::concat(int(), children)
}

/// Parts keep each piece's place in the table's rows however much the request pruned: a
/// pruned piece is an empty part over its rows, and a node's own pieces nest at its offset.
#[test]
fn parts_place_pruned_and_nested_pieces_in_the_row_domain() -> VortexResult<()> {
    let table = concat(vec![
        lazy(Piece {
            rows: 3,
            planned: 2,
        }),
        lazy(Pieces(concat(vec![
            lazy(Piece {
                rows: 2,
                planned: 0,
            }),
            lazy(Piece {
                rows: 5,
                planned: 5,
            }),
        ]))),
        lazy(Piece {
            rows: 4,
            planned: 0,
        }),
    ]);
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let scope = scheduler.scope();
    let mut session = scheduler.session(&scope);
    let mut io = IoCx::new(&scheduler, &mut session, Some(&scope));
    let request = ScanRequest::new(Arc::new(Blueprint::project_all(&int(), None)));
    let parts = table
        .expand_parts(&request, &mut io, 2)
        .now_or_never()
        .unwrap_or_else(|| unreachable!("pieces expand without waiting"))?;
    let placed: Vec<_> = parts
        .iter()
        .map(|part| (part.rows.clone(), part.plan.row_count()))
        .collect();
    assert_eq!(placed, [(0..3, 2), (3..5, 0), (5..10, 5), (10..14, 0)]);
    assert_eq!(PlanPart::into_plan(parts, &int())?.row_count(), 7);
    Ok(())
}

#[test]
fn estimated_children_cannot_assign_addresses_even_when_the_estimate_is_zero() {
    let table = concat(vec![
        lazy(Piece {
            rows: 0,
            planned: 3,
        }),
        lazy(Piece {
            rows: 0,
            planned: 5,
        }),
    ]);
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let scope = scheduler.scope();
    let mut session = scheduler.session(&scope);
    let mut io = IoCx::new(&scheduler, &mut session, Some(&scope));
    let request = ScanRequest::new(Arc::new(Blueprint::project_all(&int(), None))).with_needs(
        crate::format::ScanNeeds {
            row_address: true,
            ..Default::default()
        },
    );
    assert!(!table.is_proven_empty());
    let result = table
        .expand_addressed_parts(&[1, 4], &request, &mut io, 2)
        .now_or_never();
    assert!(matches!(result, Some(Err(_))));
    for rows in [0, 5] {
        // A singleton cannot bypass the positional contract by using bulk expansion.
        let file = lazy(Piece { rows, planned: 3 });
        let expanded = file.expand_files(&request, &mut io, 1).now_or_never();
        assert!(matches!(expanded, Some(Err(_))));
    }
}

#[test]
fn sparse_addresses_match_flattened_rows_across_empty_boundaries() -> VortexResult<()> {
    let leaf = |n| {
        crate::plan::ConstantLeaf::new(vortex_array::scalar::Scalar::from(1_i64), n).into_plan()
    };
    let shape = [0, 4, 0, 0, 1, 2, 0, 5, 0];
    let root = Plan::try_concat(int(), shape.into_iter().map(leaf).collect())?;
    let Plan::Concat(children) = root.as_ref() else {
        unreachable!()
    };
    let oracle: Vec<_> = shape
        .into_iter()
        .enumerate()
        .flat_map(|(index, n)| std::iter::repeat_n(index, n as usize))
        .collect();
    for (row, &index) in oracle.iter().enumerate() {
        assert_eq!(children.locate(row as u64).map(|(i, _)| i), Some(index));
    }
    assert!(children.locate(oracle.len() as u64).is_none());
    let parts = children.locate_rows(&[11, 0, 7, 4, 4]).unwrap_or_default();
    assert_eq!(
        parts.into_iter().map(|p| p.rows).collect::<Vec<_>>(),
        [0..4, 4..5, 7..12]
    );
    assert!(Plan::try_concat(int(), vec![leaf(u64::MAX), leaf(1)]).is_err());
    assert!(Plan::try_concat(DType::Null, vec![leaf(1)]).is_err());
    Ok(())
}
