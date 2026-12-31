//! A replaceable boolean expression shared by any number of scans.
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
#[cfg(not(all(scandal_loom, feature = "loom")))]
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

#[cfg(all(scandal_loom, feature = "loom"))]
use loom::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard, atomic::AtomicU64};
#[cfg(not(all(scandal_loom, feature = "loom")))]
use parking_lot::{RwLock, RwLockReadGuard, RwLockWriteGuard};
use vortex_array::dtype::{DType, Nullability, StructFields};
use vortex_array::expr::BoundExpression;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_expr::bound::lit;
use vortex_functions::dynamic_expression::{DynamicExpressionSource, input_field_name};

/// The same source may be used on different arguments of the same types.
/// Readers take the current body once per snapshot.
pub struct Predicate {
    scope: DType,
    generation: AtomicU64,
    body: RwLock<Body>,
}

struct Body {
    expr: BoundExpression,
    dependencies: Vec<Arc<Predicate>>,
}

impl Predicate {
    /// Start with a predicate that passes every row.
    pub fn new(inputs: &[DType]) -> Arc<Self> {
        let names = (0..inputs.len()).map(input_field_name).collect();
        let types = inputs.iter().map(DType::as_nullable).collect();
        Arc::new(Self {
            scope: DType::Struct(StructFields::new(names, types), Nullability::NonNullable),
            generation: AtomicU64::new(0),
            body: RwLock::new(Body {
                expr: lit(true),
                dependencies: vec![],
            }),
        })
    }

    /// The input row for the body, with nullable fields numbered from zero.
    pub fn scope(&self) -> &DType {
        &self.scope
    }

    fn read(&self) -> RwLockReadGuard<'_, Body> {
        #[cfg(all(scandal_loom, feature = "loom"))]
        return self.body.read().unwrap();
        #[cfg(not(all(scandal_loom, feature = "loom")))]
        self.body.read()
    }

    fn write(&self) -> RwLockWriteGuard<'_, Body> {
        #[cfg(all(scandal_loom, feature = "loom"))]
        return self.body.write().unwrap();
        #[cfg(not(all(scandal_loom, feature = "loom")))]
        self.body.write()
    }

    /// Publish a replacement bound to [Self::scope]. Include each directly
    /// referenced predicate in dependencies so concurrent setters can check
    /// the complete graph for cycles. Leaf sources with no predicate
    /// dependencies need no entry.
    pub fn set(
        self: &Arc<Self>,
        expr: BoundExpression,
        dependencies: Vec<Arc<Self>>,
    ) -> VortexResult<()> {
        vortex_ensure!(
            expr.is_root_bound_to(&self.scope) && expr.dtype().is_boolean(),
            "expected a boolean predicate bound to {}",
            self.scope
        );

        // Discover the affected graph one vertex at a time. Lock in address
        // order and retry if an edge changed during discovery. Concurrent
        // publications on disjoint graphs share no lock.
        let target = Arc::as_ptr(self);
        loop {
            let mut cycle = false;
            let mut graph = BTreeMap::new();
            let mut stack = dependencies.clone();
            while let Some(source) = stack.pop() {
                let id = Arc::as_ptr(&source);
                if id == target {
                    cycle = true;
                    break;
                }
                if graph.contains_key(&id) {
                    continue;
                }
                let body = source.read();
                let generation = source.generation();
                stack.extend(body.dependencies.iter().cloned());
                drop(body);
                graph.insert(id, (source, generation));
            }
            graph.insert(target, (self.clone(), self.generation()));
            let mut guards = graph.values().map(|(p, _)| p.write()).collect::<Vec<_>>();
            if graph
                .values()
                .any(|(p, generation)| p.generation() != *generation)
            {
                continue;
            }
            vortex_ensure!(!cycle, "recursive dynamic predicate");
            let next = self
                .generation()
                .checked_add(1)
                .ok_or_else(|| vortex_err!("dynamic predicate generation exhausted"))?;
            let slot = graph.range(..target).count();
            let old = std::mem::replace(&mut *guards[slot], Body { expr, dependencies });
            self.generation.store(next, Ordering::Release);
            drop(guards);
            drop(old);
            return Ok(());
        }
    }
}

impl fmt::Debug for Predicate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Predicate")
            .field("scope", &self.scope)
            .finish_non_exhaustive()
    }
}

impl fmt::Display for Predicate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("dynamic predicate")
    }
}

impl DynamicExpressionSource for Predicate {
    fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    fn current(&self, scope: &DType) -> VortexResult<BoundExpression> {
        vortex_ensure!(scope == &self.scope, "incompatible dynamic inputs");
        let expr = self.read().expr.clone();
        super::dynamic::for_reader(expr)
    }
}

#[cfg(all(test, scandal_loom, feature = "loom"))]
mod models {
    use super::*;
    use loom::thread;
    use vortex_functions::dynamic_expression::DynamicExpression;
    use vortex_functions::expr::dynamic_expression;

    fn link(from: &Arc<Predicate>, to: Arc<Predicate>) -> VortexResult<()> {
        let expr = dynamic_expression(to.clone(), vec![]).bind(from.scope())?;
        from.set(expr, vec![to])
    }

    #[test]
    fn loom_only_one_setter_can_complete_a_predicate_chain() {
        loom::model(|| {
            // Fix lock order across replays, independent of allocator addresses.
            let mut nodes = std::array::from_fn(|_| Predicate::new(&[]));
            nodes.sort_by_key(Arc::as_ptr);
            let [a, b, c] = nodes;
            link(&a, b.clone()).unwrap();

            // B -> C and C -> A together would close A -> B -> C -> A.
            let first = {
                let b = b.clone();
                let c = c.clone();
                thread::spawn(move || link(&b, c).is_ok())
            };
            let second = thread::spawn(move || link(&c, a).is_ok());
            let body = b.current(b.scope()).unwrap();
            let before = body == lit(true);
            let left = first.join().unwrap();
            let right = second.join().unwrap();
            assert_ne!(left, right);
            assert!(before || (left && body.is::<DynamicExpression>()));
            assert_eq!(b.generation(), u64::from(left));
        });
    }
}
