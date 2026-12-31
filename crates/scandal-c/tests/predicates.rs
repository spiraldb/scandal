#![allow(clippy::tests_outside_test_module, reason = "Integration test")]
//! Replacement races and the lifetime of earlier predicate bodies.
#![allow(clippy::unwrap_used, reason = "Unexpected binding errors fail a test")]
use std::ptr::{null, null_mut};
use std::sync::{Arc, Barrier, Weak};
use std::thread;

use prost::Message;
use scandal::condition::{Predicate, snapshot_dynamic_expr};
use scandal::session::new_scan_session;
use scandal_c::*;
use vortex_array::proto::expr::Expr;
use vortex_expr::lit;
use vortex_expr::proto::ExprSerializeProtoExt;
use vortex_functions::expr::dynamic_expression;

fn reference() -> Vec<u8> {
    Expr {
        id: "vortex.dynamic_expression".to_owned(),
        metadata: Some(0_u32.to_le_bytes().to_vec()),
        children: vec![],
    }
    .encode_to_vec()
}

fn set(target: &scandal_dynamic, dependency: &scandal_dynamic) -> bool {
    let body = reference();
    // SAFETY: all source handles, the array and protobuf live through publication.
    unsafe {
        scandal_dynamic_set(
            target,
            body.as_slice().into(),
            [dependency as *const _].as_ptr(),
            1,
            null_mut(),
        )
    }
}

fn weak(source: &scandal_dynamic) -> Weak<Predicate> {
    match source {
        scandal_dynamic::Predicate { source, .. } => Arc::downgrade(source),
        scandal_dynamic::Join(_) => unreachable!(),
    }
}

#[test]
fn replacement_drops_cached_dependencies() {
    let session = new_scan_session();
    let pass = lit(true).serialize_proto().unwrap().encode_to_vec();
    // SAFETY: the sources have no inputs and each remains live until its release.
    unsafe {
        let [a, b, c] =
            std::array::from_fn(|_| scandal_dynamic_new(&session, null(), 0, null_mut()));
        let refs = [weak(get(a)), weak(get(b)), weak(get(c))];
        assert!(set(get(a), get(b)));
        assert!(set(get(b), get(c)));
        {
            let source = refs[0].upgrade().unwrap();
            let scope = source.scope().clone();
            let expr = dynamic_expression(source, vec![]).bind(&scope).unwrap();
            snapshot_dynamic_expr(&expr).unwrap();
        }
        // A's snapshot used B's previous body. This edge must disappear
        // before the new, acyclic dependency chain C -> A -> B can outlive it.
        assert!(scandal_dynamic_set(
            b,
            pass.as_slice().into(),
            null(),
            0,
            null_mut()
        ));
        assert!(set(get(c), get(a)));
        for p in [a, b, c] {
            scandal_dynamic_free(p)
        }
        assert!(refs.iter().all(|p| p.upgrade().is_none()));
    }
}

#[test]
fn simultaneous_replacements_cannot_publish_a_cycle() {
    let session = new_scan_session();
    let gate = Barrier::new(2);
    // SAFETY: the calls borrow both sources until the scoped threads finish.
    unsafe {
        let [a, b] = std::array::from_fn(|_| scandal_dynamic_new(&session, null(), 0, null_mut()));
        let (lhs, rhs) = (get(a), get(b));
        thread::scope(|scope| {
            let left = scope.spawn(|| {
                gate.wait();
                set(lhs, rhs)
            });
            gate.wait();
            assert_ne!(set(rhs, lhs), left.join().unwrap());
        });
        scandal_dynamic_free(a);
        scandal_dynamic_free(b);
    }
}
