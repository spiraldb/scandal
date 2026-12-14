//! Probe and merge cases: sorted key data, probe keys and merge runs.
#![allow(
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    reason = "validated cases hold at most 1024 rows and 16 keys"
)]

use std::ops::Range;

use super::super::oracle::key_cmp;
use super::super::{Case, KeyOrder, Node, Operator, Probe, Type, Value};
use super::Choices;
use super::table::{literal, value};

/// Stable-sort the rows of `range` by the key column, moving whole rows.
fn sort_rows(c: &mut Case, column: usize, order: KeyOrder, range: Range<usize>) {
    let mut perm: Vec<_> = range.clone().collect();
    let keys = &c.columns[column].values;
    perm.sort_by(|&a, &b| key_cmp(order, keys[a].as_ref(), keys[b].as_ref()));
    for col in &mut c.columns {
        let moved: Vec<_> = perm.iter().map(|&i| col.values[i].clone()).collect();
        col.values.splice(range.clone(), moved);
    }
}

/// Make `c` an operator case. `runs` builds a plan for each merge run.
pub(super) fn operator(
    c: &mut Case,
    k: &mut Choices,
    mut runs: impl FnMut(&mut Choices, usize) -> Node,
) {
    let n = c.rows();
    let column = k.pick(c.columns.len());
    let ty = c.columns[column].ty;
    let order = KeyOrder {
        descending: k.flip(),
        nulls_first: k.flip(),
        nan_eq: k.flip(),
    };
    c.operator = Some(if k.flip() {
        // Last-write-wins needs unique keys per run. Float and null key
        // equality there is unspecified, so float keys keep all rows.
        let newest = k.flip() && ty != Type::F64;
        let cuts = k.cuts(n, 4, true);
        let mut start = 0;
        let mut parts = vec![];
        for end in cuts.into_iter().chain([n]) {
            if newest {
                let mut domain: Vec<_> = (0..end - start + 3).collect();
                for _ in 0..3 {
                    domain.remove(k.pick(domain.len()));
                }
                let keys = domain.into_iter().map(|i| Some(value(ty, i)));
                c.columns[column].values.splice(start..end, keys);
            }
            sort_rows(c, column, order, start..end);
            parts.push(expanded(runs(k, end - start)));
            start = end;
        }
        c.plan = Node::Partitions(parts);
        Operator::Merge {
            column,
            order,
            newest,
            zones: k.pick(4),
        }
    } else {
        let (a, b) = (k.flip(), k.flip());
        let kind = [
            Probe::Sorted {
                exclude: a,
                ordered: b,
            },
            Probe::Keys { primary: a },
            Probe::Rows,
        ][k.pick(3)];
        sort_rows(c, column, order, 0..n);
        c.plan = expanded(std::mem::replace(&mut c.plan, Node::Empty));
        let present: Vec<_> = c.columns[column].values.iter().flatten().cloned().collect();
        let mut keys: Vec<_> = (0..k.pick(9))
            .map(|_| match k.pick(3) {
                _ if kind == Probe::Rows => Value::I32(k.pick(n + 2) as i32),
                0 if !present.is_empty() => present[k.pick(present.len())].clone(),
                1 => value(ty, k.pick(12)),
                _ => literal(k, &c.columns[column]),
            })
            .collect();
        if matches!(kind, Probe::Sorted { .. }) {
            keys.sort_by(|a, b| key_cmp(order, Some(a), Some(b)));
        }
        Operator::Probe {
            kind,
            column,
            order,
            keys,
            wave: 1 + k.pick(4),
        }
    });
    c.ordinal = true;
    c.address = false;
    c.split = None;
    c.aggregate = None;
    c.limit = None;
    c.schedule.handoff = false;
}

/// Operators get no lazy nodes: merge fails with "ordered windows require
/// resolved input", probes with "A lazy child must be expanded before
/// positional column decoding" (the probe docs do not state this).
fn expanded(node: Node) -> Node {
    let wrap = |child: Box<Node>| Box::new(expanded(*child));
    match node {
        Node::Lazy { child, .. } => expanded(*child),
        Node::Partitions(parts) => Node::Partitions(parts.into_iter().map(expanded).collect()),
        Node::Zoned { zones, child } => Node::Zoned {
            zones,
            child: wrap(child),
        },
        Node::Selected {
            include,
            rows,
            child,
        } => Node::Selected {
            include,
            rows,
            child: wrap(child),
        },
        Node::Deleted { rows, child } => Node::Deleted {
            rows,
            child: wrap(child),
        },
        other => other,
    }
}
