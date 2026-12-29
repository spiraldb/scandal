//! Translate the v1 scalar predicate vocabulary to the expression binder.
use serde_json::{Value, json};
use vortex_array::ExecutionCtx;

use crate::{Table, predicate, source::Bound};

fn expression(v: &Value) -> Option<Value> {
    if let Some(name) = v.get("col") {
        return Some(json!({"Column":name}));
    }
    if let Some(l) = v.get("lit") {
        let x = l.get("value")?;
        let scalar = match l.get("dtype")?.as_str()? {
            "date" => json!({"Date":x}),
            "str" => json!({"String":x}),
            "bool" => json!({"Boolean":x}),
            "i64" => json!({"Int64":x.as_str()?.parse::<i64>().ok()?}),
            "i32" => json!({"Int32":x.as_str()?.parse::<i32>().ok()?}),
            "f64" => json!({"Float64":x.as_str()?.parse::<f64>().ok()?}),
            _ => return None,
        };
        return Some(json!({"Literal":{"Scalar":scalar}}));
    }
    let args = v
        .get("args")?
        .as_array()?
        .iter()
        .map(expression)
        .collect::<Option<Vec<_>>>()?;
    let op = match v.get("op")?.as_str()? {
        "and" => "And",
        "or" => "Or",
        "eq" => "Eq",
        "neq" => "NotEq",
        "lt" => "Lt",
        "gt" => "Gt",
        "lt_eq" => "LtEq",
        "gt_eq" => "GtEq",
        "is_between" => {
            let closed = match v.get("closed")?.as_str()? {
                "left" => "Left",
                "right" => "Right",
                "both" => "Both",
                "none" => "None",
                _ => return None,
            };
            return Some(
                json!({"Function":{"function":{"Boolean":{"IsBetween":{"closed":closed}}},"input":args}}),
            );
        }
        "contains_literal" => {
            return Some(
                json!({"Function":{"function":{"StringExpr":{"Contains":{"literal":true}}},"input":args}}),
            );
        }
        _ => return None,
    };
    let [a, b] = args.as_slice() else { return None };
    Some(json!({"BinaryExpr":{"op":op,"left":a,"right":b}}))
}

pub struct Resolution {
    pub terms: Vec<Option<String>>,
    pub applied: Vec<u64>,
    pub estimate: Option<u64>,
}

impl Table {
    pub fn resolve(&self, docs: &[String], limit: Option<u64>) -> Resolution {
        let terms: Vec<_> = docs
            .iter()
            .map(|doc| Some(expression(&serde_json::from_str(doc).ok()?)?.to_string()))
            .collect();
        let (_, residual) = predicate::bind(
            &terms,
            self.bound.dtype(),
            &self.host.session,
            self.host.decode_list,
        );
        let applied: Vec<_> = (0..terms.len())
            .filter(|i| !residual.contains(i))
            .map(|i| i as u64)
            .collect();
        let terms: Vec<_> = terms
            .into_iter()
            .enumerate()
            .filter_map(|(i, t)| (!residual.contains(&i)).then_some(t))
            .collect();
        let estimate = match &self.bound {
            Bound::Files(_, plan, _) => plan.cardinality(&self.host.session).map(|input| {
                let expressions: Vec<_> = terms
                    .iter()
                    .flatten()
                    .filter_map(|s| self.output(&serde_json::from_str(s).ok()?))
                    .collect();
                let mut ctx = ExecutionCtx::new(self.host.session.clone());
                input
                    .estimate(plan.dtype(), &expressions, |field| {
                        plan.column_facts(field, &mut ctx)
                    })
                    .cardinality()
                    .rows()
            }),
            Bound::Table(table, _) => table.count().map(|n| n.rows()),
        }
        .map(|n| limit.map_or(n, |m| m.min(n)));
        Resolution {
            terms,
            applied,
            estimate,
        }
    }
}
