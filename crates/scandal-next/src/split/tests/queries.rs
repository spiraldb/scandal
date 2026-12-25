use std::ops::ControlFlow;
use std::collections::{BTreeMap, HashSet};

use scandal_next::split::Expressions;

use sqlparser::ast::{BinaryOperator as Op, Expr as Sql, FunctionArg, FunctionArgExpr,
    FunctionArguments, GroupByExpr, JoinConstraint, JoinOperator, OrderByExpr, Select, SelectItem,
    Value, Visit, Visitor, visit_expressions};
use sqlparser::{dialect::GenericDialect, parser::Parser};
use vortex_array::dtype::{DType, Nullability::NonNullable, PType, StructFields};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::{NumericOperator, Scalar};
use vortex_expr::{Expression, and, and_collect, binary, col, eq, gt, gt_eq, lit, lt, lt_eq, not_eq, or};
use vortex_functions::expr::{byte_length, case_when, in_list_of, like, not_like};

pub(super) struct Query {
    pub schema: DType,
    pub filters: Vec<BoundExpression>,
    pub outputs: Vec<BoundExpression>,
}

// Fixture binding only. Use one field per base column (qualified for self joins),
// homogeneous numbers, dates as strings and a 105-column hits schema.
fn column(e: &Sql, hits: bool) -> Option<String> {
    match e {
        Sql::Identifier(i) if hits && i.quote_style.is_some() => Some(i.value.clone()),
        Sql::Identifier(i) if !hits && matches!(i.value.split_once('_'),
            Some(("p" | "l" | "ps" | "c" | "n" | "s" | "o" | "r", _))) => Some(i.value.clone()),
        Sql::CompoundIdentifier(_) => Some(e.to_string()),
        _ => None,
    }
}

fn dtype(name: &str, hits: bool) -> DType {
    let base = name.rsplit('.').next().unwrap();
    match base.split_once('_').map_or(base, |(_, suffix)| suffix) {
        "URL" | "Title" | "SearchPhrase" | "MobilePhoneModel" | "Referer" | "EventDate"
        | "name" | "comment" | "phone" | "brand" | "mfgr" | "container" | "address" | "type"
        | "shipinstruct" | "shipmode" | "mktsegment" | "orderstatus" | "orderpriority"
        | "linestatus" | "returnflag" => DType::Utf8(NonNullable),
        s if s.ends_with("date") => DType::Utf8(NonNullable),
        _ => DType::Primitive(if hits { PType::I64 } else { PType::F64 }, NonNullable),
    }
}

pub(super) fn queries(sql: &str, hits: bool) -> Vec<Query> {
    let statements = Parser::parse_sql(&GenericDialect, sql).unwrap();
    let mut names = BTreeMap::new();
    let _ = visit_expressions(&statements, |e| {
        if let Some(name) = column(e, hits) { names.insert(name.clone(), dtype(&name, hits)); }
        ControlFlow::<()>::Continue(())
    });
    if hits {
        for i in names.len()..105 { names.insert(format!("unused{i}"), dtype("number", hits)); }
    }
    let schema = DType::Struct(StructFields::new(names.keys().cloned().collect(), names.values().cloned().collect()), NonNullable);
    statements.into_iter().map(|stmt| {
        let mut fixture = Fixture { hits, filters: vec![], outputs: vec![], aliases: HashSet::new() };
        let _ = stmt.visit(&mut Aliases(&mut fixture.aliases));
        let _ = stmt.visit(&mut fixture);
        let filter = and_collect(fixture.filters).map(|e| e.bind(&schema).unwrap());
        let filters = Expressions::conjuncts(filter.as_ref(), None, &|_| true).unwrap().0;
        let outputs = fixture.outputs.into_iter().map(|e| e.bind(&schema).unwrap()).collect();
        Query { schema: schema.clone(), filters, outputs }
    }).collect()
}

struct Fixture {
    hits: bool,
    filters: Vec<Expression>,
    outputs: Vec<Expression>,
    aliases: HashSet<String>,
}

fn scalar(e: &Sql, hits: bool) -> Option<Scalar> {
    let number = |s: &str| if hits {
        s.parse::<i64>().ok().map(Scalar::from)
    } else {
        s.parse::<f64>().ok().map(Scalar::from)
    };
    match e {
        Sql::Value(v) => match &v.value {
            Value::Number(n, _) => number(n),
            Value::SingleQuotedString(s) => Some(Scalar::from(s.clone())),
            _ => None,
        },
        Sql::TypedString(_) => Some(Scalar::from(e.to_string())),
        Sql::UnaryOp { .. } => number(&e.to_string()),
        _ => None,
    }
}

impl Fixture {
    fn lower(&self, e: &Sql) -> Option<Expression> {
        if let Some(c) = column(e, self.hits) { return (!self.aliases.contains(&c)).then(|| col(c)) }
        if let Some(s) = scalar(e, self.hits) { return Some(lit(s)) }
        let lower = |x| self.lower(x);
        Some(match e {
            Sql::Nested(x) => lower(x)?,
            Sql::BinaryOp { left, op, right } => {
                let (l,r) = (lower(left)?, lower(right)?);
                match op {
                    Op::And => and(l,r), Op::Or => or(l,r), Op::Eq => eq(l,r), Op::NotEq => not_eq(l,r),
                    Op::Lt => lt(l,r), Op::LtEq => lt_eq(l,r), Op::Gt => gt(l,r), Op::GtEq => gt_eq(l,r),
                    Op::Plus => binary(NumericOperator::Add,l,r), Op::Minus => binary(NumericOperator::Sub,l,r),
                    Op::Multiply => binary(NumericOperator::Mul,l,r), Op::Divide => binary(NumericOperator::Div,l,r),
                    _ => return None,
                }
            }
            Sql::Between { expr, low, high, .. } => and(gt_eq(lower(expr)?, lower(low)?), lt_eq(lower(expr)?, lower(high)?)),
            Sql::Like { expr, pattern, negated, .. } => {
                let f = if *negated { not_like } else { like };
                f(lower(expr)?, lower(pattern)?)
            }
            Sql::InList { expr, list, negated: false } => {
                let items = list.iter().map(|x| scalar(x, self.hits)).collect::<Option<Vec<_>>>()?;
                in_list_of(lower(expr)?, items[0].dtype().clone(), items).unwrap()
            }
            Sql::Case { conditions, else_result: Some(other), .. } => {
                case_when(lower(&conditions[0].condition)?, lower(&conditions[0].result)?, lower(other)?)
            }
            Sql::Function(f) if f.name.to_string().eq_ignore_ascii_case("octet_length") => {
                let FunctionArguments::List(args) = &f.args else { return None };
                let FunctionArg::Unnamed(FunctionArgExpr::Expr(x)) = &args.args[0] else { return None };
                byte_length(lower(x)?)
            }
            _ => return None,
        })
    }

    // Keep maximal expressions from one scan. Joins and unsupported host
    // functions request their arguments as outputs.
    fn add(&mut self, e: &Sql, filter: bool) {
        if let Sql::Nested(x) = e { return self.add(x, filter) }
        if let Sql::BinaryOp { left, op: Op::And, right } = e && filter {
            self.add(left, true);
            self.add(right, true);
            return
        }
        let mut sources = HashSet::new();
        let _ = visit_expressions(e, |x| {
            if let Some(c) = column(x, self.hits) {
                sources.insert(if self.hits { "hits".to_owned() } else { c.split('_').next().unwrap().to_owned() });
            }
            ControlFlow::<()>::Continue(())
        });
        // Keep cross-column disjunctions intact in the common logical schema.
        let mixed_or = filter && matches!(e, Sql::BinaryOp { op: Op::Or, .. });
        if (sources.len() == 1 || mixed_or) && let Some(expr) = self.lower(e) {
            let out = if filter { &mut self.filters } else { &mut self.outputs };
            if !out.contains(&expr) { out.push(expr); }
            return
        }
        match e {
            Sql::BinaryOp { left, right, .. } => {
                self.add(left, false);
                self.add(right, false);
            }
            Sql::Function(f) => if let FunctionArguments::List(args) = &f.args {
                for arg in &args.args {
                    if let FunctionArg::Unnamed(FunctionArgExpr::Expr(x)) = arg { self.add(x, false); }
                }
            }
            Sql::Extract { expr, .. } | Sql::Substring { expr, .. } | Sql::InSubquery { expr, .. }
            | Sql::InList { expr, .. } => self.add(expr, false),
            Sql::Case { conditions, else_result, .. } => {
                for c in conditions { self.add(&c.condition, false); self.add(&c.result, false); }
                if let Some(x) = else_result { self.add(x, false); }
            }
            _ => {}
        }
    }
}

impl Visitor for Fixture {
    type Break = ();
    fn pre_visit_select(&mut self, s: &Select) -> ControlFlow<()> {
        if let Some(e) = &s.selection { self.add(e, true) }
        for join in s.from.iter().flat_map(|f| &f.joins) {
            if let JoinOperator::LeftOuter(JoinConstraint::On(e)) = &join.join_operator { self.add(e, true) }
        }
        for item in &s.projection {
            match item {
                SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => self.add(e, false),
                SelectItem::Wildcard(_) if self.hits => self.outputs.push(vortex_expr::root()),
                _ => {}
            }
        }
        if let GroupByExpr::Expressions(keys, _) = &s.group_by {
            for key in keys { self.add(key, false) }
        }
        ControlFlow::Continue(())
    }
    fn pre_visit_order_by_expr(&mut self, e: &OrderByExpr) -> ControlFlow<()> {
        self.add(&e.expr, false);
        ControlFlow::Continue(())
    }
}

struct Aliases<'a>(&'a mut HashSet<String>);
impl Visitor for Aliases<'_> {
    type Break = ();
    fn pre_visit_select(&mut self, s: &Select) -> ControlFlow<()> {
        for item in &s.projection {
            if let SelectItem::ExprWithAlias { alias, .. } = item { self.0.insert(alias.value.clone()); }
        }
        ControlFlow::Continue(())
    }
}
