"""Follow unchanged join keys to scan occurrences in Polars' optimized IR."""

from collections import defaultdict
from contextvars import ContextVar

import polars as pl

from . import _native
from ._optimizer import Unsupported, _column, ex, ir


# Polars' binary plan codec copies Python callbacks synchronously. Keep the
# actual bindings here only while copying, never on an execution thread.
_copy = ContextVar("scandal_plan_copy")


def _restore(key):
    return _copy.get()[key]


class Source:
    def __init__(self, source):
        self.io_source = source
        self.probes = []
        self.builds = []

    def __reduce__(self):
        return _restore, (id(self),)

    def __call__(self, with_columns, predicate, n_rows, batch_size):
        parsed = True
        if predicate:
            try:
                predicate = pl.Expr.deserialize(predicate)
            except Exception:  # Polars retains the undecoded expression.
                predicate, parsed = None, False
        joins = (self.probes, self.builds) if self.probes or self.builds else None
        return self.io_source(with_columns, predicate, n_rows, batch_size, joins), parsed


def _local(v, index):
    expr = v.view_expression(index)
    if isinstance(expr, ex.Column):
        return True
    if isinstance(expr, ex.Literal):
        return type(expr.value) in (int, float, str, bool)
    return (
        isinstance(expr, ex.BinaryExpr)
        and str(expr.op).split(".")[-1] in ("Eq", "NotEq", "Lt", "LtEq", "Gt", "GtEq", "And", "Or")
        and _local(v, expr.left) and _local(v, expr.right)
    )


def _group(v, node):
    opts = node.options
    if (node.apply or opts.dynamic is not None or opts.rolling is not None
            or opts.slice is not None):
        return False
    for agg in node.aggs:
        e = v.view_expression(agg.node)
        if isinstance(e, ex.Len):
            continue
        if not (isinstance(e, ex.Agg) and e.name in ("sum", "min", "max", "count", "n_unique")
                and len(e.arguments) == 1 and _local(v, e.arguments[0])):
            return False
    return True


class _Graph:
    def __init__(self):
        self.sources = []
        self.uses = defaultdict(list)
        self.inputs = defaultdict(set)

    def visit(self, v, index):
        v.set_node(index)
        node = v.view_current_node()
        schema = v.get_schema()
        if isinstance(node, ir.PythonScan):
            source, _, kind, _, prefix = node.options
            if type(source) is not Source or kind != "io_plugin" or prefix is not None:
                raise Unsupported
            i = len(self.sources)
            self.sources.append(source)
            self.uses[source].append(i)
            return {k: (i, k, t) for k, t in schema.items() if t.is_integer()}
        if isinstance(node, ir.Join):
            return self.join(v, node, schema)
        if not isinstance(node, (ir.Filter, ir.SimpleProjection, ir.Cache, ir.Select,
                                 ir.GroupBy, ir.Sort, ir.HStack, ir.MapFunction, ir.Slice)):
            raise Unsupported
        fields = self.visit(v, node.input)
        v.set_node(index)
        if isinstance(node, ir.SimpleProjection):
            return {k: fields[k] for k in schema if k in fields}
        if isinstance(node, ir.Cache):
            return fields
        if isinstance(node, ir.MapFunction):
            return fields if node.function[0] == "hint_sorted" else {}
        if isinstance(node, ir.Sort):
            return fields if node.slice is None and all(_local(v, e.node) for e in node.by_column) else {}
        if isinstance(node, ir.Filter):
            return fields if _local(v, node.predicate.node) else {}
        if isinstance(node, ir.GroupBy):
            if not _group(v, node):
                return {}
            expressions = node.keys
        elif isinstance(node, ir.Select):
            expressions = node.expr
        else:
            return {}
        result = {}
        for expr in expressions:
            e = v.view_expression(expr.node)
            if not isinstance(e, ex.Column):
                return {}
            if e.name in fields:
                result[expr.output_name] = fields[e.name]
        return result

    def join(self, v, node, schema):
        how, _, sliced, suffix, coalesce, _ = node.options
        left = self.visit(v, node.input_left)
        v.set_node(node.input_left)
        names = v.get_schema()
        right = self.visit(v, node.input_right)
        if sliced is not None or how not in ("Inner", "Semi", "Anti", "Left", "Right"):
            return {}
        if node.predicate is not None:
            return {}
        for x, y in zip(node.left_on, node.right_on, strict=True):
            a, b = _column(v, x.node), _column(v, y.node)
            if a not in left or b not in right or left[a][2] != right[b][2]:
                continue
            if how != "Right":
                self.inputs[right[b]].add(left[a])
            if how in ("Inner", "Right", "Semi"):
                self.inputs[left[a]].add(right[b])

        # A null-extended column cannot stand for its input. Only carry the
        # preserved side beyond an outer join.
        result = {} if how == "Right" else left.copy()
        if how in ("Right", "Inner"):
            for name, origin in right.items():
                out = name + suffix if name in names else name
                if out in schema:
                    result[out] = origin
        return {k: x for k, x in result.items() if k in schema and schema[k] == x[2]}

    def connect(self, copies):
        # A shared probe can use only facts valid at every occurrence. A
        # shared build could publish one branch's subset, so never use it.
        incoming = defaultdict(set)
        for dst, direct in self.inputs.items():
            todo = list(direct)
            seen = {dst}
            while todo:
                key = todo.pop()
                if key not in seen:
                    seen.add(key)
                    todo.extend(self.inputs.get(key, ()))
            i, col, _ = dst
            for j, name, _ in seen:
                source = self.sources[j]
                if source is not self.sources[i] and len(self.uses[source]) == 1:
                    incoming[i].add((source, name, col))
        for probe, indices in self.uses.items():
            for source, name, col in set.intersection(*(incoming[i] for i in indices)):
                build = copies[id(source)]
                keys = dict(build.builds).get(name)
                if keys is None:
                    keys = _native.Keys()
                    build.builds.append((name, keys))
                copies[id(probe)].probes.append((col, keys))


def advised(lf, optimizations):
    if ir is None:
        return lf
    try:
        plan = lf._ldf
        if optimizations is not None:
            plan = plan.with_optimizations(optimizations._pyoptflags)
        v = plan.visit()
        if v.version() != (16, 2):
            return lf
        graph = _Graph()
        graph.visit(v, v.get_node())
        copies = {id(s): Source(s.io_source) for s in graph.uses}
        graph.connect(copies)
        if not any(s.builds for s in copies.values()):
            return lf
        token = _copy.set(copies)
        try:
            return pl.LazyFrame.deserialize(lf.serialize())
        finally:
            _copy.reset(token)
    except (Unsupported, NotImplementedError, KeyError, TypeError, pl.exceptions.PolarsError):
        return lf
