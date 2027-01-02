"""Follow unchanged join keys to scan occurrences in Polars' optimized IR."""

from collections import defaultdict
from contextvars import ContextVar
from datetime import date, datetime
from decimal import Decimal
from weakref import ref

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
        self.shared = False
        self.unused = set()
        self.columns = None

    def links(self):
        builds = [(k, keys) for k, get in self.builds if (keys := get()) is not None]
        return self.probes, builds

    def _run(self, columns, predicate, n_rows, batch_size):
        # Producers retain weak references. Keep the subscription alive
        # until this probe closes, including while its scan is running.
        try:
            yield from self.io_source(columns, predicate, n_rows, batch_size, self)
        finally:
            if not self.shared:
                self.probes = []

    def __reduce__(self):
        if id(self) not in _copy.get({}):
            raise TypeError("a ScanDAL binding requires its local collection")
        return _restore, (id(self),)

    def __call__(self, with_columns, predicate, n_rows, batch_size):
        parsed = True
        if predicate:
            try:
                predicate = pl.Expr.deserialize(predicate)
            except Exception:  # Polars retains the undecoded expression.
                predicate, parsed = None, False
        read = self._run if parsed and (self.probes or self.builds or self.unused) else self.io_source
        return read(with_columns, predicate, n_rows, batch_size), parsed


def _inspect(v, index):
    # Never copy an opaque Python callback, even above the last join.
    expr = v.view_expression(index)
    if isinstance(expr, (ex.Column, ex.Literal, ex.Len)):
        return
    if isinstance(expr, ex.Cast):
        children = (expr.expr,)
    elif isinstance(expr, ex.BinaryExpr):
        children = (expr.left, expr.right)
    elif isinstance(expr, ex.Agg):
        children = expr.arguments
    elif isinstance(expr, ex.Function):
        children = expr.input
    elif isinstance(expr, ex.Ternary):
        children = (expr.predicate, expr.truthy, expr.falsy)
    else:
        raise Unsupported
    for child in children:
        _inspect(v, child)


def _local(v, index, *, grouped=False):
    """Expressions which do not look outside the current row or group."""
    expr = v.view_expression(index)
    if isinstance(expr, ex.Column):
        return True
    if isinstance(expr, ex.Literal):
        return (
            isinstance(expr.value, (int, float, str, bool, date, datetime, Decimal, list, pl.Series))
            or type(expr.value).__name__ == "PySeries"
        )
    if isinstance(expr, ex.Cast) and expr.options == 1 and expr.dtype == pl.Float64:
        return _local(v, expr.expr, grouped=grouped)
    if grouped:
        if isinstance(expr, ex.Len):
            return True
        if isinstance(expr, ex.Agg):
            if expr.name not in ("sum", "min", "max", "count", "n_unique", "mean") or len(expr.arguments) != 1:
                return False
            # A decimal sum reports overflow, also for a group no join needs.
            if expr.name == "sum" and v.get_dtype(expr.arguments[0]).is_decimal():
                return False
            return _local(v, expr.arguments[0])
    if isinstance(expr, ex.Function) and expr.function_data:
        head = str(expr.function_data[0])
        if (
            expr.function_data[0] == "dynamic_pred"
            or head in (
                "BooleanFunction.IsNull", "BooleanFunction.IsNotNull",
                "BooleanFunction.IsNan", "BooleanFunction.IsNotNan",
                "BooleanFunction.Not", "BooleanFunction.IsIn", "BooleanFunction.IsBetween",
                "StringFunction.StartsWith", "StringFunction.EndsWith",
                "StringFunction.LenBytes", "StringFunction.LenChars",
                "StringFunction.ToLowercase", "StringFunction.ToUppercase",
            )
            or (
                head == "StringFunction.Slice"
                and (
                    len(expr.input) == 2
                    or (
                        len(expr.input) == 3
                        and isinstance((length := v.view_expression(expr.input[2])), ex.Literal)
                        and (length.value is None or (type(length.value) is int and length.value >= 0))
                    )
                )
            )
            or (head == "StringFunction.Contains" and len(expr.function_data) == 3 and expr.function_data[1])
        ):
            return all(_local(v, arg, grouped=grouped) for arg in expr.input)
    if isinstance(expr, ex.BinaryExpr):
        op = str(expr.op).removeprefix("Operator.")
        if op in ("Eq", "NotEq", "Lt", "LtEq", "Gt", "GtEq", "And", "Or") or (
            grouped and op == "Multiply" and v.get_dtype(index).is_float()
        ):
            return _local(v, expr.left, grouped=grouped) and _local(v, expr.right, grouped=grouped)
    return False


def _group(v, node):
    opts = node.options
    if opts.dynamic is not None or opts.rolling is not None or opts.slice is not None:
        return False
    v.set_node(node.input)
    return all(_local(v, e.node, grouped=True) for e in node.aggs)


class _Graph:
    def __init__(self):
        self.sources = []
        self.uses = defaultdict(list)
        self.inputs = defaultdict(set)
        self.unused = {}

    def visit(self, v, index, kept=None):
        v.set_node(index)
        node = v.view_current_node()
        schema = v.get_schema()
        for expr in v.get_exprs():
            _inspect(v, expr.node)
        if isinstance(node, ir.PythonScan):
            source, columns, kind, predicate, prefix = node.options
            if type(source) is not Source or kind != "io_plugin" or prefix is not None:
                raise Unsupported
            i = len(self.sources)
            self.sources.append(source)
            self.uses[source].append(i)
            if kept is not None and predicate is not None and columns:
                self.unused[source] = columns, schema.keys() - kept
            return {
                k: (i, k, t) for k, t in schema.items()
                if t.is_integer() and t not in (pl.Int128, pl.UInt128)
            }
        if isinstance(node, ir.Join):
            return self.join(v, index, node, schema)
        if not isinstance(node, (ir.Filter, ir.SimpleProjection, ir.Cache, ir.Select,
                                 ir.GroupBy, ir.Sort, ir.HStack, ir.MapFunction, ir.Slice)):
            raise Unsupported
        fields = self.visit(v, node.input, schema.keys() if isinstance(node, ir.SimpleProjection) else None)
        v.set_node(index)
        if isinstance(node, ir.SimpleProjection):
            return {k: fields[k] for k in schema if k in fields}
        if isinstance(node, ir.Cache):
            return fields
        if isinstance(node, ir.MapFunction):
            if node.function[0] != "hint_sorted":
                raise Unsupported
            return fields
        if isinstance(node, ir.Sort):
            return fields if node.slice is None and all(_local(v, e.node) for e in node.by_column) else {}
        if isinstance(node, ir.Filter):
            return fields if _local(v, node.predicate.node) else {}
        if isinstance(node, ir.HStack):
            if not all(_local(v, e.node) for e in node.exprs):
                return {}
            overwritten = {e.output_name for e in node.exprs}
            return {k: origin for k, origin in fields.items() if k not in overwritten}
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

    def join(self, v, index, node, schema):
        how, _, sliced, suffix, coalesce, _ = node.options
        left = self.visit(v, node.input_left)
        v.set_node(node.input_left)
        names = v.get_schema()
        right = self.visit(v, node.input_right)
        v.set_node(index)
        if how == ("Inner", "fused_predicate") and _local(v, node.predicate.node):
            how = "Inner"
        if sliced is not None or how not in ("Inner", "Semi", "Anti", "Left", "Right"):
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
        # Coalesced keys disappear before Polars resolves suffix collisions.
        if coalesce and how == "Right":
            names = names.keys() - {key.output_name for key in node.left_on}
        omitted = {key.output_name for key in node.right_on} if coalesce and how == "Inner" else set()
        result = {} if how == "Right" else left.copy()
        if how in ("Right", "Inner"):
            for name, origin in right.items():
                if name in omitted:
                    continue
                result[name + suffix if name in names else name] = origin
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
        filters = {}
        for probe, indices in self.uses.items():
            copy = copies[id(probe)]
            copy.shared = len(indices) > 1
            if not copy.shared and probe in self.unused:
                copy.columns, copy.unused = self.unused[probe]
            for source, name, col in set.intersection(*(incoming[i] for i in indices)):
                build = copies[id(source)]
                keys = filters.get((source, name))
                if keys is None:
                    keys = filters[source, name] = _native.Keys()
                    build.builds.append((name, ref(keys)))
                copies[id(probe)].probes.append((col, keys))


def advised(lf, optimizations, streaming=True):
    if ir is None:
        return lf
    try:
        # Match the execution engine's predicate and common subplan passes.
        flags = (optimizations or pl.QueryOptFlags())._pyoptflags.copy()
        flags.streaming = streaming and not flags.eager
        v = lf._ldf.with_optimizations(flags).visit()
        if v.version() != (16, 2):
            return lf
        graph = _Graph()
        graph.visit(v, v.get_node())
        copies = {id(s): Source(s.io_source) for s in graph.uses}
        graph.connect(copies)
        if not any(s.builds or s.unused for s in copies.values()):
            return lf
        token = _copy.set(copies)
        try:
            plan = lf.serialize()
            # Expansion callbacks disappear from the visitor and could pick
            # different columns when Polars plans the copy. Its named MessagePack
            # variants survive in the DSL. A literal matching one only opts out.
            if any(tag in plan for tag in (
                b"PipeWithDtype", b"PipeWithSchema", b"RenameAlias", b"MapFieldNames",
            )):
                return lf
            return pl.LazyFrame.deserialize(plan)
        finally:
            _copy.reset(token)
    except (Unsupported, NotImplementedError, KeyError, TypeError, ValueError, pl.exceptions.PolarsError):
        return lf
