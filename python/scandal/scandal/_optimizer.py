"""Polars 2.2 optimized IR. Only replace a complete, bound operation."""

import json
import math

import polars as pl
from polars.io.plugins import register_io_source

try:
    from polars._plr import _expr_nodes as ex, _ir_nodes as ir
except ImportError:
    ir = None


class Unsupported(Exception):
    pass


def _column(v, i):
    expr = v.view_expression(i)
    if not isinstance(expr, ex.Column) or expr.name == "*" or expr.name.startswith("^"):
        raise Unsupported
    return expr.name


def _expr(v, i):
    """Restore typed IR literals and operators understood by the IO predicate binder."""
    e = v.view_expression(i)
    if isinstance(e, ex.Column):
        return {"Column": e.name}
    if isinstance(e, ex.Literal):
        value = e.value
        if type(value) in (str, int, bool) or (type(value) is float and math.isfinite(value)):
            return {"Literal": {"Scalar": {str(e.dtype): value}}}
    if isinstance(e, ex.BinaryExpr):
        op = str(e.op).removeprefix("Operator.")
        return {"BinaryExpr": {"left": _expr(v, e.left), "op": op, "right": _expr(v, e.right)}}
    if isinstance(e, ex.Function) and len(e.function_data) == 1:
        name = str(e.function_data[0])
        if name.startswith("BooleanFunction.") and len(e.input) == 1:
            return {"Function": {
                "function": {"Boolean": name.split(".")[1]}, "input": [_expr(v, e.input[0])]
            }}
    raise Unsupported


def _input(v, index):
    v.set_node(index)
    node = v.view_current_node()
    while isinstance(node, ir.SimpleProjection):
        v.set_node(node.input)
        node = v.view_current_node()
    if not isinstance(node, ir.PythonScan):
        raise Unsupported
    fn, _, kind, predicate, prefix = node.options
    table = getattr(getattr(fn, "io_source", None), "_scandal_table", None)
    if table is None or kind != "io_plugin" or prefix is not None:
        raise Unsupported
    if predicate is not None:
        if predicate[0] != "polars":
            raise Unsupported
        predicate = json.dumps(_expr(v, predicate[1]))
    return table, predicate


def _batches(plan):
    # The finish can project or slice the intermediate output.
    def source(columns, predicate, n_rows, batch_size):
        for batch in plan.start():
            df = pl.DataFrame(batch)
            if columns is not None:
                df = df.select(columns)
            if n_rows is not None:
                df = df.head(n_rows)
                n_rows -= df.height
            if predicate is not None:
                df = df.filter(predicate)
            yield df
            if n_rows == 0:
                break

    return register_io_source(source, schema=pl.Schema(plan), validate_schema=True)


def _rewrite(v):
    node = v.view_current_node()
    schema = v.get_schema()
    if isinstance(node, ir.SimpleProjection):
        v.set_node(node.input)
        return _rewrite(v).select(list(schema))
    if not isinstance(node, ir.Sort) or node.slice is None:
        raise Unsupported
    offset, limit, _ = node.slice
    if offset < 0:
        raise Unsupported
    stable, last, descending = node.sort_options
    names = [_column(v, e.node) for e in node.by_column]
    keys = list(zip(names, descending, last, strict=True))
    table, predicate = _input(v, node.input)
    top = dict(keys=keys, limit=limit, offset=offset, stable=stable)
    plan = table.prepare(json.dumps(dict(
        columns=list(schema), filter=predicate, operation={"Top": top}
    )))
    if plan is None:
        raise Unsupported
    return _batches(plan).sort(
        names, descending=descending, nulls_last=last, maintain_order=stable
    ).slice(offset, limit)


def collect(lf: pl.LazyFrame, *, engine="auto") -> pl.DataFrame:
    """Collect with ScanDAL pushdowns on Polars' local engines."""
    if ir is not None and engine in ("auto", "streaming", "in-memory"):
        try:
            v = lf._ldf.visit()
            if v.version() == (16, 2):
                lf = _rewrite(v)
        except (Unsupported, NotImplementedError):
            pass
    return lf.collect(engine=engine)
