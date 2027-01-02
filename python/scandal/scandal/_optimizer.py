"""Polars 2.2 optimized IR. Only replace a complete, bound operation."""

import json
import math

import polars as pl
from polars.io.plugins import register_io_source

from ._options import slices

try:
    from polars._plr import _expr_nodes as ex, _ir_nodes as ir
except ImportError:
    ex = ir = None


class Unsupported(Exception):
    pass


def _column(v, i):
    expr = v.view_expression(i)
    if not isinstance(expr, ex.Column) or expr.name == "*" or expr.name.startswith("^"):
        raise Unsupported
    return expr.name


def _literal(value, dtype):
    if value is None:
        raise Unsupported
    if type(value) in (str, int, bool) or (type(value) is float and math.isfinite(value)):
        return {"Literal": {"Scalar": {str(dtype): value}}}
    if type(value).__name__ == "PySeries":
        value = pl.Series._from_pyseries(value)
    if (
        isinstance(value, pl.Series)
        or dtype == pl.Date
        or isinstance(dtype, (pl.Datetime, pl.Decimal, pl.List))
    ):
        try:
            expr = pl.lit(value) if isinstance(value, pl.Series) else pl.lit(value, dtype)
            data = expr.meta.serialize(format="json")
        except (ValueError, TypeError, pl.exceptions.PolarsError) as exc:
            raise Unsupported from exc
        return json.loads(
            data,
            parse_int=lambda n: int(n) if -(1 << 63) <= int(n) < 1 << 64 else n,
        )
    raise Unsupported


def _expr(v, i):
    """Restore typed IR literals and operators understood by the IO predicate binder."""
    e = v.view_expression(i)
    if isinstance(e, ex.Column):
        return {"Column": e.name}
    if isinstance(e, ex.Literal):
        return _literal(e.value, e.dtype)
    if isinstance(e, ex.Cast):
        opts = ("Strict", "NonStrict", "Overflowing")
        simple = (
            (e.dtype.is_numeric() and not e.dtype.is_decimal())
            or e.dtype in (pl.Boolean, pl.String, pl.Binary, pl.Date)
        )
        if simple and 0 <= e.options < len(opts):
            return {"Cast": {
                "expr": _expr(v, e.expr),
                "dtype": {"Literal": str(e.dtype)},
                "options": opts[e.options],
            }}
    if isinstance(e, ex.BinaryExpr):
        op = str(e.op).removeprefix("Operator.")
        return {"BinaryExpr": {"left": _expr(v, e.left), "op": op, "right": _expr(v, e.right)}}
    if isinstance(e, ex.Function) and e.function_data:
        head = str(e.function_data[0])
        if head.startswith("BooleanFunction."):
            name = head.split(".")[1]
            if len(e.function_data) == 1 and len(e.input) == 1:
                return {"Function": {
                    "function": {"Boolean": name},
                    "input": [_expr(v, e.input[0])],
                }}
            if name == "IsBetween" and len(e.function_data) == 2 and len(e.input) == 3:
                return {"Function": {
                    "function": {"Boolean": {"IsBetween": {"closed": e.function_data[1].capitalize()}}},
                    "input": [_expr(v, x) for x in e.input],
                }}
            if name == "IsIn" and len(e.function_data) == 2 and len(e.input) == 2:
                return {"Function": {
                    "function": {"Boolean": {"IsIn": {"nulls_equal": bool(e.function_data[1])}}},
                    "input": [_expr(v, x) for x in e.input],
                }}
        elif head.startswith("StringFunction."):
            name = head.split(".")[1]
            if name in ("StartsWith", "EndsWith") and len(e.function_data) == 1 and len(e.input) == 2:
                return {"Function": {
                    "function": {"StringExpr": name},
                    "input": [_expr(v, x) for x in e.input],
                }}
            if name == "Contains" and len(e.function_data) == 3 and len(e.input) == 2:
                return {"Function": {
                    "function": {"StringExpr": {"Contains": {
                        "literal": bool(e.function_data[1]),
                        "strict": bool(e.function_data[2]),
                    }}},
                    "input": [_expr(v, x) for x in e.input],
                }}
        elif head.startswith("TemporalFunction.") and len(e.function_data) == 1 and len(e.input) == 1:
            return {"Function": {
                "function": {"TemporalExpr": head.split(".")[1]},
                "input": [_expr(v, e.input[0])],
            }}
        elif head == "StructFunction.FieldByName" and len(e.function_data) == 2 and len(e.input) == 1:
            return {"Function": {
                "function": {"StructExpr": {"FieldByName": e.function_data[1]}},
                "input": [_expr(v, e.input[0])],
            }}
    raise Unsupported


def _input(v, index):
    v.set_node(index)
    node = v.view_current_node()
    while isinstance(node, ir.SimpleProjection) or (
        isinstance(node, ir.MapFunction) and node.function[0] == "hint_sorted"
    ):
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


def _batches(plan, advice=None):
    # The finish can project or slice the intermediate output.
    def source(columns, predicate, n_rows, batch_size):
        stream = plan.start(advice)
        chunks = iter(lambda: stream.next_batch(batch_size or 65536), None)
        for batch in chunks:
            df = pl.DataFrame(batch)
            if columns is not None:
                df = df.select(pl.selectors.by_name(columns))
            if n_rows is not None:
                df = df.head(n_rows)
                n_rows -= df.height
            if predicate is not None:
                df = df.filter(predicate)
            if n_rows == 0:
                stream.validate()
            yield from slices(df, batch_size)
            if n_rows == 0:
                break

    return register_io_source(source, schema=pl.Schema(plan), validate_schema=True)


def _prepare(v, index, operation):
    table, predicate = _input(v, index)
    # Leave cooperating scans in the join. A complete aggregate can still
    # replace a subtree, in which case its source never publishes.
    if "Rows" in operation:
        fn = v.view_current_node().options[0]
        if getattr(fn, "probes", None) or getattr(fn, "builds", None):
            raise Unsupported
    plan = table.prepare(json.dumps(dict(filter=predicate, operation=operation, columns=list(v.get_schema()))))
    if plan is None:
        raise Unsupported
    return plan


def _rows(v, index, schema, wanted="All"):
    return _prepare(v, index, {"Rows": dict(columns=list(schema), wanted=wanted)})


def _bounds(name, keys, nulls_equal):
    # Publish only facts about the whole build. Polars still checks every tuple.
    x = pl.col(name)
    low, high = keys.min(), keys.max()
    if low is None:
        test = pl.lit(False)
    elif keys.dtype.is_float() and not (math.isfinite(low) and math.isfinite(high)):
        test = x.is_not_null()
    else:
        test = (x >= pl.lit(low, keys.dtype)) & (x <= pl.lit(high, keys.dtype))
        if keys.dtype.is_float():
            test = test | x.is_nan()
    if nulls_equal and keys.null_count():
        test = test | x.is_null()
    return test.meta.serialize(format="json")


def _semi(v, node, schema):
    # Inner joins omit validation in this IR. Pruning could hide duplicate keys.
    how, equal, sliced, _, _, order = node.options
    if (how != "Semi" or node.predicate is not None or sliced is not None
            or order not in ("none", "left")):
        raise Unsupported
    left = [_column(v, key.node) for key in node.left_on]
    right = [_column(v, key.node) for key in node.right_on]
    if not left or len(set(right)) != len(right):
        raise Unsupported
    pairs = list(zip(left, right, strict=True))
    probe = _rows(v, node.input_left, schema)
    v.set_node(node.input_right)
    other = v.view_current_node()
    types = v.get_schema()
    for a, b in pairs:
        dtype = types[b]
        if schema[a] != dtype or not (dtype.is_integer() or dtype.is_float() or dtype == pl.String):
            raise Unsupported
    if isinstance(other, ir.DataFrameScan) and other.selection is None:
        build = pl.DataFrame._from_pydf(other.df).select(pl.selectors.by_name(right))
    else:
        # Both sides have bound exactly. Read the build keys once and retain them
        # for the actual semi join, including nulls and repeated keys.
        plan = _rows(v, node.input_right, right)
        empty = pl.DataFrame(schema=pl.Schema(plan))
        build = pl.concat([empty, *(pl.DataFrame(batch) for batch in plan.start())])
    advice = [_bounds(a, build[b], equal) for a, b in pairs]
    return _batches(probe, advice).join(
        build.lazy(), left_on=left, right_on=right, how="semi",
        nulls_equal=equal, maintain_order=order,
    )


def _measure_argument(v, agg):
    i = agg.arguments[0]
    arg = v.view_expression(i)
    expected_opts = None if agg.name in ("mean", "n_unique") else False
    if isinstance(arg, ex.Filter):
        value = _expr(v, arg.input)
        if not _has_column(value):
            raise Unsupported
        if agg.name == "count" and agg.options is True and "Column" in value:
            # len includes nulls. Count a non-null literal on each matching row.
            value = {"Literal": {"Scalar": {"Int32": 1}}}
        elif agg.options is not expected_opts:
            raise Unsupported
        return {"Filter": {"input": value, "by": _expr(v, arg.by)}}
    if agg.options is not expected_opts:
        raise Unsupported
    if isinstance(arg, ex.Ternary):
        other = v.view_expression(arg.falsy)
        # Polars sums an empty or all-null group to zero.
        zero = (agg.name == "sum" and isinstance(other, ex.Literal)
                and type(other.value) is int and other.value == 0)
        if isinstance(other, ex.Cast):
            other = v.view_expression(other.expr)
        if zero or (isinstance(other, ex.Literal) and other.value is None):
            return {"Filter": {"input": _expr(v, arg.truthy), "by": _expr(v, arg.predicate)}}
    return _expr(v, i)


def _aggregate(v, node, schema, top=None):
    keys = []
    if isinstance(node, ir.GroupBy):
        opts = node.options
        if (node.apply or node.maintain_order or opts.dynamic is not None
                or opts.rolling is not None or opts.slice is not None):
            raise Unsupported
        keys = [_expr(v, key.node) for key in node.keys]
        if not all(map(_has_column, keys)):
            raise Unsupported
        if any(schema[key.output_name].is_nested() for key in node.keys):
            raise Unsupported
        aggs = node.aggs
    else:
        aggs = node.expr

    if not keys and len(aggs) == 1:
        e = v.view_expression(aggs[0].node)
        if isinstance(e, ex.Agg) and e.name == "n_unique" and len(e.arguments) == 1:
            argument = _measure_argument(v, e)
            if not _has_column(argument):
                raise Unsupported
            dtype = schema[aggs[0].output_name]
            frame = _batches(_prepare(v, node.input, {"Aggregate": dict(keys=[argument], measures=[])}))
            return frame.select(pl.col("k0").n_unique().cast(dtype).alias(aggs[0].output_name))

    measures = []
    finish = []

    def partial(kind, name):
        expr = pl.col(f"a{len(measures)}")
        measures.append((kind, name))
        return expr

    for agg in aggs:
        e = v.view_expression(agg.node)
        dtype = schema[agg.output_name]
        if isinstance(e, ex.Len):
            value = partial("len", None).sum().cast(dtype)
        elif isinstance(e, ex.Agg) and len(e.arguments) == 1:
            argument = _measure_argument(v, e)
            if not _has_column(argument):
                raise Unsupported
            if e.name == "mean" and dtype.is_float():
                v.set_node(node.input)
                arg_dtype = v.get_dtype(e.arguments[0])
                sum_arg = argument
                if arg_dtype.is_integer():
                    if "Filter" in argument:
                        sum_arg = {"Filter": {
                            "input": {"Cast": {
                                "expr": argument["Filter"]["input"],
                                "dtype": {"Literal": "Float64"},
                                "options": "Strict",
                            }},
                            "by": argument["Filter"]["by"],
                        }}
                    else:
                        sum_arg = {"Cast": {
                            "expr": argument,
                            "dtype": {"Literal": "Float64"},
                            "options": "Strict",
                        }}
                elif arg_dtype.is_decimal():
                    if arg_dtype.precision is None or arg_dtype.precision > 18:
                        raise Unsupported
                elif not arg_dtype.is_float():
                    raise Unsupported
                s = partial("sum", sum_arg).sum()
                if arg_dtype.is_decimal():
                    s = s.cast(pl.Float64)
                n = partial("count", argument).sum()
                value = pl.when(n > 0).then((s / n).cast(dtype))
            else:
                part = partial(e.name, argument)
                if e.name == "count":
                    value = part.sum().cast(dtype)
                elif e.name == "sum" and dtype.is_integer():
                    value = part.sum().cast(dtype, wrap_numerical=True)
                elif e.name == "sum" and dtype.is_float():
                    value = part.sum().cast(dtype)
                elif e.name == "sum" and dtype.is_decimal():
                    value = part.sum()
                elif e.name in ("min", "max") and not dtype.is_nested():
                    value = part.min() if e.name == "min" else part.max()
                    if dtype.is_float():
                        # A group with only NaNs and nulls has no numeric extremum.
                        present = partial("count", argument).sum() > 0
                        value = value.fill_null(pl.when(present).then(pl.lit(float("nan"), dtype)))
                else:
                    raise Unsupported
        else:
            raise Unsupported
        finish.append(value.alias(agg.output_name))
    if not keys and not finish:
        raise Unsupported
    request = dict(keys=keys, measures=measures)
    if top is not None:
        # Sort names refer to the final aggregate. Bind them to input keys.
        inputs = {key.output_name: expr for key, expr in zip(node.keys, keys, strict=True)}
        prefix = []
        for expr, desc, last in top["keys"]:
            if expr.get("Column") not in inputs:
                break
            prefix.append((inputs[expr["Column"]], desc, last))
        if prefix:
            request["wanted"] = {"Top": dict(top, keys=prefix)}
    frame = _batches(_prepare(v, node.input, {"Aggregate": request}))
    if not keys:
        return frame.select(finish)
    groups = [pl.col(f"k{i}").alias(key.output_name) for i, key in enumerate(node.keys)]
    return frame.group_by(groups).agg(finish)


def _indices(e):
    if not isinstance(e, ex.Literal) or not e.dtype.is_integer():
        raise Unsupported
    if type(e.value) is int:
        return [e.value]
    if not hasattr(e.value, "to_list"):
        raise Unsupported
    return e.value.to_list()


def _gather(v, node, schema):
    if isinstance(node, ir.Select):
        columns, positions = [], None
        for e in node.expr:
            g = v.view_expression(e.node)
            if not isinstance(g, ex.Gather) or g.scalar:
                raise Unsupported
            indices = _indices(v.view_expression(g.idx))
            if positions is not None and indices != positions:
                raise Unsupported
            positions = indices
            columns.append(_column(v, g.expr))
        if len(set(columns)) != len(columns):
            raise Unsupported
    else:
        columns = list(schema)
        v.set_node(node.idxs)
        idx = v.view_current_node()
        if isinstance(idx, ir.Select) and len(idx.expr) == 1:
            positions = _indices(v.view_expression(idx.expr[0].node))
            source, predicate = _input(v, idx.input)
            if predicate is not None or source is not _input(v, node.input)[0]:
                raise Unsupported
        elif isinstance(idx, ir.DataFrameScan) and idx.selection is None:
            if len(v.get_schema()) != 1:
                raise Unsupported
            series = pl.DataFrame._from_pydf(idx.df)[next(iter(v.get_schema()))]
            if not series.dtype.is_integer():
                raise Unsupported
            positions = series.to_list()
        else:
            raise Unsupported
    spec = dict(columns=columns, positions=positions)
    plan = _prepare(v, node.input, {"Gather": spec})
    if columns == list(schema):
        return _batches(plan)
    return _batches(plan).select([
        pl.col(name).alias(alias) for name, alias in zip(columns, schema, strict=True)
    ])


def _project(v, node, schema):
    exprs = node.expr if isinstance(node, ir.Select) else node.exprs
    values = {e.output_name: _expr(v, e.node) for e in exprs}
    if isinstance(node, ir.Select) and not any(_has_column(e) for e in values.values()):
        # A select of scalar literals has one row even over an empty table.
        raise Unsupported
    entries = [(name, values.get(name, {"Column": name})) for name in schema]
    plan = _prepare(v, node.input, {"Project": entries})
    if pl.Schema(plan) != schema:
        raise Unsupported
    return _batches(plan)


def _has_column(expr):
    if isinstance(expr, dict):
        return "Column" in expr or any(map(_has_column, expr.values()))
    return isinstance(expr, list) and any(map(_has_column, expr))


def _rewrite(v, *, top_only=False):
    node = v.view_current_node()
    schema = v.get_schema()
    if isinstance(node, ir.SimpleProjection):
        v.set_node(node.input)
        return _rewrite(v, top_only=top_only).select(pl.selectors.by_name(list(schema)))
    if top_only and (not isinstance(node, ir.Sort) or node.slice is None):
        raise Unsupported
    # Polars returns a Gather node but does not export its class in _ir_nodes.
    if type(node).__name__ == "Gather" or (
        isinstance(node, ir.Select) and node.expr
        and isinstance(v.view_expression(node.expr[0].node), ex.Gather)
    ):
        return _gather(v, node, schema)
    if isinstance(node, ir.Join):
        return _semi(v, node, schema)
    if isinstance(node, ir.Slice):
        try:
            return _batches(_rows(v, node.input, schema, {"Slice": [node.offset, node.len]}))
        except Unsupported:
            if node.offset < 0:
                raise
        first = {"First": node.offset + node.len}
        frame = _batches(_rows(v, node.input, schema, first))
        return frame.slice(node.offset, node.len)
    if isinstance(node, ir.MapFunction):
        match node.function:
            case ("hint_sorted", [(name, desc, last)]):
                v.set_node(node.input)
                return _rewrite(v).set_sorted(name, descending=desc, nulls_last=last)
            case ("explode", [name], empty, nulls):
                spec = dict(columns=list(schema), name=name, empty=empty, nulls=nulls)
                return _batches(_prepare(v, node.input, {"Explode": spec}))
            case _:
                raise Unsupported
    if isinstance(node, ir.Distinct):
        keep, subset, maintain_order, sliced = node.options
        if keep != "any" or subset is not None or maintain_order or sliced is not None:
            raise Unsupported
        if any(dtype.is_nested() for dtype in schema.values()):
            raise Unsupported
        keys = [{"Column": name} for name in schema]
        frame = _batches(_prepare(v, node.input, {"Aggregate": dict(keys=keys, measures=[])}))
        groups = [pl.col(f"k{i}").alias(name) for i, name in enumerate(schema)]
        return frame.select(groups).unique()
    if isinstance(node, ir.GroupBy) or (
        isinstance(node, ir.Select) and all(
            isinstance(v.view_expression(e.node), (ex.Agg, ex.Len)) for e in node.expr
        )
    ):
        return _aggregate(v, node, schema)
    if isinstance(node, (ir.Select, ir.HStack)):
        return _project(v, node, schema)
    if not isinstance(node, ir.Sort):
        raise Unsupported
    stable, last, descending = node.sort_options
    expressions = [_expr(v, e.node) for e in node.by_column]
    if not all(map(_has_column, expressions)):
        raise Unsupported
    try:
        names = [pl.Expr.deserialize(json.dumps(e).encode(), format="json") for e in expressions]
    except (ValueError, pl.exceptions.PolarsError) as exc:
        raise Unsupported from exc
    if node.slice is None:
        v.set_node(node.input)
        frame = _rewrite(v)
    else:
        offset, limit, _ = node.slice
        if offset < 0:
            raise Unsupported
        keys = list(zip(expressions, descending, last, strict=True))
        top = dict(keys=keys, limit=limit, offset=offset, stable=stable)
        try:
            frame = _batches(_rows(v, node.input, schema, {"Top": top}))
        except Unsupported:
            v.set_node(node.input)
            child = v.view_current_node()
            if isinstance(child, ir.GroupBy) and all("Column" in e for e in expressions):
                frame = _aggregate(v, child, v.get_schema(), top)
            elif top_only:
                raise
            else:
                frame = _rewrite(v)
    frame = frame.sort(names, descending=descending, nulls_last=last, maintain_order=stable)
    return frame if node.slice is None else frame.slice(offset, limit)
