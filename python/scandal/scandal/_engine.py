"""Opt-in local collection with Polars' own execution engines."""

import polars as pl

from ._joins import advised
from ._optimizer import Unsupported, _rewrite, ir


def _replace(v, *args):
    """Only the in-memory planner supports replacing arbitrary IR subtrees."""
    if v.version() != (16, 2):
        return
    seen = set()

    def visit(index):
        if index in seen:
            return
        seen.add(index)
        v.set_node(index)
        inputs = v.get_inputs()
        if not inputs:
            return
        try:
            result = _rewrite(v)
        except (Unsupported, NotImplementedError):
            for child in inputs:
                visit(child)
            return

        def execute(columns, predicate, limit):
            # The replacement comes after pushdowns. It owns the full node.
            if any(arg is not None for arg in (columns, predicate, limit)):
                raise RuntimeError("unexpected pushdown into optimized node")
            return result.collect(engine="in-memory")

        v.set_node(index)
        v.set_udf(execute)

    root = v.get_node()
    visit(root)
    v.set_node(root)


def _root(lf, optimizations=None, *, top_only=False):
    if ir is not None:
        try:
            plan = lf._ldf
            if optimizations is not None:
                plan = plan.with_optimizations(optimizations._pyoptflags)
            v = plan.visit()
            if v.version() == (16, 2):
                return _rewrite(v, top_only=top_only)
        except (Unsupported, NotImplementedError):
            pass
    return lf


class StreamingEngine(pl.StreamingEngine):
    """Keep Polars streaming by rebuilding only recognized whole plans."""

    def collect(self, lf, *, optimizations, background=False, post_opt_callback=None):
        if not background and post_opt_callback is None:
            lf = _root(lf, optimizations)
        return super().collect(
            lf, optimizations=optimizations, background=background,
            post_opt_callback=post_opt_callback,
        )


class InMemoryEngine(pl.InMemoryEngine):
    """Let the in-memory executor materialize recognized subtrees."""

    def _post_opt_callback(self, *, background, eager):
        if ir is not None and not background and not eager:
            return _replace
        return None


def collect(lf: pl.LazyFrame, *, engine="auto") -> pl.DataFrame:
    """Collect with ScanDAL pushdowns on Polars' local engines."""
    if engine == "in-memory":
        engine = InMemoryEngine()
    elif engine == "streaming":
        engine = StreamingEngine()
    elif engine == "auto":
        if getattr(lf, "_joins", False):
            lf = advised(lf, None)
        lf = _root(lf)
    return lf.collect(engine=engine)
