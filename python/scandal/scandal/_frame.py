"""Local plan rules that need arguments absent from Polars' optimized IR."""

from functools import wraps

import polars as pl
from polars.lazyframe.group_by import LazyGroupBy

from ._engine import InMemoryEngine, StreamingEngine, _root
from ._joins import advised

try:
    from polars.lazyframe.engine import _AutoEngine
    from polars.lazyframe.engine_config import _select_engine
except ImportError:
    _select_engine = None


def _key(name):
    return isinstance(name, str) and name != "*" and not name.startswith("^")


def _chain(method, *, ranks=False):
    # Visiting a plan can run schema callbacks. Only inspect a direct chain of
    # scan operations. The visitor still has to prove the complete shape.
    @wraps(method)
    def apply(self, *args, **kwargs):
        frame = method(self, *args, **kwargs)
        frame._joins = self._joins
        frame._filtered = self._filtered or method is pl.LazyFrame.filter
        if self._ranked is not None:
            frame._ranked = self._ranked or ranks
        return frame

    return apply


class _Groups(LazyGroupBy):
    def agg(self, *args, **kwargs):
        frame = ScanFrame._from_pyldf(super().agg(*args, **kwargs)._ldf)
        frame._joins = self._joins
        frame._filtered = self._filtered
        frame._ranked = self._ranked
        return frame


class ScanFrame(pl.LazyFrame):
    # Polars constructs a fresh frame through _from_pyldf for each transformation.
    # Direct semi-join rewrites need the immediately preceding inner join.
    _source_schema = None
    _inner = None
    _ranked = None
    _filtered = False
    # The visitor omits validation. Only a chain of known operations, all of
    # whose joins requested m:m, can prove we cannot hide a uniqueness error.
    _joins = None

    filter = _chain(pl.LazyFrame.filter)
    select = _chain(pl.LazyFrame.select)
    sort = _chain(pl.LazyFrame.sort, ranks=True)
    top_k = _chain(pl.LazyFrame.top_k, ranks=True)
    bottom_k = _chain(pl.LazyFrame.bottom_k, ranks=True)
    slice = _chain(pl.LazyFrame.slice)
    with_columns = _chain(pl.LazyFrame.with_columns)
    rename = _chain(pl.LazyFrame.rename)
    set_sorted = _chain(pl.LazyFrame.set_sorted)
    cache = _chain(pl.LazyFrame.cache)

    def group_by(self, *args, **kwargs):
        groups = _Groups(super().group_by(*args, **kwargs).lgb)
        groups._joins = self._joins
        groups._filtered = self._filtered
        groups._ranked = self._ranked
        return groups

    @classmethod
    def source(cls, fresh, schema, source):
        result = cls._from_pyldf(fresh()._ldf)
        result._fresh = fresh
        result._io_source = source
        result._source_schema = schema
        result._ranked = False
        result._joins = False
        return result

    def as_polars(self):
        """Share the lazy plan with APIs that require the exact Polars class."""
        return pl.LazyFrame._from_pyldf(self._ldf)

    def collect(self, *, engine="auto", **options):
        # Keep custom engines, callbacks and background execution in charge.
        if (
            (self._ranked or self._joins or self._filtered) and _select_engine is not None
            and not options.get("background")
            and options.get("post_opt_callback") is None
            and (kind := type(_select_engine(engine))) in (
                _AutoEngine, pl.StreamingEngine, pl.InMemoryEngine, StreamingEngine, InMemoryEngine
            )
        ):
            optimizations = options.get("optimizations")
            frame = _root(self, optimizations, top_only=True) if self._ranked and not self._joins else self
            if frame is self and self._joins is not None:
                frame = advised(self, optimizations, kind not in (pl.InMemoryEngine, InMemoryEngine))
            if frame is not self:
                return frame.collect(engine=engine, **options)
        return super().collect(engine=engine, **options)

    def join(self, other, on=None, how="inner", **options):
        # Two bare leaves can have independent predicates in each join.
        # Reuse their bound snapshots, giving each occurrence a callback.
        # A derived input can share an entire subplan, including its scan.
        eligible = (self._joins is not None and isinstance(other, ScanFrame)
                    and other._joins is not None and options.get("validate", "m:m") == "m:m")
        if (eligible and self is not other and how in ("inner", "semi", "anti", "left", "right")
                and self._source_schema is not None and other._source_schema is not None):
            joined = self._fresh().join(other._fresh(), on, how, **options)
            result = ScanFrame._from_pyldf(joined._ldf)
        else:
            result = super().join(other, on, how, **options)
        if eligible:
            result._joins = True
        left = options.get("left_on", on)
        right = options.get("right_on", on)
        if not (
            _key(left) and _key(right)
            and options.get("validate", "m:m") == "m:m"
            and options.get("maintain_order") in (None, "none")
        ):
            return result

        if how == "inner" and isinstance(other, ScanFrame):
            a, b = self._source_schema, other._source_schema
            if (a is not None and b is not None and left in a and right in b
                    and a[left] == b[right] and a.keys().isdisjoint(b)):
                result._inner = self, other, options, left, right
        elif how == "semi" and self._inner is not None:
            # A semi join is a membership filter. Apply it to the input that
            # owns the payload column before multiplying matches. Leave both
            # join keys alone so coalescing and coercions stay with Polars.
            a, b, inner, x, y = self._inner
            if left in (x, y):
                return result
            if left in a._source_schema:
                return a.join(other, on, how, **options).join(b, **inner)
            if left in b._source_schema:
                return a.join(b.join(other, on, how, **options), **inner)
        return result
