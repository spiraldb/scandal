"""Local plan rules that need arguments absent from Polars' optimized IR."""

import polars as pl

from ._engine import _root

try:
    from polars.lazyframe.engine import _AutoEngine
    from polars.lazyframe.engine_config import _select_engine
except ImportError:
    _select_engine = None


def _key(name):
    return isinstance(name, str) and name != "*" and not name.startswith("^")


class ScanFrame(pl.LazyFrame):
    # Polars constructs a fresh frame through _from_pyldf for each transformation.
    # Only an untouched source or the immediately preceding join has provenance.
    _source_schema = None
    _inner = None

    @classmethod
    def source(cls, frame, schema):
        result = cls._from_pyldf(frame._ldf)
        result._source_schema = schema
        return result

    def as_polars(self):
        """Share the lazy plan with APIs that require the exact Polars class."""
        return pl.LazyFrame._from_pyldf(self._ldf)

    def collect(self, *, engine="auto", **options):
        # Keep custom engines, callbacks and background execution in charge.
        if (_select_engine is not None and self._source_schema is None
                and not options.get("background") and not options.get("post_opt_callback")
                and type(_select_engine(engine)) in (_AutoEngine, pl.StreamingEngine, pl.InMemoryEngine)):
            frame = _root(self, options.get("optimizations"), top_only=True)
            if frame is not self:
                return frame.collect(engine=engine, **options)
        return super().collect(engine=engine, **options)

    def join(self, other, on=None, how="inner", **options):
        result = super().join(other, on, how, **options)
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
