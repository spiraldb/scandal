# Raw projection costs

Base 717810b0e. DuckDB already has a vector cursor. The scheduler was
also cutting the projection into vectors. Each cut rebuilt the inputs,
evaluated the projection, charged and enqueued a batch and constructed
a fresh set of exporters. Even an identity projection paid that cost.
At 100M rows that is at least 48,827 handoffs. It also made the scan
convert large run-end pages to expanded dictionary indices before
the exporter could see the runs.

Let the exporter drain each projection. Keep short handoffs for limits,
Top N and non-projection output. DataFusion likewise accepts Arrow
batches with a natural page boundary, keeping the session size for
candidate sets, limits and other emits. Work can still be divided among
available workers. No second vector interface or change to the store.

The Vortex reader and this adapter both use a reusable DuckDB dictionary
and selection vectors. Here the values array identity and presence of
a null slot key the conversion cache. A run can produce a constant;
multiple runs fill the vector selection against the shared values.
A primitive vector borrows its buffer. A string view needs a pointer
in place of its offset and retains the backing bytes. FSST has no direct
vector arm here. Arrow export requests the declared Arrow field type
and disables buffer compaction. A plain target does not preserve an
internal dictionary as a DictionaryArray. Neither adapter promises
the host will cache every hash.
