# Raw projection costs

Base 717810b0e. DuckDB already has a vector cursor. The scheduler was
also cutting the projection into vectors. Each cut rebuilt the inputs,
evaluated the projection, charged and enqueued a batch and constructed
a fresh set of exporters. Even an identity projection paid that cost.
At 100M rows that is at least 48,827 handoffs. It also made the scan
convert large run-end pages to expanded dictionary indices before
the exporter could see the runs.

Let the exporter drain each projection. Keep short handoffs for limits,
Top N and non-projection output. The scheduler can still divide work among
workers. DataFusion keeps the session batch size. Removing it cost
1.34× on RegionID with identical reads (4 calls, 326764 bytes).
Vec<u64>::extend_with rose to 17% of samples. Cast and XOR also
consumed a larger share. The experiment was reverted.

The Vortex reader and this adapter both use a reusable DuckDB dictionary
and selection vectors. Here the values array identity and presence of
a null slot key the conversion cache. A run can produce a constant.
Multiple runs fill the vector selection against the shared values.
A primitive vector borrows its buffer. A string view needs a pointer
in place of its offset and retains the backing bytes. FSST has no direct
vector arm here. Arrow export requests the declared Arrow field type
and disables buffer compaction. A plain target does not preserve an
internal dictionary as a DictionaryArray. Neither adapter promises
the host will cache every hash.

## Single file, one worker

On hits_0.vortex use
`select count(*), bit_xor(cast("RegionID" as bigint)) from hits`.
Run the example with this SQL substituted for query 32, e.g.
`python3 /mnt/nvme/sn/ab.py -- env MODES=read SCANDAL_ANSWER=a A/duckdb_native_suites vortex 1 70 "$stem" 32 -- env MODES=cursor SCANDAL_ANSWER=b B/duckdb_native_suites vortex 1 70 "$stem" 32`
where stem ends in hits_0 without the extension.

* Draining the projection cost 0.68× base CPU for the same 3 reads,
  261228 bytes and 1M rows. Both readers spent 11–13% of samples
  widening and checking dictionary codes. Reducing the maximum at
  source width with a separate negative check cost 0.90× again.
  The result was 0.90× the unchanged read arm. Both arms in this
  harness share exporter code, so the comparison pins read to the
  build before the dictionary change. With both arms on the final
  build the ratio was 1.02× (1.00–1.09).
* IsRefresh took 1.06× read (1.04–1.15). Both profiles showed the
  same flat bit unpack and host cast, with allocation and free around
  17% each way. No separate vector path justified.
* On hits_0.parquet, ResolutionWidth is Snappy PLAIN INT32. Narrowing
  to 16 bits with one range reduction cut conversion samples from
  8.4% to 3.6% and CPU to 0.95×. RegionID needs no narrowing (1.00×).
  Snappy still dominated page work. DuckDB uses a branchless decoder.
* One eight-worker pair against 717810b0e gave 0.79× CPU on Parquet
  T9 and 0.97× on Vortex C29 (no clear change). Both matched the
  stored hashes. These are whole-query CPU ratios including the host.
