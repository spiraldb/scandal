# Shared file values

A DataFusion host passes a store to `open_with_store` or `open_in_with_store`.
DuckDB owns one per registration. Keep a store within one namespace and
access policy. In particular Lance paths are relative to a dataset. A listed
table without a host store uses one for the execution. No background work.

Counting reuse roles, six became five. Store and Recipe stay. Pin, its
Version trait, Binding and Run went away. Id distinguishes local cells from
physical cells in the weak slot map. Parsed splits the file from its binding.
Derived connects a lazy zone conversion to a slot on that file. DuckDB's
PlanCache, footer credit transfers, private zone caches on Bound and NextTable,
and the directory's pin on each discovered delete page are gone.

* A key uses the scope's Object, range, result and parser types, and a physical
  part when necessary. Numbers route discovery and disappear from the key.
  Both local timestamps must be a second old. DataFusion now checks validators
  like DuckDB, which already rejected weak ETags. Empty revisions only share
  live work. Iceberg and Lance rely on immutable file names.
* Parquet and Lance retain parsed metadata. Vortex's lazy layout **and** its
  lazy struct type keep the deserializing session. Its entry resolves the
  postscript and keeps the schema and layout FlatBuffers. A bind recreates the
  lazy views. The session lifetime test failed with either view cached.
  Plans, mappings, widening, projected types and delete checks belong to each
  bind. Zone tables live on the physical file, filled on demand.
* A scope retains a sibling's slot while it uses it. Empty slots retry the
  store before inputs and before parsing. The store contains completed values
  only. File scopes keep local keys. Only shared misses use the root range
  registry. No slot, store or host billing lock nests inside another of these
  during publication. Retired values drop after unlock.
* Store and execution maps use worker-count partitions. GreedyDual ranks
  frequency times remake nanoseconds per byte above the eviction floor.
  One physical trip is split among its ranges. Inline children contribute
  their work, independent keys have their own cost. A sorted victim index
  allows checking all required victims before changing the floor. Under a
  deliberately blocked shard, the 16-worker test completed 9,370 of 10,000
  hits on other shards. Same-shard hits can still serialize.
* Memory is soft. A shard may reject a large value. Weights omit later zone
  growth and allocation overhead. Active references can outlive eviction.
  The directory still holds the delete layout while readers need it.

## Checks

Fresh bindings covered reordered and repeated files, replacement, restored
mtime, truncation, two Lance versions with changed nullability and two
Iceberg snapshots with a widened column and different deletes. Loom covered
two makers, a sibling retiring early, and insertion racing with release.
The gather generator ran 2,000 seeds with and without deletes.

| Repeated operation | Cold | Repeat |
|---|---:|---:|
| Parquet sparse row | index and page | page |
| Parquet page zones | both index ranges | 0 bytes |
| Absent key | one Bloom read | 0 reads |
| Sparse dictionary row | 3 reads, 70,992 bytes | 1 read, 62,624 bytes |
| Iceberg position deletes | 2 reads | 0 reads |
| Puffin or Lance bitmap | 1 read | 0 reads |

A dictionary embedded in an unsplit chunk saved no bytes. Only separately
addressable dictionary pages enter the store. The stored value is the
uncompressed physical page. Array construction and casts run after lookup.
