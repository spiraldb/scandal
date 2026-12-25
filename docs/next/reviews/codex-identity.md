**Build keyless cells. Leave `Children` stateless.** The simpler solution is to visit each child once and share the visit when work splits. That gives the engine control of both identity and lifetime. A weak cache of plans solves only part of the problem.

I read `8252a028`, the sibling DuckDB and Lance readers, and the missing decisions and primitives reviews in `/mnt/nvme/sn/dispatch`. No edits, builds or tests. Below, core paths are relative to `crates/scandal-next/src`, reader paths to their respective `src` directories.

## 1. Where it breaks

**Verified by reading**

- Two visits to the same `Arc<Plan>` can create separate `Holds`, separate cell slots and separate leaf slots. Refinement is shared only through a shared slot (`evidence.rs:138–140`, `holds.rs:20–26`, `resolve.rs:142–164`).
- Parquet constructs chunks independently for zones, dictionary evidence and field descent (`parquet/file.rs:55–65`). DuckDB constructs its field separately for zones and descent (`duckdb/file.rs:52–60`). Neither evidence factory goes through `Children::get`.
- Evidence costing itself constructs and discards children (`evidence.rs:208–218`).
- The registry joins queued requests. It has no lookup for an existing flight or delivered bytes (`reads.rs:1–2,170–188,216–230,251–300`).

**Consequences I infer**

A dictionary can be read for evidence, then read again for decoding. An offset index or DuckDB segment directory can be parsed twice. A weak child entry can expire between those operations even if a task still holds the derived value.

A sparse weak map grows with every visited index unless cleaned. A dense array costs a million entries immediately. Weak pointers also retain the allocation. A single parent mutex serializes unrelated lookups on 64 workers. I have no timing for that contention.

There is already a concrete cycle in Lance. `File.fields` owns the field plan, whose refinement closure captures `Arc<File>` (`lance/file.rs:72–73,175–192`). Delete that table.

**Recommendation**

Split at child boundaries. Where a split crosses an opened node, clone its visit, refinement decision and crossing leaf slot. Defer a split through an unopened complex child. The sibling implementation already demonstrates this approach (`/mnt/nvme/scandal-next/docs/next/rounds/explore.md:17–23`).

Keep one lazily constructed field visit per relevant field in the struct cursor. Gather its evidence alongside sibling evidence before descending. This preserves multi-column proofs (`condition.rs:164–199`). Cost and execute from the same descriptions.

Apply completed evidence independently. Today's all-offers barrier can stall a prune behind unrelated reads (`evidence.rs:173–183`). Keep output coarse until filtering, as D23 requires.

## 2. Where each value belongs

| Reader | Declaration and lifetime |
|---|---|
| Parquet | File opening and ready group zones at file root. Dictionary, dictionary `Values`, offset index, page zones and refinement at column chunk. Clone the dictionary into pages. A dictionary discovered during refinement belongs to the refined concat. Replace both dictionary `holding` sites with one declaration where first discovered (`footer.rs:58–88`, `file.rs:42–65,79–82`, `chunk.rs:115–175`, `pages.rs:20–61`, `stats.rs:142–154`). |
| Vortex | Opening and ready file zones at root. Each zoned layout owns its table. Each dictionary layout owns its values, shared by evidence and code leaves. Existing `holding` is correctly placed (`file.rs:49–63,79–103`, `column.rs:48–60,89–96`, `flat.rs:41–75`). |
| DuckDB | Selected table owns opening. Row group owns deletes. Field owns segments shared by zones and refinement. Column concat owns locally reused data/validity blocks. Segment owns overflow refinement. Metadata, cross-column data and overflow blocks with unknown users need physical reuse by span (`table.rs:32–73,106–178`, `file.rs:34–60,67–93`, `column.rs:65–91`, `overflow.rs:36–47,69–102`). |
| Lance | Already keyless. File owns footer, field owns metadata refinement, page owns mini-block index, dictionary, refinement, variable-width zip index and constant evidence. Explicitly hold dictionaries across refined runs even when evidence is skipped. Delete field and page memo tables (`file.rs:144–192`, `page.rs:34–46`, `mini_block.rs:174–218`, `full_zip.rs:130–157`, `constant.rs:94–119`). |

`Holds` is engine-only. Reduce it to ancestor handles for explicit declarations. Bind private dependencies to their immediate consumer. Release column handles after decoding (`batch.rs:285–296`).

## 3. The ten findings

Numbering follows `/mnt/nvme/sn/codex/review-keys.out.md:9–69`.

**1–4 disappear by construction** with opaque allocation identity. DuckDB pointer packing and table hashing, Vortex first-segment identity and Parquet index-offset identity all disappear.

**5–10 need separate fixes.**

5. Validate initial and continuation overflow IDs against the segment before requesting bytes.
6. Delete transitive `stay=true` (`resolve.rs:388–394`).
7. Keep memory credit with aliased buffers, including overflow blocks and exported arrays. Charge each backing allocation once.
8. Promote speculative value dependencies by allocation identity too, or delete leaf speculation.
9. Publish failure to existing waiters and remove the failed slot from lookup before a later required use.
10. Reject dependency back edges and release offending dependencies. Freshly manufactured recursive cells can also evade pointer-cycle detection (`resolve.rs:246–255,418–424`).

## 4. DuckDB chain

**Yes, with one qualification.** The opening operation owns `Entry` and successive `Part` cells before any plan exists. Each part supplies the next cell and cursor. No general parser continuation is needed (`/mnt/nvme/scandal-next/crates/scandal-next-duckdb/src/table.rs:40–62`, `directory.rs:19–35,48–75`).

Preserve optional byte hints. The chain report measured 31 to 6 dependent trips at unchanged bytes (`rounds/chain.md:11–17,35–44`). A predecessor's speculative bytes must survive its completion for its successor. Today's `settle` releases them (`resolve.rs:263–269`).

Extend physical lookup to containing flights and successful buffers. Reclaim unused buffers under ordinary memory pressure. Delete `SHARED_PART`. File-wide strong ownership of every block would recreate DuckDB's 714 MB peak (`BOARD.md:715–719`).

## 5. Final API

```rust
impl<T: Send + Sync + 'static> Cell<T> {
    pub fn new(inputs: Vec<Need>, parse: impl Fn(&Inputs)
        -> VortexResult<Step<T>> + Send + Sync + 'static) -> Self;
    pub fn ready(value: T) -> Self;
}

impl Plan {
    pub fn holding<T: Send + Sync + 'static>(
        self, cell: &Cell<T>) -> Self;
}

impl Children {
    pub fn get(&self, i: usize) -> VortexResult<Arc<Plan>>;
}
```

Keep `Step::More` and the chain's `Cell::with_likely` constructor. Compare erased cells with `Arc::ptr_eq`. Keep scan state outside cells.

Defer cross-scan derived caching. Revision plus child indexes still collides across table selections, multiple same-typed evidence declarations and refinement levels. Cache revision-checked bytes first.

**Estimate**, excluding tests and the chain port, approximately 240 lines removed and 130 added for identity, ownership and reader changes. Allow another 120–200 lines for physical reuse and failure handling. The latter is the part I would measure separately.