// Glossary entries owned by execution.html. Each def <= 40 words.
SCANDAL_GLOSSARY.define("execution", {
  "morsel": { def: "A row window child of Plan::Concat—such as 16,384 Vortex rows on local NVMe—claimed dynamically by workers.", where: "execution.html#morsels", code: "Plan::Concat" },
  "worker": { def: "Per-partition sans-IO state machine owning a claimed cursor, ColumnCache, ConjunctEwma observer and local execution metrics.", where: "execution.html#morsels", code: "Worker" },
  "frontier": { def: "Shared work queue pairing LIFO leases at the front and FIFO scouts at the back with stealable Concat runs.", where: "execution.html#morsels", code: "Frontier" },
  "work-stealing": { def: "Idle workers claim unowned Concat runs or bisect the largest active run's remaining range in a single atomic CAS.", where: "execution.html#morsels", code: "Frontier::steal_run" },
  "cursor": { def: "Single AtomicU64 packing (current << 32) | end so sequential child claims and steal bisections execute wait-free.", where: "execution.html#morsels", code: "Cursor" },
  "lease-phase": { def: "Explicit state-machine resumption point for a paused lease: Filter, DictValues, DictCodes, DynamicFilter or Project.", where: "execution.html#late", code: "LeasePhase" },
  "late-materialization": { def: "Evaluating filter conjuncts one by one over shrinking RowSets before fetching or decoding projected payload columns.", where: "execution.html#late", code: "Worker::advance_filter_step" },
  "selection-mask": { def: "Boolean predicate output intersecting a lease's live RowSet; an empty intersection aborts remaining filter and projection reads.", where: "execution.html#late", code: "Mask" },
  "conjunct-ordering": { def: "Ordering unproved conjuncts per lease by their observed cost-per-row-eliminated EWMA, running the cheapest selective check first.", where: "execution.html#late", code: "ConjunctEwmaTable" },
  "column-cache": { def: "Per-lease cache keyed by (SlotId, RowSet) reusing already-decoded filter arrays when projected or referenced twice.", where: "execution.html#late", code: "ColumnCache" },
  "dict-pushdown": { def: "Evaluating predicates on a dictionary's distinct values first, skipping code reads entirely when zero values match.", where: "execution.html#late", code: "LeasePhase::DictValues" },
  "order-buffer": { def: "Bounded BTreeMap resequencing out-of-order completed morsels and empty skipped ranges under OrderMode::RowOrdered.", where: "execution.html#morsels", code: "OrderBuffer" },
  "flight": { def: "In-flight byte-range deduplication inside IoScheduler delivering one completed buffer to every worker awaiting the same segment.", where: "execution.html#late", code: "DemandEntry" },
  "offsets": { def: "Vortex list offset array bounding element slices for surviving parent rows in a single I/O round.", where: "execution.html#nested", code: "ListArray" },
  "rep-def-levels": { def: "Parquet Dremel repetition and definition levels decoded once per parent struct shell and shared across projected sibling leaves.", where: "execution.html#nested", code: "ShreddedPack" }
});
