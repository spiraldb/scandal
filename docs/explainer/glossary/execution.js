SCANDAL_GLOSSARY.define("execution", {
  "lease": { def: "A worker’s claim on a region and its remaining work. Transferring a lease also transfers responsibility for completing it.",
    where: "work.html#morsels", code: "Lease" },
  "morsel": { def: "A bounded piece of work, such as filtering one block. Its size can reflect the storage granularity and available capacity.", where: "work.html#morsels", code: "Layout::RowSequence" },
  "worker": { def: "A state machine the host drives to advance discovery, reads, computation and delivery within a run.", where: "hosts.html#pull", code: "Worker" },
  "frontier": { term: "shared work queue", def: "Unclaimed or shareable work visible to workers of the same run.", where: "work.html#frontier", code: "Frontier" },
  "work-stealing": { def: "Taking ready work or splitting an unclaimed region from a busy peer while preserving exclusive responsibility for each position.", where: "work.html#frontier", code: "Frontier::steal_run" },
  "late-materialization": { def: "Decoding filter columns before projected ones, one conjunct at a time, each only for rows earlier conjuncts left alive, then projecting only the final rows. On slow storage later columns may ride along with the first read.", where: "materialization.html#late", code: "LeasePhase::Filter" },
  "selection-mask": { def: "The boolean result of evaluating one conjunct over a lease's live rows. Its set bits narrow the row set; an all-false mask ends the lease.", where: "materialization.html#late", code: "Mask" },
  "conjunct-ordering": { term: "conjunct order", def: "Choosing among legally reorderable tests by comparing their cost with the work each can eliminate on surviving rows.", where: "predicates.html#conjunct-order", code: "ConjunctEwmaTable" },
  "run-ahead": { def: "The amount of replacement work prepared before the current work finishes. Grants and outstanding demand bound this window.", where: "execution.html#worker", code: "Worker::runahead_bytes" },
});
