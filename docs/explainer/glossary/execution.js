SCANDAL_GLOSSARY.define("execution", {
  "morsel": { def: "A terminal plan and the live physical rows a worker will decode. One morsel can produce zero or more batches.", where: "work.html#morsels", code: "Morsel" },
  "worker": { def: "A state machine the host drives to advance discovery, reads, computation and delivery within a run.", where: "hosts.html#pull", code: "Worker" },
  "frontier": { term: "shared work queue", def: "Unclaimed or shareable work visible to workers of the same run.", where: "work.html#frontier", code: "Frontier" },
  "work-stealing": { def: "Taking ready work or splitting an unclaimed region from a busy peer while preserving exclusive responsibility for each position.", where: "work.html#frontier", code: "Frontier::steal_run" },
  "late-materialization": { def: "Decoding filter columns before projected ones, one conjunct at a time, each only for rows earlier conjuncts left alive, then projecting only the final rows. On slow storage later columns may ride along with the first read.", where: "materialization.html#late", code: "MorselResumePoint::Filter" },
  "selection-mask": { def: "The boolean result of evaluating one conjunct over a morsel's live rows. Its set bits narrow the row set; an all-false mask ends the morsel.", where: "materialization.html#late", code: "Mask" },
  "conjunct-ordering": { term: "conjunct order", def: "Choosing among legally reorderable tests by comparing their cost with the work each can eliminate on surviving rows.", where: "predicates.html#conjunct-order", code: "ConjunctEwmaTable" },
  "run-ahead": { def: "The amount of replacement work prepared before the current work finishes. Grants and outstanding demand bound this window.", where: "execution.html#worker", code: "Worker::runahead_bytes" },
});
