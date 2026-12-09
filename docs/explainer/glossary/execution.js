// Glossary entries owned by execution.html. Only the execution chapter edits this file.
// Each def: at most 40 words, plain text. "where" is the chapter section that defines the term.
SCANDAL_GLOSSARY.define("execution", {
  "lease": { def: "A claimed row range: one worker's exclusive unit of decode work, made of a plan node, the rows still live in it and each conjunct's proved-in rows.",
    where: "execution.html#morsels", code: "Lease" },
  "morsel": { def: "In other engines, a fixed count of rows handed to a thread. Here the unit of work is instead a piece of the plan, sized by the medium: large on object storage, small on a local drive.", where: "execution.html#morsels", code: "Plan::Concat" },
  "worker": { def: "The state one engine thread drives over a shared scan: the row ranges it is working on and the reads it has issued for them.", where: "interface.html#pull", code: "Worker" },
  "frontier": { term: "shared work queue", def: "The one queue of work every worker of a scan draws from: pieces of the plan not yet claimed, and leases waiting to be decoded. There is no coordinator.", where: "execution.html#frontier", code: "Frontier" },
  "work-stealing": { def: "Two moves. An idle worker first takes a lease a peer claimed ahead, but only once its bytes have arrived; failing that, it splits the largest stretch of unclaimed work and takes the upper half.", where: "execution.html#frontier", code: "Frontier::steal_run" },
  "late-materialization": { def: "Decoding filter columns before projected ones, one conjunct at a time, each only for rows earlier conjuncts left alive, then projecting only the final rows. On slow storage later columns may ride along with the first read.", where: "execution.html#late", code: "LeasePhase::Filter" },
  "selection-mask": { def: "The boolean result of evaluating one conjunct over a lease's live rows. Its set bits narrow the row set; an all-false mask ends the lease.", where: "execution.html#late", code: "Mask" },
  "conjunct-ordering": { term: "learned conjunct order", def: "The order a lease evaluates its conjuncts, learned from a running score shared by all workers: conjuncts that eliminate more rows run first.", where: "execution.html#conjunct-order", code: "ConjunctEwmaTable" },
  "run-ahead": { def: "The bytes a worker keeps requested ahead of decoding, capped by a fair share of the scan's memory. Stalls on I/O grow it, a decode backlog shrinks it, and a row LIMIT starts it at zero.", where: "execution.html#worker", code: "Worker::runahead_bytes" },
});
