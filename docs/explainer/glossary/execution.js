// Glossary entries owned by execution.html. Only the execution chapter edits this file.
// Each def: at most 40 words, plain text. "where" is the chapter section that defines the term.
SCANDAL_GLOSSARY.define("execution", {
  "lease": { def: "A claimed row range: one worker's exclusive unit of decode work, made of a plan node, the rows still live in it and each conjunct's proved-in rows.",
    where: "execution.html#morsels", code: "Lease" },
  "morsel": { def: "A piece of the plan that one worker claims, sized by the medium: large on object storage so its reads merge, small on a local drive so decoding spreads over every core.", where: "execution.html#morsels", code: "Plan::Concat" },
  "worker": { def: "The state one thread drives over a shared scan: the leases it has in progress and the reads it has issued for them. Each engine partition or thread owns one worker.", where: "execution.html#morsels", code: "Worker" },
  "frontier": { term: "shared work queue", def: "The one queue of work every worker of a scan draws from: pieces of the plan not yet claimed, and leases waiting to be decoded. There is no coordinator.", where: "execution.html#frontier", code: "Frontier" },
  "work-stealing": { def: "Two moves. An idle worker first takes a lease a peer claimed ahead, but only once its bytes have arrived; failing that, it splits the largest stretch of unclaimed work and takes the upper half.", where: "execution.html#frontier", code: "Frontier::steal_run" },
  "late-materialization": { def: "Decoding filter columns before projected ones, one conjunct at a time, each only for rows earlier conjuncts left alive, then projecting only the final rows. On slow storage later columns may ride along with the first read.", where: "execution.html#late", code: "LeasePhase::Filter" },
  "selection-mask": { def: "The boolean result of evaluating one conjunct over a lease's live rows. Its set bits narrow the row set; an all-false mask ends the lease.", where: "execution.html#late", code: "Mask" },
  "conjunct-ordering": { def: "The order a lease evaluates its conjuncts, learned from a running score shared by all workers: conjuncts that eliminate more rows run first. An unseen conjunct is scored as eliminating half its rows.", where: "execution.html#conjunct-order", code: "ConjunctEwmaTable" },
  "column-cache": { def: "Per-lease store of decoded columns, so a column used by two conjuncts, or by a conjunct and the projection, is decoded once.", where: "execution.html#late", code: "ColumnCache" },
  "dict-pushdown": { def: "Evaluating a predicate on a dictionary's values before reading its codes, with the verdict cached for the scan. No matching value ends the lease without reading codes; otherwise the codes become a row mask.", where: "vortex.html#dict", code: "LeasePhase::DictValues" },
  "flight": { def: "A read that is wanted or in progress, shared by every worker that asks for the same byte range: one completion serves all of them.", where: "io.html#intents", code: "DemandEntry" },
  "run-ahead": { def: "The bytes a worker keeps requested ahead of decoding, capped by a fair share of the scan's memory. Stalls on I/O grow it, a decode backlog shrinks it, and a row LIMIT starts it at zero.", where: "execution.html#worker", code: "Worker::runahead_bytes" },
  "compute-unit": { def: "A decode, filter or projection step whose bytes are already in memory, handed to the host to run on any thread.", where: "interface.html#pull", code: "Step::Compute" },
});
