// Glossary entries owned by interface.html. Only the interface chapter edits this file.
// Each def: at most 40 words, plain text. "where" is the chapter section that defines the term.
SCANDAL_GLOSSARY.define("interface", {
  "conjunct": { def: "One term of a filter's top-level AND. Each carries an evaluator over decoded rows and two tests over zone statistics, so it can be pruned, proved, ordered and skipped on its own. A runtime filter is a conjunct that changes.",
    where: "interface.html#request", code: "CompiledConjunct" },
  "emit": { def: "The part of a request that says what comes back for the surviving rows: the rows themselves, aggregates, one row per group, or one row per list element.",
    where: "interface.html#request", code: "Emit::{Project, Aggregate, GroupBy, Unnest}" },
  "plan": { def: "The tree a format lowers its metadata into: ten node kinds that say where rows, fields, zone statistics, dictionaries, lists and deletes live. The core walks it; it holds no data.",
    where: "interface.html#plan", code: "enum Plan" },
  "lowering": { def: "Describing a format's own metadata (a Vortex layout tree, a Parquet footer) as a plan. Lowering reads metadata only and runs before any data is fetched.",
    where: "interface.html#plan", code: "" },
  "leaf": { def: "A plan node that owns bytes: given a set of rows it lists the byte ranges it needs, and given those bytes it decodes an array. It never fetches, so reads from many leaves can be merged.",
    where: "interface.html#traits", code: "LeafNode" },
  "wrapper-node": { def: "A plan node that adds information to a child without changing where its rows live: Indexed attaches zone statistics, Deleted attaches a set of removed rows.",
    where: "interface.html#plan", code: "Plan::Indexed, Plan::Deleted" },
  "compute-work": { def: "A unit of pure CPU work a worker hands to its host: decode a range, evaluate a conjunct, filter a dictionary. It holds its own buffers and does no I/O, so the host can run it on any thread.",
    where: "interface.html#pull", code: "Step::Compute(ComputeWork)" },
  "blocked": { def: "The answer a worker gives when everything left is waiting for bytes or memory. The host registers a wake-up and does other work; the worker never sleeps, spawns or blocks a thread.",
    where: "interface.html#pull", code: "Step::Blocked" },
  "host-adapter": { def: "The code that binds ScanDAL to one query engine: it translates the engine's expressions into a request, opens files into plans, drives workers and hands arrays to the engine in its own vector format.",
    where: "interface.html#pull", code: "" }
});
