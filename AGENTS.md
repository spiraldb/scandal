# AGENTS.md — `vortex-scandal` Engineering Standards

1. **Concrete plans and plain Rust traits**:
   - A plan is a concrete tree (`Plan`, `ColumnPlan`). Use normal Rust traits where polymorphism is needed: `FileFormat`, `TableFormat` and `Table` in `crates/scandal/src/format.rs`, `Codec` in `crates/scandal/src/plan.rs`.
   - **Zero manual VTables** — use standard Rust traits cleanly.
2. **Idiomatic, Discoverable Rust**:
   - Aim for canonical, high-quality, idiomatic Rust on par with `parquet-rs` and DataFusion.
   - Prefer methods on types or extension traits with blanket impls over naked free functions so APIs are easy to discover and navigate.
   - Don't shy away from borrowed lifetimes where zero-copy or avoiding `Arc` refcount churn matters on hot paths; everywhere else, prioritize clarity, readability, and easy navigation over cleverness.
   - Use state-machine `enum`s naturally where phases benefit from exhaustive matching, not as forced ceremony.
3. **Sans-IO execution core**:
   - Whatever needs bytes returns a value that is ready or names what is missing (`Cell`, `Lookup`). Planning, scheduling and decoding hold no futures. The only async code drives a host's own calls when it opens a table.
   - Keep syscalls, blocking locks across waits, runtime spawns and clock reads out of the engine. Hosts pass timestamps as explicit `u64` nanoseconds. See `crates/scandal-datafusion/src/host.rs` for an example.
   - Hosts supply the allocator for value buffers through the session (`MemorySessionExt::with_allocator`). Allocate every buffer that can reach a host with `ctx.allocator()`, so the host's memory policy and accounting cover it. Private scratch may use the process allocator.
4. **Isolated pure `kernel/` modules**:
   - Row sets, searches, grouping, estimation and similar algorithms sit in synchronous zero-I/O code in `crates/scandal/src/kernel/` and `crates/scandal-core/src/row_set/`, for direct differential testing and benchmarking.
5. **High-Signal Testing Only**:
   - Ban trivial getter tests, mock tautologies, and duplicate happy-path cases.
   - Invest in differential property tests on `kernel/` against brute-force oracles across skewed selectivities (`0%`, `0.1%`, `50%`, `99.9%`, `100%`), simulated scans with injected faults, and Loom models for concurrency changes. See the Loom job in `.github/workflows/ci.yml` for target-scoped flags and log verification.
   - Before reporting a change to planning, scheduling, reading or decoding as clean, run the `generated` and `generated_cases` tests with `SCANDAL_CASE_COUNT=2000` (see `docs/extend/testing.md`) and add any failure as a regression test.
6. **File Hygiene**:
   - Keep files focused (~150–400 LOC), module-level `use` imports only, and promote `foo.rs` to `foo/mod.rs` + `foo/tests.rs` as tests grow.
7. **Declarative format lowering**
   - Dependencies point inwards. The engine knows no formats, format crates know only the engine, and host adapters know neither formats nor tables: they open anything through the `FileFormat` and `TableFormat` traits. Only extensions, benchmarks, examples and tests combine them.
   - Hosts pass one explicit, validated list of file readers to table formats. Keep native storage identifiers separate from Iceberg field IDs. Concatenate same-schema plans to combine sources. Scandal reads only. Keep writes, compaction and key merges outside it.
   - Formats describe physical structure, dependencies, available evidence, legal boundaries and decoding capabilities. Scandal decides which optional work to perform, when to perform it and how much to run concurrently. Hosts supply resources and drive progress. Keeping metadata across scans must never imply fetching optional metadata.
   - A format exposes each natural layout it has, coarse to fine, as refinements, and a refinement can have its own. It never groups, sizes or picks a level for speed. The engine alone decides whether to split and how far. A slowdown caused by a finer refinement is an engine defect.
   - For listing estimates, open only the first and last files together through the shared store. Use catalog facts when available. A sample or dictionary estimate can guide planning but can never prove a result.
   - A Vortex array captures a physical encoding. A format's encoded pages are arrays of its own, one array type per kind of page, which keep the bytes as stored and switch on the page's encoding inside their kernels. A kernel on such a page stays only if it makes a real query faster. Converting a page to an existing Vortex array does as little work as possible.
   - Executing an array does one step and returns the next encoding: a compressed page becomes an encoded page of the same type and length, and only that becomes canonical. Dictionary pages are pages too. Every stage gives a kernel the chance to finish before the next one runs. No consumer, whether filter, Top-N, aggregate or exporter, asks for canonical values before the kernels had that chance. A direct path that writes a whole page into the output stays where it saves an allocation and a copy.
   - A format holds no buffer pool and never asks which allocator it was given. Decompressed pages, codes and values all come from the session's allocator, so any of them can be borrowed. Reusing memory is the host's business: it installs an allocator that pools, and Scandal offers one to wrap around the host's own.
   - A format answers for its statistics. Wrong statistics give wrong results, and the engine needs no defence against them.
   - For every read or scheduling decision, ask whether another operation could eliminate it or Scandal could schedule it independently. Expose those dependencies to the planner. Keep snapshot, coordinate and decoding prerequisites explicit.
   - Recover eager performance through scheduling, coalescing and caching. Remove superseded paths. Require independent architectural review, correctness tests and paired measurements of physical work and performance. Document measured justification for exceptions.
8. **What the engine owns and what a host owns**
   - Hosts supply CPU, perform the I/O they are asked for, lower expressions, export batches and push down everything they can. Scandal makes every decision, the same way for all hosts. An adapter holds no price, threshold or strategy. Where a host's planner doesn't push something down, add an optimizer rule that recognizes the shape and hands it over whole.
   - Match every parent expression in each host adapter. Explicitly push down every subtree Vortex can evaluate with the host’s semantics, including children of unsupported parents. Test which expressions reach execution.
   - Every adapter uses every Scandal feature and every host hook it can: pushdowns, runtime filters, order, statistics, cardinality, late reads by position, encoded output, memory accounting, caches, cancellation and metrics. A gap is a defect to fix, or a stated host limit in `docs/engines/` with the hook that is missing. A new engine feature is finished when every adapter that can use it does. Never silently discard a requested capability at an adapter boundary. Test that accepted requests reach execution, including through the C API.
   - The C API is the Rust API spelled in C. It carries the whole request to the engine: Vortex expressions, `Emit`, `Wanted` and dynamic predicates. A function for one shape of query, or one that hands engine work such as code counts to the host, is a design error. If C needs to say something that Rust cannot, extend Rust first. Exporters are specific to the vectors of one host, so they are separate crates with their own headers.
   - Where a host lacks a hook, its adapter may work around that inside the adapter, private host interfaces included. Check the exact version, fall back to correct plain scans on any other, measure what it earns and name the missing hook in `docs/engines/`.
   - Scandal spawns no threads, tasks or runtimes, helper crates included. Hosts pull reads when they can start one, so joining and dropping reads happens as late as possible. Scandal still decides how many reads are outstanding, which, and how large.
   - A filter pushed into Scandal belongs to Scandal alone: it evaluates it, estimates the surviving rows and distinct keys, and reports those with true bounds. The host neither sees the filter again nor adds its own guess, so no estimate is a mixture. Label a figure as measured or inferred. A plan may differ from the one the host's own reader gets only because our figure is closer to the truth. Any other difference is a defect of our estimate, to be repaired there.
   - Float comparison, pruning, min/max and sums follow the host's float order. Tests draw the order per case.
   - No global lock. Workers keep steady roles, guided by queue lengths and drain speeds.
   - **No tuned numbers.** Thread counts, sizes and factors are found while running. A constant may only be a definition, a limit stated by the host, or a first guess that measurement soon replaces. The result must hold with that guess ten times too small or too large. Never fit code to one machine, benchmark or query.
   - Memory limits are soft for now. Avoid deadlock and careless waste, but build nothing just to make a limit exact.
9. **Simplicity and correctness by design**
   - Count concepts, states and special cases, not lines. Prefer the change that removes one. Consolidate what is the same, and expose a difference only where a format or host needs it.
   - When a subsystem keeps gaining rules, don't trim them one by one. Look for one model from which they follow, and judge it by how many mechanisms it explains or makes unnecessary. A fix for a single slow query that adds a rule is a sign the model is missing something.
   - When bugs of one family recur, stop patching. Change the ownership or the API so the mistake can't be written.
   - A surprising result means the model is wrong somewhere. Find the false assumption before changing code.
   - Common formats and queries come first. Damaged files, exotic types and upstream changes come later. Judge a feature by the workloads that need it, including index lookups and shuffled training reads, not only by TPC-H and ClickBench.
   - Documentation describes the current state only: no history, renames or comparisons with earlier versions.
   - Each section of the documentation has its own voice, and only the home page argues for ScanDAL. Engine pages tell a user what happens and when. Tutorials build one thing in steps. Reference pages are complete and dry. The pages on how it works read like a short systems paper (CIDR is the model): connected prose in "we" for an engineer who builds databases. State each design decision together with its rationale and its consequence. Where a decision has a cost model, name the quantities, give the formula and evaluate it once in a table. Don't narrate a path to the answer, stage alternatives to knock down, or reduce the argument to bullets. Limitations are candid prose. Leave out special cases that don't change the argument, and name internal types only when the reader calls them. Headings name the concept. Explain a term in context where a page first uses it, since readers arrive from a search, and keep one word for one thing: the *host* is the program that ScanDAL runs inside, and *the DuckDB adapter* is the code that connects the two. Each fact lives on one page, checked against the code.
   - Blog posts, announcements and their drafts or notes don't belong in the repository. Keep them outside the checkout.
10. **Measure the hot path, not the suite**
    - Count first: reads, bytes, rows, evaluations, allocations. That often settles the question without timing.
    - Then compare two builds on the smallest real work that contains the changed path with `benchmarks/ab.py`. It alternates both on the same cores, so the CPU ratio is good to about 1–2% on a busy machine. Take the path from a profile.
    - Then run one real query that contains it, to see that the gain arrives. Stop when the answer is clear. Treat differences under about 3% as none.
    - Never wait for a quiet machine, and don't sweep queries, formats, hosts and worker counts to look for problems. The full comparison runs once, on the merged branch, with repeats only where the difference is over 10%.
    - Measure from one worker up to the core count, never beyond it.
    - Published numbers use scale factor 10 or larger for TPC-H and TPC-DS, and all 100 million rows for ClickBench, on local disks and on object storage alike. Smaller data is for development only: there fixed costs and single round trips decide, not scanning. Say when object storage was simulated. Tables have several files each, as real ones do: one file per table hides what the planner and the pushdowns lose when footers are still unread.
    - In prose the name is ScanDAL, the scanning data access layer. Crates, functions, commands and the repository keep the lowercase `scandal`.
    - Judge remote storage by reads, bytes and the number of waits in sequence.
11. **Working with several agents**
    - The orchestrator decides, checks claims against code and data, and integrates. Before accepting a design, compare it line by line with `docs/REQUIREMENTS.md`. Departing from it is a question for the owner.
    - Give each task to the agent that suits it: reading and review to one that needs no cores, small bounded changes to a cheap one, scheduling, memory and pricing to the strongest. Cores are the scarce resource, so limit how many jobs build at once.
    - Work collects on one long-lived feature branch, which finished changes join after their checks. It reaches `develop` as a whole through a pull request that the owner approves, not as a series of small ones.
    - A brief states the goal, what must stay right and when to stop. It asks for no measurement matrices. Agents commit the first working state early and run targeted tests plus the one generator that covers the change.
    - One independent review per risky change, at its first working commit. Full suites, clippy and the query comparison run once, on the merged branch.
    - When a design keeps needing repairs, set up a small experiment with the known failing cases, get independent proposals and let them attack each other. A request to explore an idea means reading and design, not a prototype.
    - Check regularly where agents spend their time. Remove queues and waits before adding agents.
    - Report often and briefly, good and bad news alike. Say what was run, what wasn't and what doesn't work.
12. **Keeping this file current**
    - When the owner gives guidance that should last, the orchestrator adds it here in the same piece of work, as a short rule in its own words. Replace a rule that has changed instead of adding a second one. Leave out anything private: accounts, usage limits, machine paths and quotes.
