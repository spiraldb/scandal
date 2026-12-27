# The owner's design

Every design and review is checked against this page first. A design may say what a line costs. It may not drop, weaken or replace one: that is a question for the owner.

| Requirement | In their words |
| --- | --- |
| Everything fetched or decoded has a key | "idempotency keys for byte ranges and decode work to allow for reuse" |
| Formats work out keys and scopes, the engine drops by scope | "I'm ok with formats working out the keys. And also scopes, so engine can drop cached values." |
| Formats are fully declarative | "you're still making sure this is fully declarative right"; "the entire point is for scandal to do that" (orchestration); "Format APIs should be very simple" |
| Explore just enough to feed I/O, I/O just enough to feed work | "we explore just enough to keep I/O fed, and I/O is just enough work so we never stall waiting for I/O, but not so far ahead that we do work we may have realised we didn't need" |
| Workers choose by queue lengths and drain speeds | "workers being adaptive to queue lengths and drain speeds"; "keep queue sizes small but always populated" |
| Scandal spawns no threads and owns no resources. It gives a host I/O requests, and each host chooses how to drive them. DataFusion: object_store or local Rust files. DuckDB: its own file system, driven by its async tasks, or by its workers when the table function is polled | "Scandal cannot spawn threads or resources. All host engines choose what to do."; "Hosts are given I/O requests to orchestrate. DataFusion should use object_store or local rust files, DuckDB must go through duckdbfs and duckdb should either integrate via async tasks, or otherwise just drive workers when the table function is polled." |
| Hosts poll for reads. Only when a host asks does Scandal drop what is no longer wanted, join neighbours, charge memory and hand over one read. No formed request waits in a queue | "having hosts poll for I/o means we can do coalescing and cancellation as late as possible. Vs an outbox queue of requests that can sit idle until the host pops from it." |
| Scandal controls concurrency: how many reads are outstanding, which, how large, and their memory. The host decides who performs them, and may state a limit | "But scandal should still control concurrency etc right" |
| Numbers such as how many threads read are found while running, never fixed or tuned to a machine | "It's important that thread [counts] like 5 or 6 reader threads are discovered adaptively and not hard coded or over optimized for this specific hardware or access pattern or benchmark" |
| Roles are steady, and I/O is one of them | "2 I/O workers, 1 frontier worker, 8 CPU workers for example [...] steady state like this to minimize work stealing and contention" |
| One lattice of evidence, weighted by return on cost | "Evidence lattice covering all forms of row selection / exclusion in a weighted cost model"; "nodes in the plan, possibly all nodes?, can contribute zero or more pieces of evidence that are cost ROI weighted and tighten the evidence lattice"; "could be used to reorder conjuncts, to use zone maps early, to ignore expensive indexes when there are very few rows remaining already" |
| A projection segment starts when the lattice covers it | "once a projection segment is fully covered in the lattice it is eligible to start work" |
| Bytes may be fetched ahead of a decision when reads are about to run dry; decoding waits | "Fetching ahead? Absolutely" |
| A dictionary column is a plan node | "Dictionary column should just be a Plan::Dict node [...] That's so common it's reasonable to special case in the plan." |
| Deletes are a plan node, and what they hold is a plan | "Why would the plan struct have deletes as a row set and not a plan? Should deletes not be their own plan variant anyway?" |
| Validity is a plan | "yes validity should be a plan" |
| Aggregates are always pushed down, so zones can answer | "always push down so that scandal gets maximum visibility in case we can later know we can short circuit via zone maps or other techniques" |
| Expressions are split along the plan and pushed into codes, values, offsets, elements | "Plan::dict and plan::list should be used to efficiently split up and push down expressions into codes, values, elements etc." |
| Hosts hand over output expressions, aggregates and unnest | "On output expressions yes! Of course engines should pass that in. See the Emit api from before. Same with aggregates. Same with unnest pushdown." |
| Explicit states, no futures in the core | "The state machines become too implicit and hide the different frontiers?" |
| Mistakes are impossible to write | "the API design and architecture itself prevents bugs" |
| Surprising results mean a wrong model | "probably indicative of underlying problems" |
| Common formats and queries first | "Can we focus on happy paths for now?" |
| No global lock; it must scale to very high core counts | "Instead of global lock, should each of our adaptive queues orient around work stealing model? Or at least lock-free queues? [...] A global lock surely won't scale to ultra high core counts" |
| Worker counts beyond the core count don't matter | "Don't care about [num] workers beyond the core count" |
| Regions are sized dynamically: start big, split the tails, at points the plan hints at | "Should this be dynamic? Start big and split the tails? Plans should hint at natural split points right? Like pages within parquet column chunk?"; "We could ask for splitting after the cheap decode even." |
| How work is divided is open again (Dec 26): splitting regions late has not worked, and the fixed units of the first engine had faults of their own. It is settled by a small experiment and by designs that attack each other | "Clearly this late splitting region thing isn't great. But iirc there were problems with scandal-next also."; "Figure out a good tight experiment you can run rather than full benches, then generate and prototype ideas with adversarial review" |
| No format changes; the default file comes first | "we cannot influence format changes with this work. So we can support both, but the default file is more important." |
| Concepts never overlap; the measure is that it is obvious to a format author what goes where | "fully declarative format API and a conceptually simple scandal core? Admittedly things will grow slightly more complex, but concepts should never overlap or duplicate. A good measure is that It should be easy for a format author to integrate with"; "Or rather, obvious for the format author not necessarily easy in that there may be lots of hooks and callbacks to understand." |
| Large regressions are fixed before new features. Then probes: explore whether probe pushdown and late materialization earn their place, and bring the probe uses over if they do | "I would fix the remaining large regressions you pointed out. Then explore whether the probe pushdown / late materialization optimizations from scandal are worth doing. If so we should port over probe use cases next." |
| Sorted merges are left out for now | "We can defer merge for now, in fact happy to remove this feature and come back to it later." |
