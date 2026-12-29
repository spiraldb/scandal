# Goal prompt for ScanDAL

Make ScanDAL the fastest reader for each supported columnar format while shrinking the production code and the number of concepts a contributor has to understand. Preserve correctness, bounded resource use and a sans-IO execution core.

Start from the actual work a query requires. For each read, decode, allocation and synchronization point, ask what could eliminate it, what depends on it, and what can run independently. Optimize the common path without maintaining parallel implementations of the same operation.

## Keep ownership clear

- Formats declare physical layout, ranges, dependencies, available evidence, legal cuts and decoding capabilities. They parse and decode their bytes. They expose what becomes possible after each prerequisite is satisfied.
- ScanDAL owns execution policy, even for a capability that only one format currently exposes. It resolves schema mappings once, intersects evidence with live rows and projected fields, chooses optional work, and controls speculation, concurrency, coalescing, morsel size and cache budgets. Retaining metadata must never cause optional reads.
- Hosts translate plans for pushdown, provide storage, memory and execution resources, integrate threading and wakeups, and convert results. They supply snapshot identity and validators. Keep planning and cache policy out of host adapters.
- Keep the concrete Plan enum and ordinary Rust traits. Put pure algorithms in kernel modules. Prefer one authoritative representation of each fact. Delete superseded paths, redundant adapters and duplicate state machines. Introduce abstractions only when they remove complexity or enforce an important invariant.

## Demonstrate progress

Report production code separately from tests, generated code and benchmarks. Count code across crate boundaries. Explain any net growth and which concepts disappeared. Preserve high-signal tests, including differential and fault cases.

Compare against the starting commit on identical inputs and hardware. Check results and measure physical work alongside elapsed time, including bytes, requests, dependent read waves, memory and CPU where relevant. Cover local and high-latency storage, cold and warm caches, narrow and wide projections, selective predicates and many-file scans. Compare with the strongest relevant native readers before claiming a performance lead. Investigate regressions individually.

Obtain independent architectural review. Document remaining exceptions, their measured benefit and what would let us remove them.
