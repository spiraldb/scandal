// Glossary entries owned by io.html. Each def <= 40 words.
SCANDAL_GLOSSARY.define("io", {
  "sans-io": { def: "Execution core making zero syscalls, spawns or timer reads; workers emit IoRequests and resume when buffers arrive.", where: "io.html#sans-io", code: "Worker::step" },
  "progress": { def: "Return value of one non-blocking driver step: Batch(ArrayRef), Yield, Blocked(Waiter) or Done.", where: "io.html#sans-io", code: "Progress" },
  "blocked": { def: "Step outcome carrying a lock-free Waiter token on which the host registers an async Waker.", where: "io.html#sans-io", code: "Progress::Blocked" },
  "io-intent": { def: "Scheduling intent attached to a byte range: Fetch (Pioneer or Demand), Prefetch or zero-read Announce.", where: "io.html#coalesce", code: "IoIntent" },
  "announce": { def: "Registering future filter and projection byte ranges up front so nearby Demand reads coalesce across them into single GETs.", where: "io.html#coalesce", code: "IoIntent::Announce" },
  "physical-read": { def: "Coalesced contiguous byte range of one ObjectId dispatched as a single pread or object-store range GET.", where: "io.html#coalesce", code: "PhysicalRead" },
  "coalescing": { def: "Bidirectional merge of nearby wanted ranges within max gap distance (1 MiB on S3) up to max read size (16 MiB).", where: "io.html#coalesce", code: "form_coalesced_range" },
  "gap": { def: "Unwanted intervening bytes bridged inside a PhysicalRead when cheaper than paying an extra storage round trip.", where: "io.html#coalesce", code: "CoalesceConfig::distance" },
  "in-flight-budget": { def: "Scheduler byte and concurrency admission gate bounding active physical reads (default 64 MiB, 128 reads).", where: "io.html#budget", code: "IoLimits" },
  "pioneer": { def: "Highest-priority class reserved for metadata and progress-guaranteeing reads so workers never deadlock under tight memory caps.", where: "io.html#budget", code: "Priority::Pioneer" },
  "scope": { def: "RAII registration lifetime (IoScope) retaining announced buffers during a scan and cancelling undispatched reads on drop.", where: "io.html#coalesce", code: "IoScope" },
  "prefetch-gate": { def: "75% memory watermark throttling speculative reads inside SegmentBudget while preserving headroom for active demand.", where: "io.html#budget", code: "SegmentBudget" },
  "detach": { def: "Compacting small retained slices (< 25% of a coalesced buffer) so giant bridged buffers release promptly.", where: "io.html#budget", code: "DemandEntry" },
  "pinned-tier": { def: "Dedicated metadata tier in S3FifoCache protecting footers, zone maps, Bloom filters and dictionaries from scan eviction.", where: "io.html#budget", code: "S3FifoCache" },
  "s3-fifo": { def: "Scan-resistant three-queue FIFO segment cache powering sub-millisecond warm point lookups.", where: "io.html#budget", code: "S3FifoCache" },
  "io-pump": { def: "Completion driver draining PhysicalReads from IoScheduler onto either the shared Tokio pool or a dedicated OS thread.", where: "io.html#pump", code: "SharedIoPump" },
  "host-driver": { def: "Trait implemented by storage backends (LocalFsDriver, ObjectStoreDriver, future block hosts) executing PhysicalReads.", where: "io.html#pump", code: "HostIoDriver" },
  "memory-placement": { def: "Explicit Host or Device(id) tag preventing cross-bus coalescing and routing reservations into split Host/VRAM SegmentBudgets.", where: "io.html#budget", code: "MemoryPlacement" }
});
