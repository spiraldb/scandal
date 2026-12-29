SCANDAL_GLOSSARY.define("io", {
  "pull-read": { def: "Forming a physical read only when the host calls Scan::next_read(now)—dropping cancelled needs, checking live bytes, coalescing and charging memory at the last possible moment.", where: "scheduling.html#pull", code: "Scan::next_read" },
  "flight": { def: "One physical Read token handed to the host, covering one or more subscribed Slots on a single object revision.", where: "hosts.html#drain", code: "scan::Read" },
  "physical-read": { def: "A single contiguous byte Span read from one object revision, returned by next_read and settled once via complete or complete_timed.", where: "io.html#coalesce", code: "scan::Read" },
  "coalescing": { def: "Joining adjacent pending spans of the same object revision inside next_read while each gap fits the live Link threshold and available memory.", where: "io.html#coalesce", code: "reads::Driver" },
  "gap": { def: "Unrequested bytes bridged between two wanted spans to save a round trip. Bytes inside a live bridged gap can still satisfy later overlapping requests via live::Index.", where: "io.html#coalesce", code: "Link::gap" },
  "link": { def: "The live estimator that fits setup latency and transfer speed from host-supplied read timestamps, replacing the initial LinkEstimate after a few waves.", where: "execution.html#price", code: "scandal_next_core::Link" },
  "bdp": { def: "Link latency multiplied by transfer rate: the bytes that can move during one round-trip wait, used to bound speculative work and gap bridging.", where: "execution.html#price", code: "Estimate::round_trip_bytes" },
  "bank": { def: "A soft Memory ledger shared across scans in one host pool. Each client’s earliest unfinished delivery and its dependencies can always borrow so scans never deadlock.", where: "memory.html#ledger", code: "work::Memory" },
  "store": { def: "One evictable, sharded cache of completed keyed Cell values (footers, page indexes, dictionaries, delete pages) reused across scans.", where: "io.html#store", code: "values::Store" }
});
