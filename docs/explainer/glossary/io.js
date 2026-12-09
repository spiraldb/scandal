// Glossary entries owned by io.html. Only the I/O chapter edits this file.
// Each def: at most 40 words, plain text. "where" is the chapter section that defines the term.
SCANDAL_GLOSSARY.define("io", {
  "io-intent": { def: "Why a byte range is wanted: fetch (needed now) or announce (needed later; never starts a read of its own).", where: "io.html#intents", code: "IoIntent" },
  "announce": { def: "Registering byte ranges that will be needed before anyone asks for them, by the host for the whole plan or a worker for its own lease. They start no read; a nearby read absorbs them and the bytes are held.", where: "io.html#intents", code: "IoIntent::Announce" },
  "physical-read": { def: "One request the host performs: a single contiguous byte range of one object, covering one or more wanted ranges and the gaps between them. On object storage it is one GET.", where: "io.html#coalesce", code: "PhysicalRead" },
  "coalescing": { def: "Growing a read into neighbouring wanted ranges of the same object while each gap is short enough and the read small enough; a wider gap must also pass the read-amplification guard.", where: "io.html#coalesce", code: "DemandIndex::plan_coalesced_range" },
  "gap": { def: "Unwanted bytes between two wanted ranges that a merged read fetches and discards. A gap is worth reading when it costs less to transfer than a new request's first-byte wait.", where: "io.html#coalesce", code: "CoalesceConfig::distance" },
  "in-flight-budget": { term: "in-flight limit", def: "The scheduler's cap on bytes and requests outstanding: a new read starts only if it fits under the limit or nothing is in flight, so one oversized read cannot deadlock the scan.", where: "io.html#in-flight", code: "IoLimits" },
  "bdp": { def: "Bandwidth times first-byte latency: the bytes that must be outstanding to keep a link busy and the gap size at which reading waste costs as much as a new request. 5 MiB at 50 ms and 100 MiB/s.", where: "execution.html#worker", code: "S3_BDP_BYTES" },
  "amplification-guard": { term: "read-amplification guard", def: "The coalescing rule that bridges a wide gap only if the merged read stays within twice the bytes its members want, so narrow projections do not drag unwanted columns over the network.", where: "io.html#coalesce", code: "CoalesceConfig::unconditional_gap" },
  "gap-slab": { def: "A completed merged read kept whole for a short time, because its gap often holds what the next round wants; a later fetch inside it is served with no I/O.", where: "io.html#gap-slabs", code: "CoalescedSlab" },
});
