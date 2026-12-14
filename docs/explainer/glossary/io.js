SCANDAL_GLOSSARY.define("io", {
  "flight": { def: "One outstanding physical read and its subscribers. Losing one subscriber leaves the others attached.", where: "hosts.html#drain" },
  "grant": { def: "Capacity the host makes available to a run. Workers reserve from the same grant before committing to work.", where: "memory.html#budget" },
  "io-intent": { def: "A fetch subscribes to a result. Its scope can require it to join an existing read. A hint can request a speculative prefetch or announce a range for coalescing without receiving a result.", where: "io.html#intents", code: "IoIntent" },
  "announce": { def: "Make a range visible for coalescing without starting a read for it.", where: "io.html#intents", code: "IoIntent::Hint(ReadHint::Announce)" },
  "physical-read": { def: "One request the host performs: a single contiguous byte range of one object, covering one or more wanted ranges and the gaps between them. On object storage it is one GET.", where: "io.html#coalesce", code: "PhysicalRead" },
  "coalescing": { def: "Growing a read into neighbouring wanted ranges of the same object while each gap is short enough and the read small enough; a wider gap must also pass the read-amplification guard.", where: "io.html#coalesce", code: "CoalesceConfig" },
  "gap": { def: "Bytes between wanted ranges. Reading them can remove a dependent wait or provide a later cache hit.", where: "io.html#coalesce", code: "CoalesceConfig::max_gap_bytes" },
  "in-flight-budget": { term: "in-flight limit", def: "A limit on submitted requests or bytes. One required read may exceed the byte window when it has the window to itself. It still needs memory funding.", where: "memory.html#in-flight", code: "IoLimits" },
  "bdp": { def: "Bandwidth multiplied by latency. At 100 MiB/s and 50 ms it takes 5 MiB of transfers to cover one first-byte wait.", where: "execution.html#worker", code: "S3_BDP_BYTES" },
  "amplification-guard": { term: "read-amplification guard", def: "A limit on how many extra bytes coalescing can fetch relative to the union of useful ranges.", where: "io.html#coalesce", code: "CoalesceConfig::unconditional_gap_bytes" },
  "gap-slab": { def: "A completed merged read kept whole for a short time, because its gap often holds what the next round wants; a later fetch inside it is served with no I/O.", where: "io.html#gap-slabs", code: "CoalescedSlab" },
});
