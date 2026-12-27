# Direct gather

The host lends the ordered addresses on one pinned plan. Bucket by physical column block, read once per live key, scatter duplicate lanes and pop the oldest complete batch. No filters or deletes in this prototype.

Two extractions (4f9323004, 721546692) put 1,753 lines in decode and reads, including lists. Net +107 Rust lines in these commits. The scan keeps its own urgency, cutoffs and concurrency decisions. Cleaner boundary, extra subscriber type parameter and an Arc for traffic. The physical-work checks passed. No scan speed claim. The common fixed-row change is 9486e7c9c (9414c0468 with page_inputs moved).

The three scheduling concepts are batches, waiting blocks and the ready queue. Hits carry batch, ordinal and lane. Only an admitted set shares live keys. Later arrivals may repeat work. A stall can hold a whole admitted set. The prototype supports a single visible file. To add visibility, settle deletes and residuals on distinct group positions before bucketing payload, with a missing bit per excluded ordinal.
