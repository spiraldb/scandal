# Hardening abe31222f

| Finding | Verdict and evidence | Change |
|---|---|---|
| Link | True. 2,000 bytes in 1 µs and 1,000 in 2 µs together gave u64::MAX B/s. | Use measured busy throughput when the slope is zero. The test now gets 1.5 GB/s and 2,250 bytes per wait. |
| Bind reads | True. Load handed out reads without a bank. | Charge at pull, including joined ranges. A dropped read refunds all five bytes. A three-byte view of the retry holds all five until dropped. Synchronous bind returns an error if another borrower prevents progress. |
| Splitting | True. A later four-row page drew 4,337 bytes of debt while the head waited on I/O. | Split only admitted credit. Retry with the measured size, keeping landed reads. The test finishes in two reads with no early debt. Grouped output waits for a competing borrower and publishes each piece once. |
| Callbacks | True. try_lock failed during prune and refund from park hung. | Detach cancellations. Register after parking and replay a racing refund or handoff. |
| Object names | True. page_inputs rejected even a column with an empty payload. | Only row plans can list objects (compile-fail test). Arbitrary nested row groups still require a runtime check because they and files have the same type. |
| Format API | True. Only tablet, toy and a parallel Parquet test reader imported the wrapper. The audit walked likely inputs, but the scheduler never did. fixed_inputs fed another unused flag. | Port tablet to Plan and Codec, keep the original toy and Parquet readers and their independent oracles. Remove the wrapper and unused hints. |
| Cuts | Partly true. pages uses Anywhere before and after open. At and Unknown both force Whole. | Keep the Vortex tree walk that proves Anywhere. Drop the unused frame parsing and test the actual decision. |
