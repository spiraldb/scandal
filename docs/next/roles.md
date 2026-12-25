# Workers that keep their role

Goal: in a steady state each worker does the same kind of work step after step, on data near what it did last, so that workers seldom meet at a lock, wake each other or steal.

## What Umbra does
Durner, Leis and Neumann, "Exploiting Cloud Object Storage for High-Performance Analytics" (VLDB 2023), section 4. (Section 4 of the BtrBlocks paper is about an encoding, not scheduling.)

- Every scan thread asks an object scheduler for a job: process, prepare requests, or retrieve. Jobs are short, so the split adapts.
- Algorithm 1, per epoch: `ratio = processSpeed / retrieveSpeed`; `retrievers = min(maxRetrievers * ratio, maxRetrievers)`; `bandwidth wanted = min(bandwidth, bandwidth * ratio)`. Up to twice the wanted bandwidth is kept outstanding.
- Roles are sticky by construction, not by a rule: a retriever stays in its event loop while the request queue has work, and goes back to the scheduler when it finds the queue empty. Too many retrievers therefore thin out by themselves.
- Morsels of a block are taken from a global or a thread-local list, with stealing.
- Its example with 8 threads: 4 process, 3 retrieve, 1 prepares.

## Today in scandal-next
`Shared::choose` picks for whoever calls, under one lock: finished output, then a starved batch, then exploring, then the earliest ready task. So a worker alternates between exploring and decoding, two neighbouring batches usually go to two workers, and every step takes the scan lock. `explored` continues inline with a batch it has just readied, which is the only affinity.

## Decision
A worker keeps one hint, private to its handle: the row where its last batch ended. After deliverable output, the head, starved batches and admission, all as before, it takes the batch at that row if it is ready and else the earliest ready one. Another worker taking that batch is all there is to stealing. The hint is off for ordered output, limits and conditions that tighten, where position matters more. It never authorises a read, and rows do not depend on it.

Steady state follows from it: whoever explores continues into the batch it made ready and then into that batch's neighbours, and returns to the frontier when they run out. Exploring and decoding are not separated, because the handover costs more than it saves.

Dedicated readers exist only in a host whose threads do blocking I/O: `min(capacity, ceil(min(C, B) * (L + s/B) / s))` with consumption C, bandwidth B, latency L and mean read s. A host with a runtime for I/O has none. A DataFusion partition is polled by someone else's schedule and holds nothing that others need.

Measurements and the variants that lost are in `rounds/roles.md`. The review is in `reviews/codex-roles.md`.
