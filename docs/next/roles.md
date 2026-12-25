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
Affinity first, measured, with no role type. The review is in `reviews/codex-roles.md`.

1. **Two hints per worker**, private to its handle: `next`, the row where its last batch ended, and `explored_last`. Nothing about them is shared.
2. **Decoding.** Take deliverable output, the head and starved batches first, as today. Then the batch at `next` if it is ready, else the earliest ready one. Another worker taking the batch at `next` is all there is to stealing: no queues, no victims, no runs held in private. The hint is off for ordered output, limits and conditions that tighten, where position matters more.
3. **Exploring.** Admission stays as it is and is the only thing that authorises work. Among workers that could explore, the one that explored last is preferred, then any when nobody explores or nothing is ready. Exploring a resident batch still continues into decoding it on the same worker.
4. **Reading.** Dedicated readers exist only in a host whose threads do blocking I/O. Their number follows from latency and bandwidth: `min(capacity, ceil(min(C, B) * (L + s/B) / s))` with consumption C, bandwidth B, latency L and mean read s. A host with a runtime for I/O has none.
5. **DataFusion.** A partition is polled by someone else's schedule, so it never keeps a role. It prefers output and ready batches and explores one step at a time.
6. **Never at the cost of these.** Rows do not depend on hints. A hint never authorises a read. One worker pays nothing. What blocks the head goes first.

Left out, with the reason:
- A `Role` type and a scheduler of roles. Every role still takes the scan lock, the registry and the ledger, so the name saves nothing by itself, and splitting exploring from decoding adds a handover on resident data, the cheapest path.
- One fixed explorer. It keeps up with D decoders only if exploring a batch costs at most 1/D of decoding it.
- Umbra's ratio as a controller. With four workers, three retrievers at most and retrieval that saturates at three, it alternates between one retriever and three.
- Private runs with stealing. They hide work from workers that are free, and are worth it only if the scan lock is still the limit after the above.

## Experiment
Resident data, with 1, 8, 32, 64 and 128 workers; many cheap columns, one dictionary column, a selective filter. Compare today, the hint for decoding, that plus the hint for exploring, and a forced handover. Count batches that continue on the same worker, changes between exploring and decoding, scan-lock trips and waits, wakes, reads. Time separately without counters on a quiet machine.

Keep it only if it saves 10% of wall time at 32 workers or more, and costs nothing at one worker, in reads or in pruning.
