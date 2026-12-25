# Runs, private leaves, and what follows from them (D38)

The design, with types, is in `reviews/codex-runs-design.md`. This page has what is decided on top of it.

## In short
- A **batch** owns its columns, and a column its leaves, inputs and opened values. Only the worker that holds the batch writes them. Nothing in it is locked or counted.
- A **run** is contiguous bytes of one revision, column, batch and urgency. It is what is asked for, issued, delivered and charged. A leaf knows its run and an offset. A delivery writes one result per run.
- A **slot**, with a lock, exists where two batches need the same leaf, and for cells. A leaf becomes one when it is cut, before either side is published.
- Holding a value never keeps a read wanted. Only the request of a live task does.

## Order
Each step keeps all tests green and is at most about 400 lines.

| | Step | Stop if |
|---|---|---|
| 1 | Move leaf descriptions out of shared plans into the batch, nothing else | Two workers on 1K pages still block with glibc's allocator |
| 2 | Runs in registration, issue and delivery | Registry time still grows with leaves |
| 3 | Private leaves, slots only for cuts and cells | One-worker cost per 1K page barely falls, or a page is opened twice |
| 4 | Evidence applied as it arrives (D33) | Rejection still waits for an unrelated read |
| 5 | A charge that travels with the bytes | An alias loses its charge or doubles it |
| 6 | Output columns opened after the filter (D23), first without cuts through them | Any byte of a rejected column is read |
| 7 | Cuts through columns not yet opened | A child is built twice, or live boundary entries grow with rows |

Step 1 is the cheapest test of the riskiest assumption, that state inside the batch removes the frees across workers. Step 7 has the other: that the table for crossings stays bounded.

## Open
- **Waking on the first event or on the last.** The review wants the first for everything, because it is one rule. A batch that waits for four reads would then run four times. Measure with step 2. Until then a subscription is a guard whose drop counts as its event, and a batch waits for all.
- **Exact memory needs Vortex.** Its buffers hide the allocation behind them, and arrays report visible bytes. Step 5 fixes what the engine reads itself, which is the largest leak measured. The rest stays an estimate, and with exported arrays that a host keeps there is no bound.
