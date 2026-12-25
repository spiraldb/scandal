# Causes of the open rows of D53

At ba119090. **Measured** means an experiment that changed only the named input moved the result as predicted. Counted with getrusage, `move_pages`, `/proc/stat` and traces. Not counted: instructions and cache misses (`perf_event_paranoid` is 4), lock waits, allocations. `hits_paged.parquet` was gone and was made again with the recipe in the board. Times are medians under `quiet.sh`, the first scan of each process dropped.

## 1. hits_counter.p behind at 16 workers, ahead at 1

- **Predicted:** batches divide the work, so 16 workers finish together.
- **Counted:** 17 batches, the largest 120,690 rows, against 50 and 17,728 for the old engine. The new engine uses less CPU (164 against 209 ms) and takes longer (25.9 against 18.1 ms). After the filter one worker decodes a whole chunk of URLs (21 ms, `tail16.md`) while the others have nothing left.
- **Cause, measured twice.** The page boundaries that would divide the chunk are known, and for free: the index is resident, so `refine` costs 0 bytes. It is declined because it also saves 0 bytes. `explore.rs` prices a finer division only in bytes. The cutter then sees one leaf per chunk and `SPLIT_ROWS` gives it one piece below 128 Ki rows.

| hits_counter.p, 16 workers | batches | largest | CPU ms | ms | old ms |
|---|---|---|---|---|---|
| as it is | 17 | 120,690 | 164 | 25.9 | 18.1 |
| `SPLIT_ROWS` 32 Ki / 16 Ki / 8 Ki | 25 / 41 / 72 | 40,296 / 32,203 / 32,203 | 185 / 193 / 208 | 18.8 / 17.9 / 19.2 | 18.2 |
| a refinement that costs nothing is taken | 31 | 32,236 | 192 | 18.4 | 18.4 |

- **False assumption:** a finer division is worth the bytes it saves. It is also worth the parallelism it allows, and at the end of a scan that is all it is worth.
- **It is not free either.** At one worker the refinement costs 5% on both paged cases (hits_counter 112.8 to 117.5 ms, hits_full 466 to 490), and at 16 it gives hits_full nothing for 13% more CPU and 6 times the reads. That is the finding of `cuts.md` too. So the rule has to ask whether workers will be idle, not how many rows a batch has.
- **One owner keeps it.** Packets are sized by expected nanoseconds, but one job of 21 ms is one packet, and no transition divides a job. The jobs do carry the number that is missing here: a job whose expected time exceeds what is left for each worker is the one to divide, at boundaries that are resident.

## 2. One worker, the same work, 10 to 17% apart

- **Predicted:** the same instructions and reads take the same time. Reads, bytes, batches and page faults are the same, and the old engine moves along: pinned, the ratio of the two stays within 0.95 to 1.03.
- **Three causes, none in the engine.** For hits_full they add up to more than the 10 to 17%. For li_full the nodes give 6 to 9%, and that load gives the rest is a guess. How much of an earlier session each one made cannot be told, because nothing recorded it.

| Cause | Experiment, new engine, one worker | hits_full | hits_counter | li_full |
|---|---|---|---|---|
| The worker's cores. Measured. | node 0 or node 1, memory local, ms | 76.8 / 72.5 | 71.7 / 67.5 | 180.4 / 172.8 |
| Its own memory (heap, decoded columns) is on the other node. Measured. | first scan on node 1, the others on node 0, ms | 82.8 (+8%) | 72.5 (+1%) | 183.8 (+2%) |
| | all memory bound to the other node, against local | +10% | +10% | +5% |
| Other processes run although it is quiet. Observed. | 171 rounds, at least 8 cores busy / fewer than 4, ms | 84 / 74 to 77 | - | - |

- All 8 cores of node 1 beat all 8 of node 0 (72 to 76 against 78 to 79 ms), while a loop on registers alone runs equally fast on both. Why is not found.
- With trimming off (D13) a page stays on the node that touched it first, and each scan starts a new worker wherever the kernel likes.
- `quiet.sh` freezes only what runs under `/mnt/nvme/sn/`. During a session, tests and builds with up to 30 busy cores went on. One was seen in `/mnt/nvme/scandal-next`, which is not on the list.
- **Refuted:** where the readers' buffers are (89% remote: +2, -3 and +2%), the node of the page cache, page faults, a shared physical core.
- **False assumption:** memory is equally far from every core, and `quiet.sh` means an idle machine.
- **What follows:** run one-worker timings under `numactl --cpunodebind=1 --membind=1` or alternate within one process, freeze the missing checkout too, and print the busy cores with each result. Not changed here, since the script belongs to all.
- **One owner keeps it.** Jobs move between workers there as well, so what a job allocated on one node may be read on another (a guess at the size: as above). None of its counts would show that.

## 3. hits_adv.p: the number of reads changes from run to run

- **Predicted:** one worker, one order, the same reads. At ba119090 it is 98 or 99 reads in three patterns, 0.2% apart in bytes. The old engine always makes 164.
- **Cause, measured.** The input is the wall clock, through `Shared::link` in `scan.rs`: consumption is bytes opened / nanoseconds inside `step`. A round trip is worth `min(consumption, bandwidth) x latency` bytes, and that decides gaps, speculation, likely extents, evidence and refinement. Forty runs each with one input held fixed:

| Fixed | read counts (bytes) |
|---|---|
| nothing | 98 (1,969,927) 19 times, 99 (1,965,808) 13, 99 (1,965,968) 8 |
| link bandwidth and latency | the same three |
| cost of conditions in the ledger | the same three |
| **consumption**, at 0.3 / at 0.03 | **76 (2,217,401) 40 times / 99 (1,965,968) 40 times** |

- **Should it? No.** Consumption answers how far to read ahead: a worker that eats slowly needs less runway. It does not answer what a round trip is worth. Bytes read in vain cost transfer and are never consumed, so their price is the bandwidth of the link. Here consumption measures 0.01 to 0.03 bytes per ns, 10 to 30 times under its prior, since all time counts and only opened bytes do. So a round trip of 100 µs is worth 1 to 3 KB, where the link would bring 300 KB.
- **False assumption:** one number serves both questions.
- **What follows:** price gaps, speculation and refinement by latency x bandwidth, and keep consumption for the window. The link estimate stays at the host's preset until 2 MiB have arrived, so small scans then repeat exactly. Larger ones still depend on a measured link, as intended. Upper bound of the effect, with consumption fixed at 3 so that bandwidth always wins (this moves the window too), one worker and 4 readers: hits_adv.p 75 reads for 98, same time. cb_range 6 for 10, 5.4 to 4.9 ms. q6 174 to 200 for 216 to 224, 200 to 191 ms. cb_user 255 to 265 for 313 to 320, but 23 to 32% more bytes and 1% more time. So cb_user must be looked at before this is adopted.
- **One owner keeps it.** Ledger and window are copied over, and reports bring the same samples.

## 4. cb_range: 10 reads for 8

- **Predicted:** evidence saves reads. Both engines read the same 677,590 bytes.
- **Cause of two reads, measured: row 3 again.** The first thing read after the footer is a dictionary of 72 bytes. Consumption becomes 72 bytes over all the time spent exploring, 0.0001 bytes per ns, and a round trip is worth 9 bytes. So the dictionaries of UserID (15,417 bytes) and URL (1,939), which lie directly before their pages, are not read with them although the format calls them likely. With consumption at its prior both join their page.
- **The rest, from traces, no experiment.** With the prior it is 9 reads: one is speculative (8,375 bytes), so 8 are needed here too. Two pairs of adjacent pages (UserID, URL) are still read apart, because the second batch must first read a page of EventTime while the first batch is already proven. The old engine asks for the output of a whole region at once. That difference is the design's, and right: with more of the filter undecided it saves the bytes.
- **False assumption:** as in row 3, and that a sample is good however small it is. A prior should not give way to 72 bytes.
- **One owner keeps it.**

## 5. 19 of 3,000 cases read bytes twice

- **Reproduced:** b117baec with `MAX_GAP` 0 gives the same 19 of seeds 0 to 2,999.
- **Predicted causes, both refuted:** without failed reads it is 20 cases, with 1 GiB of memory 10, with both 11. No metadata was parsed twice.
- **Cause, from traces of all 19, the same in each:** the bytes belong to a cell, such as a dictionary that several leaves share. A batch asks for it, in 16 of the cases only speculatively. By the time the bytes arrive the batch no longer needs them. It was the last to hold the cell, and only parsed cells are kept, so the bytes are dropped. A later batch names the same cell and reads it again.
- **False assumption:** what nobody holds now, nobody will want. A batch that has not been cut yet cannot hold anything.
- **It is gone at ba119090,** where a cell is kept from the moment its bytes arrive (`resolve.rs`). With gaps off 594 of 3,000 cases still read twice, for reasons that are decisions: one node that stands for two fields (D51), values let go under the memory limit, and repeats after a failure. Without these three (1 GiB) it is **0 of 3,000**. Under the limit two cases (seeds 179, 993) drop bytes that nobody has parsed.
- **One owner can bring it back.** "A job that is gone takes its wants along" and "flying ones land as waste" are right for private runs and wrong for the inputs of a `Make`, which has to go to `kept` with its bytes although no want is live. Zero under these settings is a test without a threshold.

## Not run, not found

- No fix is committed. The causes of rows 1, 3 and 4 are in `explore.rs` and `scan.rs`. Every experiment was a switch in a private build, on ba119090 except for row 5's 19 and the binding to the other node in row 2 (59bb206c).
- Row 1: the rule that asks whether workers will be idle was not built. Rows 3 and 4: pricing by bandwidth was not built, only bounded, and never tried on a slow link.
- Row 2: why node 1 is faster, and which processes slowed which session.
