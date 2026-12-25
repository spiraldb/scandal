# Evidence and outstanding work

All six findings reproduced on d3f27894. The six new incremental tests and the sibling retry test failed together before core edits. Findings 4 and 8 belong to the host interface branch.

| Finding | Failure before the fix |
|---|---|
| 1 | A failed mandatory footer did not surface with a zone read outstanding. |
| 2 | Drain stalled after the later column rejected the half on which the earlier comparison was still open. Exact bounds on the first column masked the bug in my first attempt. Loose bounds reproduced it. |
| 3 | Drain stalled after the exclusion left only rows with a zero null count and a passing dictionary. |
| 5 | Delivering B raised the reference count of A’s unrelated table from four to five. |
| 6 | After withdrawal the scan issued both an eight-byte sibling and its eight-byte index alongside 800 bytes of projection. The lower-level test also issued a sibling before a new user asked. |
| 7 | Projection fetched the same eight-byte dictionary again after its delivery during a wait for another column. |

The new simulator schedules failed 39 of the first 64 seeds on the base. In 37 the scan waited for irrelevant reads. Seeds 45 and 56 fetched the dictionary twice.

## Changes

- **1.** After applying exclusions, the walk checks a completed mandatory refinement before parking. A failed optional refinement still permits reading the coarse leaf.
- **2 and 3.** Each pass consumes newly arrived sources and reconsiders ready values against the candidates still lacking a non-null proof. A dictionary can gain that stronger assumption once. The walk repeats after a finding, rebuilding its waits from the surviving rows. This replaces the zones-first sort and the special trigger for fresh non-null counts. A filter-only column can skip the rest of its current node when every required condition using it is proven there. A batch ends at that boundary so a later chunk can still need the field.
- **5.** A recheck holds the slots of one condition’s compatible tables. A joint check replaces an earlier subset. The slots account for their values even if the advice field disappears from the cursor. The charge test measures a 10,000-byte table live alongside 800 bytes of projection.
- **6.** A `Request` is a consumer of a slot. A flight pins an `Arc<Slot>` and keeps its bytes charged until settlement. The last consumer releases unresolved child requests. Only the registry knows which byte inputs are still queued, so it rechecks demand under the slot lock before withdrawing each one. A deferred input remembers its original position and need for a returning user, including after a parser asks for more. A separate leaf test failed before extending this rule to leaf inputs. It now leaves just 100 required bytes in flight and zero after delivery.
- **7.** With demand separate, a declaration can pin the slot itself, keeping even unparsed bytes. This removes the declaration map and its owner counts. The holds and flight pinning follow the host branch. On rebase, keep the demand test when pinning and the per-member withdrawal under the registry lock. No host API changes here.

The simulator runs a small additional scan per simulated seed with independent objects, ample memory, randomized page proofs, placement above or below a concat, projection and completion order. It withholds redundant reads and checks for duplicate deliveries and requests after successful delivery. These checks do not mistake a bridged gap for a fetched cell. Removing the redundant table in some schedules exposed three more stalls in seeds 52, 81 and 88. The walk now retains the weaker dictionary proof during a refinement wait even after all of its own tables arrive.

## Core size

Against d3f27894, excluding tests and documentation. Counted by change, the mandatory failure checks add 4 lines and remove 2. The shared walk for 2 and 3 adds 55 and removes 31. Rechecks for 5 add 26 and remove 17. The shared ownership change for 6 and 7 adds 143 and removes 67, including the consumer handles used by the walk.

| File | Added | Removed |
|---|---:|---:|
| batch.rs | 2 | 2 |
| evidence.rs | 56 | 39 |
| explore.rs | 37 | 19 |
| reads.rs | 12 | 6 |
| resolve.rs | 121 | 51 |
| Total | 228 | 117 |

## Checks

Ohm, offline, four build jobs. All ten Loom models passed with target-scoped `--cfg loom` and the log passed `scripts/check-loom-log.sh`. The new race between renewal and withdrawal explored 72 interleavings.

All 105 active library tests passed on a serial rerun after the concurrent run failed the clock-based cost comparison `groups_under_one_table_cost_the_same_each`. All five address tests and the remaining active simulator tests passed, including a separate retry of naive-reader seed 172 after a timeout. The existing ignored D23 test, scaling benchmark and five timing studies stayed ignored. All eight Parquet tests and six Vortex tests passed.

The final simulated oracle passed seeds 0 through 9,999 in batches. A freeze overlapped 16 timeouts in the first run. The new ample-memory check applies to the independent evidence scan. The general toy workload still reports some reread bytes under memory pressure.

The threaded oracle passed 9,999 of the same 10,000 seeds in its first run. Seed 4524 timed out there and on three unoptimized retries in isolation. It passed separately with `--config 'profile.dev.package.scandal-next.opt-level=2'`, completing 41,896 reads with the same timeout and assertions.

## Study

One paired run of the 21 entries in `/mnt/nvme/scandal-next-parquet/target/tools/list` with `compare --engine new --workers 1 --io 0`. The worker did its own reads. The comparison and reader suites used the ci profile with both trust variables unset and `cargo +ohm -Zohm-defaults=no` for custom-labels. These are observed counts. The adaptive policy uses the host clock, so a single run does not establish the cause of a difference.

| Case | Reads before | Reads after | Bytes before | Bytes after |
|---|---:|---:|---:|---:|
| one | 109 | 108 | 41,410,551 | 41,410,551 |
| q6 | 224 | 224 | 48,581,835 | 48,581,835 |
| q1 | 108 | 108 | 52,756,993 | 52,756,993 |
| li_full | 148 | 148 | 43,981,998 | 43,981,998 |
| li_point | 6 | 6 | 1,066,758 | 1,066,758 |
| cb_range | 10 | 10 | 677,590 | 677,590 |
| cb_user | 322 | 317 | 6,777,176 | 6,777,176 |
| cb_like | 21 | 21 | 17,297,468 | 17,297,468 |
| cb_full | 30 | 30 | 22,345,331 | 22,345,331 |
| hits_counter | 22 | 22 | 19,109,849 | 19,109,849 |
| hits_counter.p | 61 | 61 | 22,300,641 | 22,299,994 |
| hits_user | 6 | 6 | 1,859,429 | 1,859,429 |
| hits_user.p | 42 | 42 | 5,813,227 | 5,813,227 |
| hits_like | 18 | 18 | 19,976,111 | 19,976,111 |
| hits_like.p | 76 | 75 | 92,724,165 | 92,724,165 |
| hits_phrase | 19 | 19 | 2,407,308 | 2,407,308 |
| hits_phrase.p | 73 | 73 | 30,840,148 | 30,840,148 |
| hits_adv | 19 | 19 | 1,140,558 | 1,140,558 |
| hits_adv.p | 105 | 103 | 1,963,820 | 1,964,148 |
| hits_full | 37 | 37 | 27,601,853 | 27,601,853 |
| hits_full.p | 102 | 102 | 122,717,703 | 122,717,703 |
| Total | 1,558 | 1,549 | 583,350,512 | 583,350,193 |
