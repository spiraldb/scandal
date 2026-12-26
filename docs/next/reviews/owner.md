# Review of the owner core at f3abf98b

**Verdict: accept after fixes.** Keep the base: one gate, one owner for each region, a lease for each worker.
Three parts have the wrong owner: which read goes next, who gets woken, and whose turn it is at the bank. Healthy scans can hang there.
Change those (A and B below) before a host moves onto this core.

Paths: E = `crates/scandal-next-core/src/engine`, bank.rs is beside it, T = `crates/scandal-next-core/tests`, N = `crates/scandal-next/src/seam`.
"Fix copy" is the parallel job's uncommitted CPU fix in `/mnt/nvme/sn/output`, which I copied to scratch and ran my tests against.
## 1. The ten tests
| Test | Judgement |
| --- | --- |
| `head_changes_between_sort_and_commit` | **Real, ordinary run, hangs for good.** Finding 1. |
| `withdrawn_evidence_must_pass_the_slot_to_the_peer` | **Real, ordinary once evidence is read.** Finding 2. Naive reads no evidence yet. |
| `one_opening_for_a_delete_plan_over_two_groups` | **Real, ordinary shape.** Bytes read and opened twice. Finding 6. No format builds `Plan::deletes` yet. |
| `projection_obeys_root_positions` | **Real, wrong rows.** N/naive.rs:78 ignores `Query.rows` without an error. No host uses Naive yet. |
| `one_issuable_region_needs_only_one_wake` | **Real waste, never wrong.** Finding 4. |
| `one_drain_must_not_cross_a_failed_emit` | **Real, only after a failure.** The scan reads on after a failed output. Section 4. |
| `listener_destructor_can_take_the_bank` | Only if a host's listener owns a scan. No host uses `on_grant`. B removes it. |
| `queued_zero_copy_emit...` | **Wrong expectation.** The recipe declared weight 0. Rewritten, passes. |
| `estimated_grain...` | **Wrong expectation.** The clock was frozen. With a moving clock the 1 ms limit holds. Rewritten, passes. |
| `head_progress...` | **Wrong expectation.** The head needs all four reads, so one round trip should carry them. Rewritten, passes. |

The last one matters for the CPU cost. It asked for the read limit to count reads. That is what made Wide expensive: 105 reads for a batch
against a limit of 32. The fix copy counts regions instead. That is the right unit. The grain test has no bearing, as Wide's packet is 1.
## 2. Findings, common paths first
**1. Everyone sleeps while the head could read** (E/issue.rs:37-62, 69-94, 112-116; E/schedule.rs:119-135)
- The issuer lists the holes under the gate, sorts outside it, then commits. Region 0 is the head when it lists them.
- During the sort a peer closes 0, so 1 is the head. The sorted list still has 2 first. 2 is refused memory and the loop stops there.
- Only a newly parked region causes a retry, and none came. No reads are out and nothing will wake anyone.
- It needs memory to be short, from a small budget or from another scan's use. My `ranked_head_changes...` hangs the same way with no evidence at all.

**2. A scan keeps a device slot it will not use** (bank.rs:189-237; E/issue.rs:112; E/io.rs:175-195). Three ways, one test each:
- Its region closed, and the read it was queued for is no longer wanted (`withdrawn_evidence...`).
- The hole belongs to a shared answer that nobody is waiting for (`a_shared_hole_nobody_waits_for...`).
- Its host stopped asking, as a merge or a join's build side does (`a_host_that_stops_asking...`).
- If the host will only finish the peer first, this is a deadlock. It needs as many stalled scans as slots. Fewer stalled scans each idle one slot.
- Healthy generated pairs with one slot: 49 of 899 stuck with both scans driven, 483 of 899 with one undriven. None stuck with 2 or 8 slots.

**3. Gate work grows with everything parked.** Thread CPU in µs on one thread, 105 spans a region, median of 15 (`T/gatecost.rs`):

| Workers | Refused issue | One landing | Close after a peer closed |
| ---: | ---: | ---: | ---: |
| 2 | 23 | 22 | 56 |
| 32 | 511 | 425 | 339 |
| 64 | 1490 | 1068 | 936 |

- Causes: `Issue::take` lists every hole again, `Live::wake` (E/mod.rs:93-103) checks every parked region, `Io::finish` visits every extent.
- Fix copy at 32: refused issue 1, close 52, **landing still 415**. It reports Wide's extra CPU down from 4.13 to 0.98 ms a batch.

**4. Wakes are guessed at each site, both too many and too few**
- Too many: a slot grant wakes a worker, then `land` wakes another for the same region (E/io.rs:241).
- Too few: one drain of 8 batches makes room for 8 regions and wakes one worker (E/mod.rs:305). A flush also wakes one (E/lease.rs:111).
- Too many: a landing that readies 8 small regions wakes 7 workers, and one worker takes all 8 (E/io.rs:240). This is Files at 32.

**5. Work runs in the wrong order**
- Ready regions run last in, first out: 3, 2, 1, 0 (E/schedule.rs:138-140). This delays the first batch, LIMIT and Top-N, and holds memory longer.
- Reads go out in row order though the frontier gave ranks: 3, 0, 2, 1 where 3, 2, 1, 0 was wanted (E/issue.rs:58, 62).
- A packet sized by an estimate can hold seven ready regions behind one long one while a peer idles (`a_long_region...`).

**6. Naive never says how far a shared key reaches** (N/lay.rs:255-271, N/naive.rs:99)
- An unopened or packed flag column is left to each group, and each group seals its own copy. `Layout::reach` is never called.
- Fix: lay a shared cell with the reach of the node that declares it. The same change makes `Query.rows` the starting selection.
**7. Memory limits bytes from the device, not decoded values.** Decoded values always borrow, so only the count of open regions limits them.

**8. Damage only, low.** After a failed read, the failure can outlive its last user inside a lease and reach an unrelated region (seed 5660 of 20,000).

I read these paths and found no fault: a panic in decode, a lease dropped early, a scan ended while a peer waits, a cut under a shared value,
the last reads of an ended scan, and memory below one region (slow, but the head always moves).
## 3. The two ownership changes. Neither is prototyped, as I may not change src.
**A. Regions own their reads and their order. Leaving the gate decides who sleeps and who wakes.**
- Fresh, parked and ready regions share one order: rank, then first row. Issue is one gate commit that walks it from the front.
  Needs go before evidence. It joins only neighbours of the same region and stops at the first refusal. The head is always first, so only it borrows.
- An extent lists the regions waiting on it, in place of a count. A landing visits those regions and no others.
- One exit from the gate counts the turns that could be handed out now and wakes that many idle workers. Only that exit may return Idle.
- Findings 1, 3, 4 and 5 cannot then be written (the long packet also needs ready work to be returnable).
- Deletes: `Hole`, `Issue` and its Drop, `issuing`, the park generation, `retry`, `missing`, the `signal` calls, `EventCount`, `SleepKey`, `on_grant` credit.
- Cost to watch: the walk is under the gate. It must stop at the limit and never visit all that is parked. Keep the fix copy's counting by region.

**B. A free slot belongs to nobody. The bank keeps only the order in which to ask scans.**
- `Read::complete` frees the slot, then asks the front scan to issue. That scan commits at its own gate and returns reads, or it has none and the
  next scan is asked. `complete` hands those reads to the caller to start. No scan holds a place it cannot use, and no host has to be driven.
- Finding 2 cannot then be written, in any of its three forms.
- Deletes: the reservation in `fly`, `withdraw`, `waiting`, `Who`, `Grants`, `Notify`, `on_grant`.
- Cost: the bank must know the read type, or hold a typed route to each scan. A dropped read frees its slot and wakes the front scan.

## 4. Smaller fixes
- Output: a failed batch ends the scan. Delete the `terminal` field (E/drive.rs:230-235, E/mod.rs:66, 297-304).
- Naive must refuse any query option it does not carry out.
## 5. The owner's design, line by line
| Requirement | State |
| --- | --- |
| Keys for ranges and decode work | In the core, yes. Naive does not supply reach (finding 6). Across scans, only resident lookups. |
| Formats give scopes, engine drops by scope | Yes. Bytes stay until every lease that was out has returned. |
| Fully declarative formats. Explicit states, no futures | Yes. |
| Explore and read just enough | Partly. The limit counted reads here, regions in the fix copy. Neither counts bytes. |
| Roles by queue length and drain speed | Partly. Rates exist, but `move_ns` is 0 and no host sets it, so the high and low marks are equal. |
| Steady roles, I/O among them | **Missing.** Any worker may issue on any turn. |
| One lattice weighted by return on cost | **Missing in Naive.** It reads no evidence and runs conjuncts as written. |
| A projection segment starts when covered | **Changed.** It waits for the whole group's round. |
| Fetch ahead when reads run dry | **Off.** |
| Dict, deletes, validity as plans | Yes. List is not in Naive. |
| Aggregates, unnest, split expressions | **Missing.** Naive refuses aggregates and unnest, and evaluates expressions whole. |
| Hosts hand over output expressions | Projection only. |
| Mistakes impossible to write | **Not yet.** Findings 1, 2 and 4 are this line. |
| Common formats and queries first | Five formats run through Naive. No host uses the new core. |
## 6. Concepts: 37 now, about 29 after
- Remove: event count, sleep key, issue order, pin, the wake protocol.
- Join: seal with binding, grain with packet (packet now has two meanings), rate with link, charge with backing.
- In the code but not counted: hole, issue lease, park generation, owner mask, credit, grants. A and B delete these except the owner mask.
## 7. What the generated judge cannot see
- It ran one scan on a bank. It never sealed a scope, though every ordinary file does. It never read evidence, and packets were always 1. I added these four.
- Still missing: more than two workers at once, a moving clock, read and ready order, wake counts, and gate work as parked regions grow.
- It drains the output before it calls a scan stuck, so it cannot see a host that waits.
## 8. What I ran
- Core `ownreview`: 3 pass, 13 fail, every failure covered above. Same 13 on the fix copy. `scandal-next` `ownreview`: both fail.
- Pairs on the fix copy, one slot: 209 and 1974 of 3598 stuck, the same rates as before. With 2 and 8 slots, both pass.
- Extended judge: default seeds and 3,000 parallel pass. 20,000 single scans gave one failure (finding 8).
- Not run: Loom, real files, any host, A or B. Only tests changed. Nothing is committed.
