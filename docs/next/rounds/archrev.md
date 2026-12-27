# Cursor review at e4c96b3bd

**Hold the trunk merge.** Adding one unused declaration changes the answer. Dropping a worker loses the only targeted wake (Z30–31,16).
References use paths under `crates/scandal-next/src` unless prefixed. C = `crates/scandal-next-core/src/cursor`,
D = `lattice/device`, P = `lattice/cursor`, H = `scan/host.rs`, F = `crates/scandal-next-datafusion/src`,
U = `crates/scandal-duckdb/adapter/src/table_scan`. O and J are `/mnt/nvme/scandal-next/docs/next/{owner,duel-joint}.md`
respectively. J's companion is B = `/mnt/nvme/scandal-next/docs/next/duel-log.md`. K = `crates/scandal-next-core/src/link.rs`. Other Markdown paths start at `docs/next`.
T = rounds/joined10.md, R = rounds/feed.md, N = rounds/numbers-built.md. X and A are `/mnt/nvme/sn/share/docs/next/rounds/c23-bytes.md`
and `/mnt/nvme/sn/spike/docs/next/rounds/async.md`, incoming work, credited separately. M = **must change before
merging to trunk**, S = **should change**, L = **leave**. Z = `/mnt/nvme/sn/tmp/archrev-e4c96b3bd/results.log`. A number after a file label is a line (O3).

## Counterexamples and the smallest ownership changes

**M · Bind bytes at declaration.** Nearest listing wins, including revision (plan/objects.rs:9–25).
Using `crates/scandal-next/tests/contracts/deletes.rs:35–56,93–117,282–291`, project one child
`group_in(1,0)` listing 1 as “other”, under a concat with host object 1 “parent”. Both hold four i32s.
Without a hold I got [4,5,6,7] from other. Adding only `.holding(&blob(0..16))` above it gave [0,1,2,3]
from parent (Z30–31). The existing shadow tests use distinct spans or a lent trailer (same file:315–343).
Holding seeds a weak key even with no user. A matching numeric span picks that key, then pointer equality
routes it upstairs (D/plan.rs:28–35,53–60,81–98). Bind each need to (object with revision, range) before
flattening, including held cell dependencies. Keep the local ordinal only for parser arguments. Checking
the child's name alone would break the genuinely inherited delete blob (deletes.rs:319–331, P/pages.rs:497–507).

**M · One iterator must define a page intersection.** Project two columns of four rows. A is one
array at offset 0, B a concat of resident arrays of lengths [2,2]. Got four rows in one read.
Insert a typed empty array between B's halves and the scan fails with `Lost(0..4)` (Z13–14). Concat permits
equal ends (plan.rs:519–535). A sets the single stretch (P/planning.rs:9–16). B keeps its repeated
end (P/pages.rs:254–265,402–414). The join expects four emits by index, coverage skips the empty one,
only three can arrive (P/planning.rs:71–73, D/file.rs:162–170,372–380, C/coverage.rs:33–50, C/mod.rs:139–144).
Enumerate positive overlaps once for registration and completion, including advice (D/decide.rs:102–106).
Preserve the physical child index for input lookup (D/file.rs:179–188). Simply deduplicating ends loses it.

**M · Make a parked seat own its registration.** Two seats, one page, targeted ring. Step 0 to Idle,
pull, step 1 to Idle, drop 0, complete the read. Only bit 0 rang. Polling 1 manually returned Continue (Z16).
Drop pools the closure still armed (H:400–403), publication wakes the lowest bit and stops
(C/mod.rs:94–119,193–204). H:109–110 requires repoll, yet H:299–302 and C/mod.rs:28–29 allow departure.
Targeted hosts are exposed (U/next.rs:319–324). DataFusion broadcasts (H:325–328, F/host.rs:55–60). On return to pool, disarm and pass on pending work, including a ring
already consumed, as in C/reads.rs:45–52. Recheck all progress sources, including the front (D/mod.rs:239–251,304–308).
Keep arm then recheck. Test drop against publish and reuse. The Loom test calls leave explicitly and the restart test polls manually (C/tests.rs:163–176, D/tests.rs:418–425).

**M · A want must belong to a live consumer.** One group, two four-row pages at offsets 0 and 1600,
ordered `a >= 0 LIMIT 3`, project a, four seats, one poller. Step to Idle before each pull.
I got two wants, supplied [0,1,2,3] at 0, received positions [0,1,2], then **had to pull 1600**.
Its injected error failed the scan (Z18–23). The test that passes cancels a later file (D/tests/pull.rs:54–68).
Rank closes the suffix, but the queue labels every piece with the group's start. It still passes
`base < until` (D/decide.rs:84–94, D/mod.rs:254–265, D/io.rs:65–73,108–131,36–38).
Even a speculative fetch with no continuation counts against completion (D/evidence.rs:108–117,
C/reads.rs:15–32). Tie each subscription to its actual strip or shared page so that it can be revoked.
At pull, discard the last unwanted one, retire its wait, promote surviving shared demand, retry only live
members on drop. Cancel explicitly instead of landing fake empty bytes (D/io.rs:47–52,92–99).
Defer speculative errors to required use under a prefix (J90). Should host-io.md:15–16 distinguish those?

## What to charge

**M · Yes, charge the read in next_read.** O13 and J63–65 conflict with J17,49 and host-io.md:19–20.
Can the early reservation become a planning estimate only, with a separate charge for actual planner storage?
D/file.rs:147–157,190–221 buys every new page input plus predicted growth before even applying proofs
(:234–248). Footer and map wants can precede funding (:97–131), later misses add bytes without funding
(:306–320), and parser weights disappear (plan/inputs.rs:43–46, P/pages.rs:62–68). The first samples
charge two bytes for two pages, then 33 for the next (D/tests/feed.rs:3–15). This is neither a peak nor
a bound. H:97–99 promises one exception. D/records.rs:56–68 leaves H:279 peak at its default.

**M · Exempt only the dependency chain of the earliest unfinished delivery.** I ran one poller with
128 seats and read slots, memory 1, two projected columns of 64 rows, one byte per row, contiguous.
Two-row pages gave two 2-byte reads. Changing just B's ends to 1,3,…,63,64 gave 65 advertised reads
and **one 128-byte pull** (Z8–9). No filter. Delivering 0..2 needs A through 2 and B through 3.
Every decision extends the exemption to the ends of *all* its projections, transitively across the file
(D/decide.rs:107–110, D/mod.rs:181–204, D/file.rs:212–252, C/memory.rs:33–40).
Exempting just the first stretch can stall. A page can need a later decision which needs another page
(J45–47, D/tests.rs:457–490). Promote required tests, layouts, coverage, reads and decode recursively,
including a shared maker, never a neighbour's independent output. Optional proofs can fall back to exact.
One such chain may overdraw, with debt visible until released. A hard host cap needs an explicit
cannot-fit result. Waiting for a release from that same delivery deadlocks (J45–47, H:97–99).

**M · One charge per backing allocation.** In next_read (D/io.rs:92–143) choose the urgent
live seed before physical neighbours. Atomically take a flight and charge the union including gaps once.
Trim neighbours to fit, never borrow to bridge. Skip blocked seeds, register and recheck on release
and on head change (C/memory.rs:27–40, D/reduce.rs:145–155). A dropped flight refunds and reoffers.
On success transfer the charge to the buffer through the last slice (seam/mod.rs:31–50). Before decode
reserve predicted *additional* storage once at the page maker, reconcile actual retained allocations,
and transfer credit through aliases or explicitly to the host. Zero-copy mustn't pay twice.
A prediction controls admission only. A hard decode limit needs a declared upper bound or a fallible budgeted allocator before allocation (plan.rs:335–344, D/file.rs:303–320). Currently
the grant follows the first strip, crossing users and queued output, then falls off at pop even if arrays
survive (D/file.rs:222–229, D/reduce.rs:28–32,135–146, D/mod.rs:292–296, H:172–184).
Charge resident-only work too. Use shared host credit for concurrent scans or call these per-scan limits
(D/mod.rs:128–143, F/host.rs:62–69, U/next.rs:296–304). Which owner arbitrates overdraft across scans (J49)?

## What else can still be written

**M · One owner from demand to completion.** Ordinary scan reads already consume once and requeue on
drop (H:195–246). Binding instead joins in step, returns a copyable Span and accepts any matching length
(seam/load.rs:58–75,116–136, plan/inputs.rs:17–23). I discarded a pull. Next step had neither value
nor read. Another Load accepted those bytes without issuing anything (Z3–4). Use the same non-copyable token
bound to its origin. Internally `after(None,…, |_| {})` on a fresh slot with no other holder left my
core Pending without a producer (Z6, C/reads.rs:15–32,56–63). Make registering the first waiter enqueue its maker
in the same operation or cancel on unwind. Hide Slot.value and route every completion through land
(C/coverage.rs:55–59,68–87). This was a direct core API probe. I saw no adapter do it.

**M · Key nested decodes too.** Two lists, offsets [0,1,2] at 0, two elements at 100, project both.
Two reads, two rows, **two calls** to the offsets array decoder promised once (Z25, plan.rs:502–512).
The element miss restarts offsets. Only cells are carried across that retry (P/lists.rs:87–124,
P/pages.rs:196–218, D/file.rs:303–316). Give a whole leaf its own result slot in scope. For a selective
decoder include the selection or prove a superset before slicing. A byte key cannot distinguish the two.

**M · Count distinct obligations.** In the public core I settled and delivered two new stretches
both 0..4 against one page 0..8. It published once and ended successfully, missing 4..8 (Z11).
OnceLock protects each instance. Page and scan both subtract lengths (C/coverage.rs:18–41, C/mod.rs:139–153).
Make only a scan-owned partition yield a linear interval, consumed by settlement then delivery.
Split or close the suffix through that partition, including address holes (D/decide.rs:84–101).
Keep separate facts for coverage, pending outputs and last use. Derive all three from the same intersections
instead of counting again at layout, strip construction, Emit and retirement (D/file.rs:134–141,162–177,372–380,
D/reduce.rs:135–143). Give each test or advice join its own one-shot completion, replacing the reused
`missing` and sentinel (D/decide.rs:14–17,68–72,102–126). The two gate arrivals should have different
consuming methods. Two identical signals now also open the gate (D/decide.rs:6–12, D/mod.rs:280–284).

**M · Readers.** DuckDB can refill forever to one stale sample if tasks run inside submit. Both adapters
can spend the sole demand notification on a task already returning None (U/readers.rs:105–119,145–157,
F/host.rs:115–121,151–156). Take A:3–7 and update host-io.md:47–49. Reserve one finite batch, remove
each queued call **before** asking, release on abandonment. Only the core counts issued reads (K:85–94,
D/io.rs:76–85,134–143). A reversed each ordering to fail a test and reports 45/45 repaired HTTP runs.
L · Keep DuckDB local on workers. Tasks cost 33–74% warm CPU for <1% byte change (A:9–16).

**M · Can “how many” be an invitation to try up to N times (J66–67, H:352–359, host-io.md:12–14)?**
65→1 above needs no race. D/io.rs:81–99 counts spans before cancellation and joining. Ask remembers
unspent calls (C/ask.rs:9–28) while hosts independently remember coming calls. Offer one shared helper
for the finite batch. Replace the watermark with arm, recheck the level, wake on change. Count only
fundable candidates or return armed None on refusal. Retrying while a denied span counts would spin.

**L · Preserve two real distinctions.** Core work ending can precede drained output (C/mod.rs:139–145,
D/mod.rs:7–32,334–351). Keep Outside as sole public result. DuckDB merging can outlive both. S · Put
its active count in a guard carried across Blocked, replacing paired edits of local.reducing and active
(U/next.rs:338–361). Keep a test maker independent of output coverage. It takes undecided neighbours
conservatively (J83, D/decide.rs:62–72, D/file.rs:283–289, D/advice.rs:51–55). M · Restrict coverage waits
to output makers. Otherwise a predicate waits on the page it must decide. Make delay enqueue
the gate itself so a forgotten push cannot strand a live wait (C/reads.rs:54–63, D/mod.rs:304–308).

## The feed rule worth keeping (R60–69, as amended by T7–18)

**M · Fix choice before feed.** Exact test wins first, only then may its map compete. Advice keys
can already be offered (D/decide.rs:25–34,49–60, D/evidence.rs:149–183, P/planning.rs:25–53).
T47,54 shows V-C23 at 671.8/666.9 MB vs base 371.6/438.5. In X20–38 LIKE left six and the bound left zero.
Take X's cross-test comparison including recipes for pending bounds. Learn once over the selected map
range. X52–60 gives C23 867→392 MB, C24 150→77 with equal hashes **against 705b388d8**, no combined
result. Still 183 vs 130 URL pages and 12.4 MB gaps in winning files (X40–50). Price distinct avoidable
bytes after likely joins, plus decode saved, less proof cost and exposed wait. An issued read has delay
but no savable bytes. Currently unlanded counts again, even for refinement (D/evidence.rs:15–19,126–142).

**M · Feed rules 1–4 need a drain estimate.** D/mod.rs:213–245,315–319 adds one read per missing turn to
uncovered worker time divided by work per landing, clips by slots and subtracts flights. But W is configured,
stock counts runs, a single run can feed several seats, claimed pieces disappear, planning is excluded, and the
same deficit then counts spans and stretches (C/mod.rs:80–85,205–215, D/file.rs:212–218,248–252).
Delay is completed mean wait alone (K:129–132), despite R61's age and movement terms (T10–12).
A single worker drove the 128-seat memory example. Poll takes output, tries planning then takes FIFO, with
no persistent role (D/mod.rs:285–331, P/mod.rs:45). Where are J35–38,58–62's claims and host backlog?
Keep one rule per stage. Refill if its usable work will drain before replenishment. Include already
claimed production once at expected arrival. Reserve the next turn for each active consumer, only
surplus hides delay. Follow output demand back through runnable work to reads to planning. Keep roles
until idle or the saving pays for moving. Reading stays a host pull. T7–9 supports ready and reserve
(165→212 and 114→168 reads without them). The cap before the first hint (55→72 MB without it) repairs blind
speculation. Fold it into one regret window, since any first generation currently lifts it (D/mod.rs:179,231–235).
S · J13–15 would start a second test on idle. The strip has one missing count and one trial (D/file.rs:27–32,
340–367, D/decide.rs:51–73). Keep one exact test until a second can independently pay and retire.
S · Derive queued work from the same range union. Queue length counts keys, bytes sum queued pieces,
and wait_bytes subtracts that sum from a physical trip (D/io.rs:55–60,123–142, D/evidence.rs:69–73).

**S · Feed rules 5–8.** Publish a refill together, stop at cancellable boundaries. Pull one as above. Bridge
only while the next setup saved pays for extra bytes and no earlier need goes late. Contiguous neighbours
can extend a read to the u32 limit (D/io.rs:103–132, K:123–135, J69–70). One stretch or zero gap cost V-C20
2,512 or 4,700 vs 1,588 reads. Leave separate reach, age and planning surcharges out pending a
straggler test (T10–12,72–74). Measure refill delay directly. **S · Feed rules 9–10.** Allow speculative bytes
only against imminent starvation when exposed wait saved beats expected waste. Decode output on
coverage. Split only for net critical path savings including export and merge (J48,70, T13–18,65–68).

### All twelve assumptions (T20–29). Need means the decision survives, patch means its cause should go.

|Row|Verdict and replacement|
|---|---|
|4|S · Need feedback, including at one seat (N10,67). Retain doubling/halving as a probe, grow for useful work, shrink on demonstrated waste. The configured-seat floor and growth even on head success patch missing idle demand (D/mod.rs:119–121,271–274, D/reduce.rs:145–151). Keep the idle exception, no reset on every bound (J39–42, B62–70).|
|10|S · Patch. One empty sample vetoes a whole offer for that sample history (D/decide.rs:25–34, ledger.rs:226–231,250–258). Default to waiting, then price waste per input. Trace who releases seed 50's reread block before assuming that delay fixes reuse (T13–15, R95–98).|
|18|S · Need a first split. Seats when short of work is a guess sensitive to the first wave (R90–101, N59–66). Replace fastest-ever group rate and time until repoll, which includes host pauses, with recent work and merge cost (ledger.rs:259–262, D/reduce.rs:7–24, D/mod.rs:288–295). P-T1 still hands over 620 vs 196 partial rows (T65–66).|
|19|S · Need an export bound. 64 Ki rows sets a minimum on the slice cap after evaluation (policy.rs:24, H:119, F/exec.rs:211–216, D/reduce.rs:70–80). Use host batch and measured conversion cost within credit. Whole stretches raised peak (N25).|
|24|S · Need a first suffix with retry. Learn from footer lengths. Why does 64 KiB also limit legal trailer width (plan/inputs.rs:25–29, plan.rs:49–56, `crates/scandal-next-format/src/routes.rs`:143–168)? Separate the format minimum.|
|27|L · Host optimizer prior only. Rounded-up fifth for filtered single files, unknown for directories. No join evidence (F/stats.rs:15–26, R102–103).|
|28|S · Patch. Marginal product times address distance prices even 2^40 directory holes (D/mod.rs:204–211, plan.rs:698–714). Use conditional joint observations over real rows, unknown files cost speculative slots. Raw passed-so-far also lost (N34). Only rank ends a prefix (D/mod.rs:254–265, D/tests/feed.rs:48–82).|
|29|S · Need exploration. Half in one pseudo-row fades (ledger.rs:226–231, R102–103). Fix sample identity first. Exact tests always publish generation zero, maps use a live generation even when it changed during the read (P/planning.rs:56–61, D/evidence.rs:158–165,198–205,228–230). Carry the evaluated version.|
|34|S · Patch. One partition for every winner set also starts cold demand at one even across files (F/exec/topk.rs:81–93, D/mod.rs:221–235). Let distinct winning pages feed the normal host limit.|
|35|S · Patch. Generate addresses for selected rows inside reduction using the same runs as H:186–192. Fixed 64 Ki leaves can touch 655,360 rows for ten positions (F/exec/reduce.rs:76–109, R107–108).|
|45|L · Inline two affects allocation only (plan.rs:282, N51).|
|46|S · Patch. Keep a dependency per relevant column. Drop first hint ID, ignored at release, all usable hints apply (D/mod.rs:116–118, D/decide.rs:81,102–126, D/file.rs:369–375, D/advice.rs:57–70).|

**S · Also T30–31.** Require host capacities explicitly. Defaults 33/42/48 are 1 GiB/8/1 (H:121–136).
DataFusion gives an unlimited cursor usize::MAX despite host-io.md:32–33 (F/host.rs:62–69). DuckDB's
quarter per scan is an estimate (U/next.rs:296–315). L · Keep 36 with host fairness, eight steps for
one, yielding each loop with several cursor partitions (F/host.rs:22,181–196,208–212).

## What readers can stop learning, in order (rechecked rounds/owner-out.md:55–76)

1. **S · Two scan engines and two ways to pull.** Keep Present as control until the nine gaps and independent oracles are covered (T82–85, rounds/joined8.md:7–9). Then one Scan, explicit next_read, no Side/Hand/Of, Lookahead or step read budget. High migration and coverage risk. The cursor now honors max_reads by offering one (H:53–69,100,205–208,294–328,421–431).
2. **M · Recovering scope from pointer identity and five places to look for a value.** Keep Cell as immutable recipe. Intern one slot per scoped key for bytes, cells and selected decodes, with strong holds at declared scopes. Shared lookup and insertion even take separate locks, allowing rival makers (D/plan.rs:12–40,81–107, P/pages.rs:22–34,74–85). Extra slot metadata, high alias and lifetime risk.
3. **M · Separate bind and reader protocols.** One pull token and notification discipline for Load and Scan, including bootstrap. Keep bind's overlap subtraction (seam/load.rs:58–75). Medium API risk and a token per read. S · One image driver through Scan (P/mod.rs:47–65, `crates/scandal-next/tests/support/image.rs`:36–84), low risk after porting direct callers.
4. **S · Multiple prices for the same choice.** One comparison of marginal work for map, refinement, exact and zone answer (D/file.rs:97–115, D/evidence.rs:126–142,149–183, P/planning.rs:18–53). More bookkeeping, medium ordering risk. Preserve must_follow and separate physical link samples from CPU recipes (K:96–118, ledger.rs:222–231).
5. **S · Hide Packed vs Unopened behind one format description.** Derive required structure vs payload from dependencies, preserve optional finer alternative. Literal substitution failed indexed files, derived path cost extra Q6 instructions. High risk (rounds/packedspike.md:3–14,20–29, plan.rs:551–560,621–625, P/pages.rs:118–125,159–162).
6. **S · Type and metric wrappers.** Parameterize core by error and byte types, slice in device. One Estimate and one Stats snapshot with unavailable fields explicit. Retire join-counts alias. Low semantic risk, downstream churn (C/../seam/mod.rs:8–41, seam/mod.rs:13–41, H:141–149,249–288, D/records.rs:56–68, `crates/scandal-next-vortex/Cargo.toml`:10).
**L · Don't merge gathering with cached predicate hits** (P/planning.rs:75–107, D/advice.rs:25–45). They return different values. Flight now lands directly and a failure after DONE is ignored (D/io.rs:25–52, C/mod.rs:125–136).

## Who gets surprised

- **M · Format.** Input type silently chooses payload vs metadata, guards become packed. Listings below a file are rejected. Show these at declaration (`crates/scandal-next-format/src/routes.rs`:44–51,70–96,119–123, P/pages.rs:340,514). Both SQL hosts fetch by local number despite H:214–219. Resolve or reject shadowing before indexing (F/host.rs:125–135, F/files.rs:181–185, U/next.rs:237–244, U/readers.rs:90–95). SQL reachability untested. DuckDB uses the handle index as revision. Keep this identity scan-local (U/next.rs:218–225, plan/objects.rs:9–10).
- **M · Host.** Arm before step, latch even during the call, no callback reentry. An excess worker can panic in seat() before step can report exhaustion. Return Option at acquisition (H:105–114,331–336,406–430). Mixed DataFusion queues a formed local span on the blocking pool. Dispatch by resource before pulling. Distinguish an already attempted NOWAIT suffix (F/files.rs:148–151,181–185,206–213, F/host.rs:92–108,123–135).
- **S · 10,000 files.** One schema footer still means all opens or HEADs via try_join_all and retained handles. Even are_local walks every local file per reader. DuckDB snapshots all too (F/table.rs:54–59, F/files.rs:99–115,131–146, F/host.rs:93,123, U/next.rs:92–127). Cache locality, page the directory, bound opens independently, preserve revisions. Group arrays are eager, footer lead capped at workers, planning advances in order (D/plan.rs:163–181, D/mod.rs:136–139,211, D/file.rs:71,232).
- **M · Object storage.** Revision includes last_modified but GET checks tag, version and size. With neither validator a same-size rewrite can pass. Require pinned versions or an immutable-source contract (F/files.rs:111–114,191–202). S · Equal-sized samples imply zero fitted setup even remotely (K:48–55,139–142,215–222). Keep uncertainty until size varies. P-top ×1 still reads 85 vs 62 MB at added latency (T72–74).
- **M · 128 workers.** Shared history, want queue and landing sums serialize per scan. I parked every seat on one four-row page, landed it, then drove seat 0. Peak broadcast callbacks in one step rose from 1 at two seats to **127 at 128** (Z27–28). DataFusion maps each ring to notify_waiters (D/mod.rs:198, D/io.rs:108–143, K:96–99, C/mod.rs:107–119,228–229, H:326, F/host.rs:55). Shard wants by object, fold seat samples, broadcast once. Compare wakes, lock waits, CPU and reads with real 128-way polling. Sequentially stepping 128 seats and the discarded model establish no scaling result (D/tests.rs:213–234, J98, B39–48).

## Owner check against the cursor at this revision

|O line|Status|Evidence and questions for the owner|
|---|---|---|
|1–6|held L|O3 governs this review. O1–2,4–6 are heading, blanks and table furniture.|
|7|broken M|Must every nested decode have its own reusable key, including the resolved revision, even across retries (P/lists.rs:93–114, D/plan.rs:81–98)?|
|8|partly M|Formats can hold cells (plan.rs:562–563). Can the engine reject scopes below files or reinterpret inherited ordinals (P/pages.rs:340,514, D/plan.rs:53–60)?|
|9|held L|Typed synchronous dependencies, codecs and evidence. Engine chooses refinements (plan.rs:112–138,335–344,463–472, D/evidence.rs:126–142).|
|10|partly M|Can spare seats justify offering keys before elimination or reading beyond a settled LIMIT (X20–29, D/io.rs:71–72,120)?|
|11|partly M|Is a ready run an adequate unit when its pieces, current takers and host output backlog differ (C/mod.rs:80–85,205–215, D/mod.rs:221–245,292–297)?|
|12|partly S|Hosts drive I/O (host-io.md:24–31,41–53). Is DuckDB's Unix change-time lookup via std::fs with an identity check allowed (U/next.rs:50–62)?|
|13|broken M|Should the pull rule include binding and mixed local reads (seam/load.rs:116–125, F/files.rs:181–185,206–213)? May we correct J49 and host-io.md:19–20 to charge on pull?|
|14|partly M|Slots are enforced (D/mod.rs:235, D/io.rs:108–138). Can one exemption fund every neighbour or each scan claim the whole host budget (D/mod.rs:181–204, F/host.rs:62–69)?|
|15|partly S|Depth adapts. Are implicit eight slots, one winner seat and worker-limited footer lead legitimate host limits (H:126–130, F/exec/topk.rs:83, D/mod.rs:211)?|
|16|broken M|Can fixed poll priority and transient askers satisfy steady roles, or should a seat remember its role and hosts receive I/O demand separately (J61–69, D/mod.rs:285–331, P/mod.rs:45, A7)?|
|17|partly M|Do refinement, map, exact and aggregate purchases have to compete together before any avoidable byte (D/evidence.rs:126–142,149–183, D/file.rs:97–115, X31–38)?|
|18|partly M|Coverage fires, but can an unpriced advice dependency withhold covered payload entirely (J16, C/coverage.rs:33–50, D/decide.rs:122–134, D/file.rs:257–269)?|
|19|partly S|Can survival history alone authorize early payload without checking dryness? Speculative wants skip decode (D/decide.rs:25–34, D/evidence.rs:108–117).|
|20|held L|Dict owns codes and values plans (plan.rs:237–238).|
|21|held L|Deletes owns child and deletion plans (plan.rs:244–246).|
|22|held L|Validity owns child and flags plans (plan.rs:241–243).|
|23|partly S|Zone partials work (D/plan.rs:222–278). Must even residual-filter aggregates be visible as non-executable intent (F/exec.rs:253–258, `crates/scandal-next/tests/contracts/aggregate.rs`:82)?|
|24|partly M|Do masks suffice while nested dictionaries need both inputs, element proofs are missing and projection runs on the assembled batch (P/pages.rs:535–549, P/lists.rs:137–156, D/reduce.rs:49–72, rounds/joined8.md:9)?|
|25|held L|Both hosts pass supported project, aggregate and unnest programs (F/exec.rs:161–169, U/next.rs:145, U/../table_function/init.rs:259–278).|
|26|partly S|Goals and polling are explicit and synchronous. Should blocked transitions also be visible instead of boxed resumes and bit protocols (lattice.rs:20–24, C/reads.rs:9–31, D/decide.rs:6–12)?|
|27|broken M|May correctness rely on callers pairing leave, minting disjoint stretches and returning the right bind span (H:400–403, C/coverage.rs:18–41, seam/load.rs:123–136)?|
|28|partly S|Do T's omission trials suffice while delayed P-top regresses and C23 still reads extra early pages (T10–12,72–74, X40–50)?|
|29|held L|Paired SQL and replays on Parquet and Vortex, answer checks (T33–54).|
|30|broken M|Are per-scan serialization points acceptable without a 128-worker contention result (D/io.rs:108–143, D/mod.rs:198, K:98, J98)?|
|31|partly S|Do shrinking unclaimed prefixes count when stretches follow the fewest pages and an expensive single decode stays whole (J4–5,79, P/planning.rs:9–16, P/pages.rs:203–216, C/mod.rs:207–215)?|
|32|held L|Adversarial proposals and small real replay after rejecting model fit (J3–5,78–85, B39–48).|
|33|held L|No new on-disk prerequisite. Unindexed Parquet and ordinary Vortex layouts exercised (`crates/scandal-next-parquet/tests/differential/serial.rs`:19–45, `crates/scandal-next-vortex/tests/differential.rs`:64–79).|
|34|broken M|Should authors have to predict which scope shares a parse, and which delayed description admits an optional alternative (P/pages.rs:74–85,118–125, plan.rs:551–560,621–625)?|

**Checks.** Ohm, locked, SCANDAL_CASE_COUNT=2000. Local scratch under `/mnt/nvme/sn/tmp/archrev-e4c96b3bd/`.
Lattice 44 passed including four generators, contracts 54 passed / 8 ignored, core 8 passed (lattice.log:84–89, contracts.log:106, core.log:55).
Ten diagnostic probes print observations (check.rs:141–330, results.log:3–31). No new SQL, timing, live store, Loom, 128-thread or combined X+A runs.
