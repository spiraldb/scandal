**Keep the single owner. Reduce the work inside its transitions before porting.** The largest risk is that a wide scan repeatedly examines every column under the one lock. The second is that dispatch can outrun the evidence that would cancel it.

Reviewed `ngates/sn-scenarios` at `f96eeb8e`, read-only. D52–D53 are on the local `ngates/scandal-next` branch (`docs/next/BOARD.md:920–926`). Paths below are relative to `crates/scandal-next-core/src`. **Read** means verified in code. **Inferred** means arithmetic or predicted behaviour, without measurements.

**1. A batch costs quadratic work in its width. High confidence.**  
Read. `tie` searches earlier wants for each span. Each queued run's urgency scans the wants twice, for readiness and its own class. Launch and arrival each recompute readiness before and after changing each run (`file.rs:107–115`, `answers.rs:23–38,91–118`, `table/change.rs:76–90,194–201`).  
Inferred. For 100 distinct required runs, those loops alone visit 4,950 + 20,000 + 40,000 entries per batch. That's 65–650 million visits across the requested scan.  
Compute readiness once per affected job. Launch cannot change it. Bind sorted spans in one pass.

**2. Sharing a dictionary can multiply that cost. High confidence.**  
Read. Changing a consumer refreshes its makers recursively. Each queued maker run walks all its consumers, recomputing their readiness. Refilling refreshes both old and new makers, even when identical (`table/change.rs:52–69,187–201`, `answers.rs:91–118`).  
Inferred. Add 64 consumers with 100 wants each to one already queued dictionary. Its urgency alone examines 208,000 consumer wants. A shared dependency diamond repeats paths.  
Refresh each affected maker once per transition. Stop descending when its standing hasn't changed.

**3. Dispatch does expensive work even when it cannot issue. High confidence.**  
Read. `join` builds a vector before asking the bank, searches it linearly for every neighbour, and walks it again. A refusal discards the result. Every successful singleton also builds a second vector in its flight (`issue.rs:46–64,71–100`, `table/change.rs:82–85`).  
Inferred. Joining 100 adjacent runs from the left takes about 10,000 membership comparisons. A full device can make every arriving worker repeat them.  
Walk each direction once. Move the resulting vector into the flight. Avoid allocating for a singleton. `retie` also clones the entire wants vector unnecessarily (`table/change.rs:131`).

**4. More workers can buy almost entirely empty steps. High confidence.**  
Read. `report` and `step` share a lock section but each closes independently. A changed first offer drains every sleeper. The bank independently drains every slot waiter on one landing (`owner.rs:18,92–95,122`, `settle.rs:149–164`, `bank.rs:176–182`).  
Inferred. The reporter can take its sole new job before unlocking. All 63 sleepers then wake for nothing, take 63 lock sections and perform 1,953 comparisons rebuilding the sleeper list. Overlapping lists can emit 126 wake entries.  
Compare offers once across the whole section. Preserve broadcast where progress depends on an arbitrary worker returning (`docs/next/rounds/wakecount.md:19–23`).

**5. More read capacity defeats pruning. High confidence.**  
Read. Every issuable read precedes CPU work, including speculation. The only exploration throttle counts started jobs. There is no adaptive byte target or preference for applying newly arrived evidence (`owner.rs:74–86`, `issue.rs:30–64`, `state.rs:45–48,62–64`).  
Inferred. One rejecting `News` and 99 separate speculative spans can cost one read with a synchronous single-read caller, or 100 with sufficient slots. Extra workers can produce the same effect.  
The false assumption is that an available slot means another read pays. Apply evidence that can withdraw work before buying speculation.

**6. More memory can buy useless bytes, while scarce memory can strand evidence. High confidence.**  
Read. Joining takes every affordable gap. Two eight-byte spans separated by 16 bytes cost 16 bytes with a 16-byte budget and 32 with a 32-byte budget, even with two free slots (`issue.rs:46–59`, `bank.rs:166–168`). Price the request saved.  
Read. `News` alone blocks for priority, but debt follows only `Must` edges through makers (`answers.rs:79–85,127–130,153–160`).  
Inferred. A head explorer waiting solely on a shared zone map larger than available memory can get `NeedMemory` forever, even on debt. Let it decline the optional proof. A fixed `keep` can retain the very bytes it needs (`file.rs:150–159`).

**7. Tightening bounds can serialize work and increase reads. High confidence.**  
Read. `issue` walks past every stale run, deduplicates jobs by linear search, then discards that list if it issues anything. Otherwise `take` hands out the entire list outside the packet budget (`issue.rs:30–43,116–133`, `owner.rs:80–86`).  
Inferred. With 1,000 live stale batches of 100 runs, one step can perform 50 million comparisons. Two adjacent jobs formerly joined become two reads if only the first needs rechecking and survives.  
Stop at the first blocked urgency and bound rechecks by the ordinary packet rule.

**8. Several transitions scale with unrelated state. High confidence.**  
Read. Under LIMIT every close, including idle steps and arrivals, walks the entire output order, twice if unordered (`settle.rs:97–115,149–152`). Trim when successful output changes the reachable prefix.  
Every `fly` counts all scans ever opened at the bank, including ended ones (`bank.rs:71–74,150–157,194–199`). `stuck` can scan the flight slab's historical capacity (`settle.rs:136–138`, `ids.rs:109–114`).

**9. `table/` owns the indexes, but its interface still permits incomplete changes. High confidence.**  
Read. `add_run` creates an untied run, `land` removes a flight before its runs change, and unrestricted mutation closures expose `Entry` and `Run` (`table/change.rs:18–50,76–91`). `audit` checks the maker's role and run's owner, without checking the requested name or span (`audit.rs:39–54`).  
Make tying, launching and landing complete table operations. After binding, retain `Kind` and `Source` alone. The stored `Want.key` is never read again. Delete `Source::Nothing` by returning the filing fault immediately (`table/mod.rs:84–97`, `file.rs:107–137`).  
`Run.key` duplicates dispatch urgency for removal. `Flight.joined` genuinely records history after withdrawal. Replace `rechecks` plus `judged` with `Option<u64>` (`table/mod.rs:26–28,107–130`).  
Delete `DEPTH = 16`. A valid chain of 17 makers can lose its only dispatch path and appear stuck. Audit shares the same cutoff (`table/mod.rs:140–141`, `answers.rs:91–105`, `audit.rs:123–128`).

**10. The port needs four things the current contract leaves to convention. High confidence.**  
- **Shell.** `Issue` is copyable, `Task` cloneable, and report checks only `Out`. An old duplicate report can meet a later outing of the same job. Enforce consuming, owner-bound tokens in the shell (`work.rs:115–135`, `owner.rs:267`, `ids.rs:98–106`).
- **Wide batch.** All `Must` inputs form a barrier. Incremental processing through `News` can require 100 returns and 5,050 input positions. `have` supplies whole read values without their spans, so the payload must preserve the mapping (`work.rs:69–84,120–126`, `issue.rs:152–165`).
- **Large explorer.** Packet cost limits selection between jobs. A million-row zone walk receives no exploration goal and cannot publish a prefix until it returns. One report can create arbitrarily many batches despite `ahead` (`work.rs:65–84`, `file.rs:30–48`, `state.rs:45–48`).
- **D47.** `Lacks` can split a batch, but its new remainder cannot inherit a private flight. Nor can an explorer retain a shared recipe without authorizing reads once filed. Give both halves a shared handle before the cut and make holding alone inert (`work.rs:13–20,73–76,97–106`, `file.rs:110–115`, `docs/next/one-owner.md:91`).