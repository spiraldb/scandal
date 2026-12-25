**Keep independent scans. Share a memory account and a device, and let the host designate which missing input may exceed the memory target.** A hard limit needs an explicit refusal the operator can act on. No scheduling algorithm can guarantee both successful completion and an arbitrarily small hard limit.

## What I verified

References to `scan.rs`, `reads.rs` and other next-engine source files below are relative to `/mnt/nvme/sn/hostapi/crates/scandal-next/src`, on `ngates/sn-hostapi`.

- `Worker::step(clock, max_reads)` already returns a batch or a vector of owned reads. Dropping a read settles it as failed. Workers subscribe before stepping and all sleepers receive a notification (`scan.rs:54–67,102–153,391–400`).
- Memory admission adds reserved slots, outstanding exploration grants and finished ordered arrays. Both exploration and later stages exempt the first live task. Exploration can cut its first batch with unlimited credit (`scan.rs:741–807`, `explore.rs:243–248`). `Step::More` discovers additional dependencies, and `Ready` reports weight **after** opening (`plan.rs:27–33`, `resolve.rs:329–374`).
- The estimator belongs to the individual registry. Its sample uses bytes delivered during a read's lifetime and bytes outstanding at issue (`reads.rs:81–119,284–289,323–333`).

The merge experiment explains the impossibility precisely. At 3,072 bytes, the first retained batch leaves 2,048 for a required 2,192-byte read. Nothing can release memory. Three retained batches plus the last read cost 5,264. At 6,144, taking turns works (`docs/next/rounds/merge.md:67–89`). These are host-boundary measurements excluding several allocations.

## Proposed interface

```rust
pub struct Budget { /* shared accounting */ }
pub struct Device { /* slots and measured link */ }

impl Budget {
    pub fn new(limit: usize) -> Arc<Self>;
    pub fn set_limit(&self, bytes: usize);
    pub fn used(&self) -> usize;
}
impl Device {
    pub fn new(slots: NonZeroUsize, link: LinkEstimate) -> Arc<Self>;
}

// Config replaces memory and link
pub budget: Arc<Budget>,
pub device: Arc<Device>,

// Addition to Progress
NeedMemory { additional: usize },

// Addition to Worker
pub fn step_head(&mut self, now: impl Fn() -> u64,
                 max_reads: usize) -> VortexResult<Progress>;
```

`Config::new` supplies private resources. Memory and device ownership are independent. Two queries can share a disk while charging different pools. No shared task queues, object namespace, cells or in-flight reads.

### Memory and progress

Use a short mutex around the budget balance, limit and subscriptions. A private move-only `Charge` returns bytes on drop. Reserve once per grant or wave. Transfer credit into the slots that use it, returning unused credit on parking. Charge metadata when registered, including `More`. Account for coalescing gaps before issue, declining optional neighbours if necessary. Transfer physical credit into the backing allocation through its last alias.

Keep `Grant.goal` for lookahead. The amount available for a cut is real acquired credit. The 256 KiB initial region estimate is a sizing hint, never a minimum admission requirement. Let the head discover its actual first cut even with zero credit.

When a required head cannot grow, reclaim unused cells, run work that can free memory, then return `NeedMemory` if still blocked. Preserve the unmet need for retry. This precedes the current “live tasks wait for nothing” error (`scan.rs:702–709`). Optional evidence and speculation can decline immediately.

**A memory shortage alone never returns `Idle`.** A blocked input cannot silently depend on another input being consumed.

The merge drives missing heads fairly, stopping each at output. If none can advance and no completion can help, it selects one missing input and calls `step_head` until output or end. That call permits debt solely for the earliest task's indispensable dependencies, including subsequent stages and oversized pages. No speculation, extra batches or gap widening on debt. The permission lasts one call. No absent worker owns it.

A join selects its build side while that is the dependency. Iceberg's current position deletes already belong to directory-scoped cells (`docs/next/rounds/iceberg.md:29–39`). Keep them there. A future independent delete scan gets the same treatment as a build input.

With a hard ceiling the host spills, reduces fan-in, obtains more credit or fails. An opening whose previously unknown expansion cannot be funded must fail under hard accounting. A hard **allocation** bound additionally requires allocator mediation or advance size bounds. Today's codec contract cannot provide it.

`set_limit` changes subsequent admissions immediately. Existing charges remain valid. Trim unused retention, suppress speculation and report debt until usage falls. Terminal cleanup returns outstanding grants and drops owned data, including on cancellation. Flights, loaded values and exported aliases retain their actual charges until released. There is no fixed share to redistribute.

### Device and wakeups

Move the estimator and physical flight totals into `Device`. Acquire a slot atomically with committing each funded flight, subject also to `max_reads`. Never hold a slot awaiting memory. A flight owns its slot independently of `WeakHandle`, so completion, cancellation acknowledgement or drop returns it even after the scan disappears.

Use one host clock origin per device. Measure aggregate deliveries across scans. Keep consumption, batch sizes and selectivity local. Initially divide measured bandwidth among scans demanding transport for lookahead only. Test this against aggregate runway control. Avoid giving every scan the entire bandwidth-delay product.

Register weak scan notifications on failed resource acquisition under the same mutex as the check. Release detaches interested subscribers, then broadcasts outside all locks. Each notified scan wakes all its workers. Coalesce refunds per call. Remove ended subscriptions. Preserve the existing register-before-step protocol and terminal notification guarantee (`scan.rs:1012–1045`, `tests/ending.rs:86–99`).

The host must fairly offer available dispatch opportunities and settle accepted reads. No core can ensure progress against a host that indefinitely withholds either.

## Alternatives

| Approach | Verdict |
|---|---|
| Atomic total with reserved minimum per scan | Reject the minimum. A footer, dictionary, subsequent filter stage or page can exceed it. Reserving the worst case defeats sharing. |
| Several roots in one `Scan` | Reject. Independent schemas, limits, cancellation and output demand remain independent. The merge still pins its heads. |
| Host grants with `step` | Keep the host's dispatch bound and explicit progress permission. Per-call byte allowances alone lose track of retained allocations. |
| Static host division | Keep as a simulator baseline. It strands unused capacity, shortens lookahead and multiplies head exemptions. |

## Existing host obligations

The old engine shares `Arc<IoScheduler>` explicitly. It enforces global and per-object concurrency and an in-flight byte window, with per-object transfer estimates (`scandal/src/io/scheduler/{dispatch.rs:23–39,mod.rs:460–503}`). Cloned `SegmentBudget`s share active and resident charges, ranked progress, a speculative ceiling and an external hard accountant (`scandal/src/budget/segment_budget.rs:188–198,405–425,748–774`). Its backing owner survives export (`segment_budget/backing.rs:45–68`). Preserve that lifetime guarantee.

DataFusion optionally shares a runtime, scheduler, pump and cache. Standalone finite pools get task-specific accounting (`scandal-datafusion/src/provider/{config.rs:309–334,storage.rs:244–273}`). Reuse synchronous reservation growth and shrink semantics from `runtime.rs:81–106`. Newly decoded Arrow allocations, merge heads and join tables need host reservations too. Transfer ownership without double-charging aliased input.

DuckDB creates a scheduler per execution, optionally cloning a session budget (`scandal-duckdb/adapter/src/table_function/init.rs:279–296`). Its allocator is independent of its buffer manager (`adapter/README.md:11`). External decoded vectors need explicit buffer-manager integration or separately reserved headroom.

## Implementation order and estimates

1. `tests/sim/driver.rs` +100, new `shared.rs` +250. Establish the counterexamples first.
2. `device.rs` +115, `reads.rs` +35/−65, `policy.rs` ±15. Move measurement and slot ownership.
3. `budget.rs` +150, `resolve.rs` +80/−35, `batch.rs` +30, `explore.rs` +20/−15, `scan.rs` +105/−55, `handle.rs` +10. Delete duplicated memory limits, parked-grant `awaited` accounting and unconditional head exemptions. Keep `Starved`.
4. Next DataFusion `host.rs` and `exec.rs` +80/−35. Delete `MEMORY`, `READERS`, `reading` and `Slot` (`host.rs:15–18,60–95`). Add Loom models +100.

## Refutation study

Compare static division, shared admission and serial execution on the merge fixtures, skewed joins, deletes and competing queries. Sweep tiny budgets, oversized pages, limit reductions, one-slot devices, changing bandwidth, cancellation and retained aliases. Measure virtual elapsed time, starvation, reads, waste, peak live charges and debt.

**Reject the design** if a missing head under fair driving can reach a state with no runnable work, possible completion, actionable shortage or terminal result. Also reject any slot oversubscription, unexplained debt, leaked charge or row mismatch. Model refund versus registration and late token drop separately in Loom.

This is a read-only design assessment. Line counts are estimates, and the proposed study has not been run.