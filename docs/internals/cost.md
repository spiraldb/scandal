# One price for every decision

Most scan engines govern optional work with separate rules and thresholds: read a page index below 10% selectivity, check a Bloom filter on equality, push a runtime filter when a join build side is small. Each threshold bakes in one machine and one storage tier, and separate rules cannot compose. A Bloom filter rule cannot tell whether a Bloom filter beats reading a dictionary page, running another filter first, or going straight to the data.

ScanDAL prices every optional step in one unit: expected nanoseconds of scan time. Filter order, optional metadata, layout refinement, and speculative fetches all compete on that scale inside [`File::pick`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/price.rs), driven by the live link and measured compute rates.

## What a step costs

Every step spends scan time in three ways: transfer, CPU, and the uncovered share of its wait.

Transfer is unread bytes divided by the link's measured multi-stream throughput, plus per-read handling overhead divided across active workers; resident bytes cost zero. CPU covers decoding pages, evaluating expressions, judging metadata, and host delivery, divided by `active_workers = min(workers, open_stretches)`. With eight threads and two stretches left open, CPU divides by two rather than eight.

The uncovered share of the wait is what adapts one model across storage tiers and concurrency levels. A 30 ms round trip on object storage is expensive when the scan would stand still and cheap when other reads fill the link. For a fresh read, ScanDAL scales latency by the larger of `1 / open_stretches` and `slots / link_depth`. With one stretch left, a fresh read stalls the scan for the full round trip; with a hundred stretches open on a sixteen-deep link, a single-slot read holds one-sixteenth of the pipeline. If a read is already in flight, transfer is paid and only the remaining wait since issue counts.

Adding transfer, shared CPU, and the uncovered wait gives a step's expected scan time:

```text
step_cost = transfer_and_handling
          + cpu / active_workers
          + remaining_wait * max(1 / open_stretches, slots / link_depth)
```

Link latency, throughput, and parallelism come from [`Link`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/link.rs), fitted online from completed reads. For speculative companion reads on projected columns, ScanDAL also subtracts latency already covered by in-flight transfers or worker CPU, pricing companions only against exposed wait; see [I/O scheduling](io.md).

## Ordering filters

ScanDAL splits each file into stretches (usually one page of the coarsest tested column). Each undecided stretch faces a chain: the pending filter conjuncts followed by delivery of the projected columns to the host.

Filters pay two costs that shrink at different rates. Reading and decoding a column page, with its wait share, is paid per page and vanishes only when earlier tests clear the whole stretch to zero rows. Predicate evaluation and downstream delivery are paid per row and shrink with every row removed. A uniform filter cutting 90% of rows still leaves roughly 2,000 survivors on each 20,000-row page, sparing 90% of downstream row evaluation and none of the downstream page reads.

Shared inputs are tracked by identity and paid only at their first use. Two conjuncts on one column share one read and decode, a filter on a projected column pays part of delivery early, and a file-wide dictionary amortizes its bytes across the stretches still unvisited in that file.

When inputs are disjoint, nothing is guarded, and whole-stretch clearing equals row cutting, sorting by cost over the fraction of rows removed is optimal. Otherwise, [`finish::rank`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/finish.rs) inserts each conjunct before delivery where it minimizes the expected cost of the chain. Fallible conjuncts such as division or narrowing casts stay behind every earlier conjunct that might guard them, so `b != 0` always runs before `12 / b > 1`; see [The evidence lattice](evidence.md).

Take one 20,000-row page of `orders` on an assumed 30 ms, 1 GB/s object store with 10 stretches open and link depth 10 (3.0 ms of wait per fresh slot). With `day` already proved `in`, suppose the remaining filter is `status = 'refunded' AND note LIKE '%chargeback%'`, projecting `customer` and `amount`:

- `status` (20 KB, 1 slot): 3.02 ms page work (0.02 ms transfer, 3.0 ms wait) and 0.1 ms row evaluation.
- `note` (12 MB, 1 slot): 17.0 ms page work (12.0 ms transfer, 3.0 ms wait, 2.0 ms decode) and 3.0 ms row scan; clustered to cut 95% of rows and clear 95% of pages.
- Delivery (`customer`, `amount`, 160 KB each, 2 slots): 6.32 ms page work (0.32 ms transfer, 6.0 ms wait) and 0.2 ms row work.

| `status` behaviour (assumed) | `status` then `note` | `note` then `status` | Winner |
| --- | ---: | ---: | --- |
| Clustered: 60% row cut, 60% page clear | 11.25 ms | 20.29 ms | `status` first |
| Scattered: 80% row cut, 0% page clear | 21.04 ms | 20.47 ms | `note` first |

In the clustered case, the more selective filter runs second: `status` clears 60% of pages for 3.1 ms and avoids 60% of `note`'s 20 ms cost. In the scattered case, `status` cuts more rows (80%) yet clears no pages; `note` still pays its 17 ms page read every time, so `status` saves 2.4 ms of row scan for 3.1 ms spent, and the order flips.

## Buying evidence and refining layouts

Before running the head filter, ScanDAL prices optional facts that could settle the stretch sooner: a cold page index (zone table), a Bloom filter, a sidecar index, or a dictionary page read ahead of its codes. Judging a conjunct against those facts yields evidence (`in`, `out`, or `maybe`), and [`finish::gain`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/finish.rs) weighs all three outcomes against the planned chain:

- On `out`, the stretch drops. For a required conjunct, that saves the chain up through that test (later steps would have been skipped by the test anyway). For an optional runtime hint not scheduled on rows, `out` saves the entire chain through delivery.
- On `in`, the target conjunct drops out, saving its exclusive reads, wait, and CPU while leaving shared inputs for remaining users.
- On `maybe`, the exact test still runs, yet any byte range already fetched (such as a dictionary page read ahead of codes) stays resident and is not paid again.

A proof costs its transfer, wait share, and judging CPU divided by the remaining stretches the map covers, spreading a row-group index or file dictionary across the stretches it serves. Joining an already-bought map pays only extra wait beyond the current step. ScanDAL buys the offer with the largest positive net saving and runs the head test otherwise; fallible conjuncts never bid. The same gain check prices optional file summaries for metadata aggregates and cold maps over list elements.

Refining a coarse column layout into finer pages uses the same trade-off. Formats expose natural boundaries as refinements, such as a Parquet column chunk before its offset index. When filters leave a strict subset of rows alive, ScanDAL walks the surviving rows at the average fine page width observed on earlier refinements (starting at 1), counting covered rows and contiguous runs of touched pages. Transfer scales with the covered fraction, while each run pays a fresh request's setup and wait share. ScanDAL refines whenever the index plus those fine runs costs less than reading the coarse chunk whole.

<!-- FIGURE refinement-coverage: Two horizontal bars for one 1,000,000-row coarse chunk of 50 fine 20,000-row pages, surviving rows marked. Top (clustered 2% survival in 2 adjacent pages): 4% covered, 1 run; index + 1 short read beats coarse. Bottom (scattered 2% survival across 30 pages in 18 runs): 60% covered, 18 runs; index + 18 setups loses to coarse. Caption: Coarse-chunk vs. refined-page pricing at 2% survival. -->

Clustered survivors touch a few adjacent pages in one or two runs, so refinement wins. Scattered survivors at the same selectivity span most of the chunk in many runs, and one coarse read wins.

## Learning as the scan runs

Every test, proof, decode, refinement, and host delivery records outcomes in a [`Ledger`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/ledger.rs).

Required filter tests start with a unit prior at 50% for row cutting and page clearing, so cheap columns go first and real counts soon replace the guess. Per-row CPU keeps the fastest observed rate separately for full stretches and filtered slices, keeping jitter out of the price and separating dense scans from sparse gathers. Clearing a stretch already narrowed to a small residual credits page clearing only in proportion to the rows that remained, so wiping out the last 10 rows of a 20,000-row page does not look like whole-page pruning.

Host delivery time decays by half on each returned batch, giving optional runtime hints ([runtime filters](runtime-filters.md)) an up-to-date downstream cost per row. Cold proofs also start at 50%, but only for the first buyer and stretches joining that shared map. Reserving a proof checks the exact history snapshot that was priced, so only one worker buys an unproven map at a time while peers see zero hits until it lands. When a dynamic condition such as a join or Top-N bound tightens, its ledger version advances and resets stale rates.

If a proof or runtime hint misses early, pure exploitation would abandon it forever even when later files cluster differently, yet constant retries waste time when it never helps. ScanDAL counts stretches since the last trial as forgone opportunities. Each stretch adds credit weighted by upside over total stakes, while the probe threshold grows quadratically in past trials and shrinks with past hits:

```text
credit = 1 + stretches_since_last * saving / (saving + risk)
debt   = (trials + 1)^2 / (hits + 1)
```

When no probe is in flight and `credit >= debt`, ScanDAL buys one trial. Probe zero starts at `credit = 1` and `debt = 1`; repeated misses push `debt` to 4, 9, 16, spacing retries quadratically so wasted work vanishes over a long scan. Cheap proofs with large upside recover quickly if the data shifts, and a single hit drops `debt` and hands control back to measured rates.

Although `File::pick` scores the whole remaining chain, [`File::choose`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/decide.rs) commits to one step at a time: a proof fetch or the head filter test. When it lands, ScanDAL updates the lattice and the ledger and runs the picker again on what remains.

```mermaid
flowchart LR
    C["choose(stretch)"] --> P["pick next step"]
    P -->|"proof beats head"| M["fetch & judge facts"]
    P -->|"head test wins"| T["read & test head column"]
    M --> U["update lattice & ledger"]
    T --> U
    U -->|"rows & tests left"| C
    U -->|"settled"| D["decode & deliver survivors"]
```

Reconsidering after every step lets a filter that clears 99% of rows, a dictionary that settles another column, or a runtime filter that tightens mid-flight redirect the next choice immediately.

## Where the model can be wrong

Estimates start wrong on short scans. One small file finishes before enough waves or stretches land to displace the priors, so the engine can read an unhelpful Bloom filter once or order two filters backwards on the opening page. Unlike the link and host-delivery trackers, filter and proof ledgers accumulate totals without decaying old stretches, so a mid-table regime shift moves averages slowly, though probing still lets a skipped proof recover.

Greedy steps are not an optimal decision tree. Ordering tests by insertion and pricing proofs against a fixed chain avoids searching every continuation branch, and shared maps amortize simply over remaining stretches, keeping planning cheap at the cost of occasional regret on tangled multi-column filters.

Finally, the chain multiplies survival rates as if conjuncts were independent. Positively correlated filters such as `country = 'US'` and `currency = 'USD'` break that assumption: whichever runs second cuts fewer rows than its standalone rate predicts, and if it always runs second its recorded rate understates what it would cut first.

None of these errors affects correctness. Because the evidence lattice is monotone and exact evaluation settles every remaining `maybe`, a mispriced decision only spends extra time or bytes. The rows returned stay right.
