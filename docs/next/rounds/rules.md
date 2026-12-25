# Keyed work contracts

`SCENARIO_CASES=20000 cargo +ohm test -p scandal-next-core --no-fail-fast` (seeds 0–19999).
The original 20,000 generated pairs passed. Only `contracts::generated_contracts` failed,
4,517 of 20,000 additional scans. The naive reference passed every seed.
Replay a failure with `SCENARIO_SEED=N cargo +ohm test -p scandal-next-core --test scenarios contracts::generated_contracts`.
Counts below are failing scans, followed by the first replay seed.

| Rule | Trial | Planted mistake caught | Present core |
|---|---|---|---|
| 1 | Collision | Reused a different recipe's result | First result twice, 646 at 0 |
| 1 | Repeat | Computed per request | Pass together and after release |
| 1 | Overlap | Read intersection twice, ignored revision, sliced from zero | Joint pass. In flight 646 at 4, landed 645 at 5, both reread |
| 2 | Shrink | Returned the original mask | Pass for evidence, deletes and bound with caller-supplied identity |
| 3 | Page | Reopened on the right | Pass before, during and after opening |
| 4 | Failure | Waited forever on required failure, surfaced optional or late error | Pass including withheld sibling, exact fallback and ordered limit |
| 5 | Retry | Forgot refused work | Pass on grant, new head asker and head advance with host debt |
| 6 | Last | Ignored sole landing or ended before it | Pass with rows or none, even with abandoned I/O outstanding |
| 7 | Close | Issued after pruning or closed twice | Pass including speculation issued before closure |
| 8 | Abandon | Discarded unwatched landing | Different parser rereads same bytes, 645 at 22 |
| 9 | Leave | Retained unused or dropped live allocation | Running consumer pass. Idle 8 bytes stay until scan end, 645 at 24 |
| 9 | Pressure | Evicted live allocation | Idle 4 bytes block 4-byte read alongside 8 live, 645 at 25 |
| 10 | Divide | Inverted worker test | One passes. Two to eight get one whole piece, 645 at 27 |
| 11 | Join | Woke on partial input | Pass, at most one sleeping worker wake for 105 columns |
| 12 | Dictionary | Waited for last sibling | Pass in the dictionary landing's turn |

`contracts::reference_contracts` and `independent_faults` keep the planted failures executable.
`value_orders` covers every worker order for repeat, shrinking and page cuts, plus forward and
reverse 105-column arrivals. Generated cases vary widths, masks, cuts, landing and worker orders.
The catalogue cycles through 31 variants, so these counts measure coverage, not production rates.

The bridge represents revisions by object numbers, slices returned backings and supplies selection
and page identities. Empty closure is visible through the rejecting format call, nonempty through
delivery. The current API cannot declare a local scope or offer a legal cut for automatic division.
Leave without a running consumer measures retention past the declared row boundary. Divide counts
concurrent calls on one expensive piece. These gaps need a rerun with native scopes and cuts.
No replacement core, real formats or performance measurements were tested.
