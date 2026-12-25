# Keyed work contracts

`SCENARIO_CASES=20000 cargo +ohm test -p scandal-next-core --test scenarios contracts:: -- --nocapture`
ran seeds 0–19999. The naive reference passed all 20,000 in `generated_reference` (43 variants).
The unchanged bridge uses the original 31 variants. Only `generated_contracts` failed, 4,517 of 20,000.
Replay either test with `SCENARIO_SEED=N` instead of the count and its name after `contracts::`.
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
| 11 | Join | Woke on partial input or missed final wake | Pass, exactly one sleeping worker wake for 105 columns |
| 12 | Dictionary | Waited for last sibling | Pass in the dictionary landing's turn |
| 13 | Projection | Issued on the first passing row while its neighbour was undecided | Pending |
| 14 | RoundTrip | Priced the same link at two different worker drain rates | Pending |
| 15 | Rate | Replaced the prior on the first tiny sample | Pending |
| 16 | Positions | Read or decoded an unrequested page, returned split-local positions | Pending |
| 17 | Expression | Chose the wrong side of equality or built a table per worker | Pending |
| 18 | Remake | Retained the evicted piece or changed its result on rebuild | Pending |
| 4, 9 | FailedCharge | Kept eight bytes charged after a failed read | Pending |
| 11 | JoinTiming | Delivered with one input outstanding | Pending |

## Attacking the judge

`attacks::wrong_cores` runs each change to the serial reference for 20,000 seeds.
Three survived the first run. Join now requires the sleeping worker's wake even if polling
would recover. FailedCharge checks the balance with no sibling in flight. JoinTiming counts
landings at delivery. All ten now fail. First rejecting seeds follow.

| Fault | Seed | Fault | Seed |
|---|---:|---|---:|
| Lost wake | 28 | Swapped publication keys | 0 |
| Closed again on late landing | 21 | Leaked charge | 31 |
| Fatal optional evidence | 13 | Ignored new head asker | 16 |
| Stale selection after deletes | 7 | Lost opening on split | 11 |
| Surfaced failure beyond limit | 14 | Joined early | 32 |

Rate uses trial thresholds of 2 MiB or 1 ms and constant-rate samples just below and at each.
Positions checks ordered root positions against payloads after a cut through a page, deletes
and filtering, including empty requests. Expression uses two workers and five batches at
one below, equal to and one above the entry count, checking both 64K ranges and gathers.
Remake checks calls before and after pressure or scope release, weights, values and completion.
Only the contract tests ran. No replacement bridge, real formats or performance tests ran.
