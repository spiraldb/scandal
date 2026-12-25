# Bridge

The seam cannot drive a scan one turn and one landing at a time. Expose
start, turn, land, next and accounting on the runner. Read has a private
ticket. A constructor would let external test cores submit to Device too.
Until then Core pairs a Span with the runner's own token. Credit changes,
limit, wake notifications and link estimates belong on the host side.
The frontier scripts Divide and the evidence and expression decisions.
These tests check execution of those choices. To judge the choices themselves
run the same observers with the engine frontier and supply its worker count.

I tried the merged Serial.run on the catalogue at seed 0 with last flight first.
Page(During) needs Cut to let the children re-ask an outstanding opening.
Remake needs the key removed when its last scope leaves, including on partial
release. Serial rejects both. Wait without work returns Broken there. Map it
to Failure::Stuck. The serial runner has no bank or limit. No threaded run.
No seam edits.

The test reference implements Core for any Frontier with the test types.
Script rebuilds the description from the seed. Results come from recipes,
device submissions, delivered batches, failures, notifications and credit.
A one-byte gate holds back the watermark during Retry. Leave checks a live
sibling at exit. Actual concurrent recipe execution remains with present*.

SCENARIO_CASES=20000 CARGO_PROFILE_TEST_OPT_LEVEL=1 cargo +ohm test
-p scandal-next-core --test scenarios contracts:: ran seeds 0 through 19999.
All 18 rules and five additions passed on the reference (48 variants).
Each mutant ran the same 20,000 seeds. Only the intended witness counts.

| Fault | First seed | Fault | First seed |
|---|---:|---|---:|
| LostWake | 28 | WrongKey | 0 |
| DoubleClose | 21 | Leak | 31 |
| FatalAdvice | 13 | IgnoreAsker | 16 |
| StaleDeletes | 7 | LostHandle | 11 |
| LateError | 14 | EarlyJoin | 32 |
| Twice, private page | 43 | Unaided, private cell | 44 |
| Equal, identity | 45 | Stuck, idle forever | 46 |
| Big, no debt | 47 | | |

The old cumulative and order checks passed. Old generated_contracts still
fails 1,290 of 20,000, all unimplemented Divide, first seed 26.
loc.py n over contracts/**/*.rs gives 1,509 before and 2,056 after.
mod.rs fell from 406 to 359. The total grew even excluding the retained
402 lines of present* (1,654 remain). The reference now needs a working
interpreter and a host in place of the old direct construction of logs.
