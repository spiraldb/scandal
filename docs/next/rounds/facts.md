# Row facts

At 30a1a318 the permutation oracle fails at seed 2, prefix 3. Two bounds
delivered separately rule out `a < s.x` on row zero, left open (codex-imply 4).
Four scan cases reproduce codex-types2 1–4. An all-null parent, a settled OR
branch and tightening while parked each leave a redundant read. The fifth
counts and dictionary pair reads eight payload bytes. Existing scan cases for
codex-types 1–2 and codex-imply pass there, including six dictionary orders.

Stretches share path runs. Intersect bounds, dictionaries and possible values,
NaNs and nulls. Rejudge affected conjuncts. Keep only pass masks and survivors
as judgments. Tightening reaches parked explorers. `Runs::values` takes the
future Dict input. One evaluation per dictionary, conjunct and generation
serves all cuts. Integer witnesses preserve correlations for up to two fields.
More fields keep conservative SQL truth masks.

The lattice test checks all prefixes of 120 orders in 128 cases with nullable
ancestors, unrelated cuts, duplicates and deletes. 32 also permute tightening.
Both links keep 100 of 1,000 rows in the wide test. Ten output columns read
8,000 bytes clustered and 80,000 scattered. Only the filter starts in wave one.
Output-only refinements and borrowed reads wait. Crossing leaves constrain cuts.
A sparse leaf split into 4 then 64 batches of 65,536 survivors visits 147,452
then 2,359,232 runs and allocates 2,888,448 then 46,217,088 bytes. Late deletes
move 500 of 1,000 then 8,000 of 16,000 stretches once each. The page sweep
also counts allocations and moves through 10,000 pages.

Exact work, maps, bundles and refinement compete on transfer at bandwidth,
exposed waits, decode and evaluation. Consumption sizes queues. Delivery
needs two reads and 2 MiB. A form needs two timed samples and 16K rows.
Identical purchases share a price. Removing visible inputs and repricing
joined spans caps credit. Previous child width estimates page coverage.
Estimates cover one visit. They exclude simultaneous demands from other
visits or the dispatch queue. Tiny arrival tests use zero-latency memory.
The memory test prices a 1 MiB index over 200K rows per group.
The ledger compares orders and learns savings and how often a purchase disappears.
Both purchase tests switch when equal-mean distributions reverse. In 12-seed
adaptive studies all 15 medians are within 1.15× of the 64 KiB reference.
Found lookups exceed it on the worst NVMe and slow seeds.

Changed engine files grow 6,037 to 6,808 lines. Judgment adds 571, including
178 for pricing and the rest for SQL masks, correlations and shared path runs.
The walk defers output, resumes past proven gaps and learns page coverage.
Rank selection and joined transfers add 51 kernel lines. Tests add 579.

All active `scandal-next*` tests and doctests pass, both oracles at 5,000 seeds,
`generated_cases` at 2,000 (6,250 executions) and eight DuckDB extension suites.
Extra DuckDB seed 779 fails the same string layout audit on both versions.

One quiet.sh session, CPU 12, node 1, one worker, inline I/O, Ohm, no LTO, 16 codegen units.
Five alternating pairs per case plus five self-pairs before the Lance 184 retry fix.
All 33,395,905 rows matched by count and hash before and after the fix. Repeat
reads changed only for hits_counter.p (−1), hits_user.p (+1) and hits_phrase.p (+2).
Temporary thread CPU probes cover fact construction, judgment, dictionary
and exact filtering. Medians, hashing off. A/A is the CPU difference.
```
case             reads A/B      bytes A/B      condition ms A/B    A/A Δ
one              108  102   41410551   41410551   22.264   22.339  -0.349
q6               224  206   48581835   48581835   27.084   32.729  +0.146
q1               108  102   52756993   52756993   24.883   24.101  -0.348
li_full          148  148   43981998   43981998    0.000    0.000  +0.000
li_point           6    6    1066758    1409147    0.524    0.238  -0.017
cb_range          10    6     677590     685889    0.717    0.489  -0.062
cb_user          318  290    6777176    7027564   11.113    7.187  +0.015
cb_like           21   21   16895481   16895481  168.204  170.500  -0.416
cb_full           30   30   22345331   22345331    0.000    0.000  +0.000
hits_counter      22   21   19109849   19124315    2.392    2.020  +0.021
hits_counter.p    71   37   22300610   22829571    4.265    3.185  +0.016
hits_user          6    6    1859429    1859429    1.840    1.728  +0.067
hits_user.p       24   32    5670205    6630849    3.853    3.329  -0.053
hits_like         18   18   19976111   19976111   11.458   11.828  -0.143
hits_like.p       74   71   92579979   91952135  116.217  119.457  +0.430
hits_phrase       19   19    2407308    2407308    1.038    0.896  -0.103
hits_phrase.p     74   86   30840148   30767470   10.958   10.541  -0.085
hits_adv          19   19    1140558    1140558    3.305    3.132  -0.003
hits_adv.p        99   69    1965808    2125722    9.496    8.147  +0.157
hits_full         37   36   27601853   27634018    0.000    0.000  +0.000
hits_full.p      102  100  122573517  122573517    0.000    0.000  +0.000
Sum             1538 1425  582519088  584115792  419.611  421.843  -0.725
```
Reads fall 7.3%, bytes rise 0.27%, condition CPU rises 0.53%. Paired round
CPU deltas range from −5.46 to +4.44 ms, self-pairs from −10.00 to +2.56 ms.
Whole scan CPU summed over medians rises from 4,157 to 4,226 ms.

Q6 reuses discount but misses the cheapest order. D discount, Q quantity,
S ship date. Forced ms DQS 26.13, DSQ 32.00, QDS 26.99, QSD 34.31, SDQ 46.78,
SQD 46.26. The trace puts S before Q after D in 48/49 groups, reversing
the base. The model discounts later transfers even when all columns survive.
cb_like and hits_like.p open more fine leaves and spend more on exact LIKE
and zones. For one and hits_like the small exact increases fall inside
self-pair variation. No cause isolated for those two.
Gaps bridged at bandwidth explain extra bytes in cb_user, hits_counter,
hits_adv.p and hits_full. hits_counter.p also fetches unused likely inputs.
li_point bridges 47,444 bytes and takes an unused 294,945-byte dictionary.
cb_range adds a dictionary while saving index reads. hits_user.p more often
takes codes with the dictionary, adding reads and gaps. hits_phrase.p reads
fewer bytes in more pieces as page refinement and late projection split work.
At fixed 3 GB/s, 100 µs and 8 MiB cover, changing consumption 0.03 to 30 GB/s
leaves reads and bytes unchanged for cb_range, cb_user and hits_adv.p.
Joined neighbours 2/40/59, bridged bytes 0/625970/265706. Dispatch waves
(a wait proxy) 4/50/58 versus baseline 7/201/78 and 4/170/66.
