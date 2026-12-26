# Planner

A goal names what a region still owes the query. A candidate names a way to meet it.
Only facts can cover rows. Costs choose between legal candidates.

## From the request to a result

1. `BoundQuery::bind` binds the host’s emit once. The aggregate variant retains its keys,
   measure requests, argument paths, expression pack and scalar identity. A non-nullable
   non-float field count can use the row count. A nullable count can use validity alone.
   `Lattice::new` binds field ordinals and roots for a direct pack, indexes guard fields
   and relates evidence paths to conditions. It splits each required root test once and
   shares the residual and expression identities. A concat passes each part ID
   through its leaf runs. A direct null test or nullable count binds a
   `Child::Validity` demand. Placement, release and lowering can follow the flag
   plan alone. A dictionary with non-null entries supplies validity from codes.
   Nullable entries require the entry validity too. An occurrence that discovers a new
   expression extends a private copy of those identities. Entry predicates are
   rewritten at bind time. The first dictionary split for each condition lends its
   program and expression IDs to regions with matching physical types and the
   same initial bindings. A region that extended its IDs independently rebinds
   the parts locally. A table longer than 65,536 entries needs local range widths.
2. `Placed<R>` checks child shape, type and extent through the plan and memoizes sparse
   children by edge. The occurrence holds its declarations and root interval inline.
   Children derive their names from the parent's identity. They borrow the nearest
   ancestor with declared cells through one shared frame. A plain fixed leaf needs
   no shared counter. Fields, flags, codes, list offsets and sizes inherit the parent
   origin. Dictionary values and list elements start at zero in their own domains.
   Scopes and cuts retain the owning root interval. A split or proof must justify
   crossing domains. The value edge under a validity plan keeps its field
   path through chunks and structs. Unmasked evidence requires its own premise.
   The flag edge carries a non-null Boolean plan.
3. `Facts` owns live stretches, passed tests, visibility still owed, placed occurrences,
   candidates and pending consumers. The union of outstanding required tests and visibility
   blocks output. Advice can exclude rows only when the host can recheck them. A fallible test waits
   for visibility and its written predecessors. Each guard probes its own
   outstanding selection. With competing guards the winner visits its full
   selection, including the pending delete positions if visibility wins. A changed generation rejudges retained evidence.
4. A placed occurrence can offer zones, refinement or an entry evaluation. The candidate
   carries each dependency’s occurrence, field and cell from discovery through pricing,
   binding and learning. Joint evidence can share the same byte holes. A description or
   an open can be a prerequisite of the selected goal. More extends its inputs and returns
   an optional purchase to competition. A failed optional purchase retires that route.
   A required failure stays attached to its slot.
5. `Rows::settle` removes failed tested rows and records only tested survivors. A dense
   test of the entire live stretch can adopt the returned selection. A segment can start
   when no live position in it is blocked and at least one remains. Dictionary projection
   starts the shared entries at the first such code segment. An independent predicate
   on entries may earn its own purchase. Entry results alone never establish row identity.
6. `Layout` lowers a selected expression, visibility test or reduction into dependency
   order. The program shares one session and source list. A cell or open uses a range
   of arguments. A decode indexes a run of existing plan nodes. These operations need
   no closure per leaf. `Slots` maps work to slot numbers and indexes intervals and
   selections by scope and slot. The planner appends slots directly to the scope,
   extends its end to the last dependency and declares shared reaches before submission.
   Overlap reuses the intersection and decodes the holes. Selections hash by bounds
   and cardinality. Equality checks the exact row sets even when hashes collide.
   Concat lowering sums selected ranks across placed
   children and checks the total before returning even a single run. A sparse
   selection can cross an omitted page only when it has no rows there.
   A limit reserves a proved prefix, counting expanded rows after UNNEST and its filters.
7. An aggregate goal carries the group keys, answers and end of owned coverage per measure.
   A fully selected, visible zone with a known grouping key or scalar result can supply
   a partial. A cut transfers its contribution only to the piece with the original first
   row. Other arguments use exact expressions. Checked sums, attained bounds and DISTINCT
   retain separate proof requirements. Empty scalar input emits the identity once.

## Lists

The same expression split supplies conditions, projection, grouped keys and measure
arguments. One mapping slot resolves offsets for the selected parents. Length,
whole lists, transforms, quantifiers and expansion share those ranges. Length
alone on views reads only sizes and any validity. A transform on a struct field
can descend through just that field. Repeated or out-of-order views share the
distinct physical selection. Occurrences restore order and multiplicity.

A candidate waiting on the mapping has an `Elements` prerequisite. An element
predicate keeps its placed children, conditions, offers, `Rows` and next page
across waits, keyed by mapping slot and test. Element zones combine in element
coordinates. The same cost comparison prices optional maps, dictionary entry
evaluation and exact work. An unavailable proof leaves the exact route open.
Settled survivors are witnesses. Unknown positions remain unresolved for the
lift to the parent. A witness retires only positions no other parent needs.
A true witness decides ANY and a false witness decides ALL. Without a witness,
an unknown gives unknown. Empty lists give false for ANY and true for ALL.
A null list gives unknown. SQL IN preserves an unmatched null as unknown.
Vortex list_contains ignores null elements.

UNNEST follows the bound path through structs, validity and chunks. A null
ancestor hides the whole physical range. The element predicate selects distinct
positions before projection, including when output also uses parent fields.
The occurrence mapping supplies repeated parent and child indices and any
synthetic null rows. Only passing occurrences demand projected fields.
A post-filter runs before the limit. A whole-array list uses the decoded
UNNEST recipe with a partial root built from referenced fields and ancestor
flags. Both paths publish in root intervals.

## Limits and certainty

Lattice applies First to visible rows passing all required tests before computing
group keys, partials or zone answers. The covered interval ends at the last
admitted row when the budget would be exceeded. A zone crossing that boundary
cannot contribute a whole partial. Workers share the budget. A limited region
reserves its contribution before releasing a suffix and cannot divide speculatively.
An aggregate ignores Wanted::Candidates because the host loses the rows needed
to check the advice. The host supplies a final exact bound as Query::filter.

Scan::open also accepts a limited reduction. This executor discovers scalar
zone answers during exploration, before admission. For a finite budget it
uses exact arguments and only the head batch may form states. The shared
budget decreases by the number of contributing positions on delivery.

## What a region borrows

The query fixes the required tests, their error order, guard fields, direct output
positions and the split expressions. A total single-field test can return its
selection directly. When a dictionary test has paid for all its entry ranges, the
selection can gather those results by code. Missing or invalid codes, fallible
expressions and null-producing operators retain their checks. An entry test takes
the table cell directly. A direct pack or grouped argument can check codes and
pair them with the table inside its consumer. A previously assembled array
remains reusable. A real take, type promotion or validity change remains work.

The file owns the schema, group boundaries, physical column mapping and evidence
factories. A Parquet dictionary page and its decoded entries have separate keys and
memory charges. The decoder supplies the checked entries to both the consumer and
the refined column. Occurrences share the source listing, and a dynamic frame
shares its declaration list with its counter. No reusable binding stores an answer
about pending bytes, admission or surviving rows.

Demand and completed dependencies determine actual slot numbers. Two packs with
the same field order can differ in aliases, paid decodes, clipping and table
dependencies. A region places those inputs and records its pending consumers.
The ledger prices competing ways to discharge the current obligations.

## Who wakes on a result

A covered direct pack without ordering or advice goes straight to its inputs. The first
pass wires known leaves in output order. A missing description records the edge route
and frozen selection at its result slot. The pack keeps the unfinished positions by
field, including aliases. A description that completes a field can wire those positions
while unrelated fields wait. The last field releases the pack in output order. A
prefix with a submitted emit can relinquish its walk when the suffix splits off.
The prefix retains its outstanding request and the final result subscription.

`Made` wakes consumers indexed by the returning scope and slot. A consumer that still
needs an input subscribes to that input. A result already available at subscription
enters the ready list since the core only announces it once. A required failure closes
with its key. Optional evidence cannot turn that failure into a proof. A new guard
result can change the eligible output segments. A new field description by itself
only changes the path that was waiting for it. A live division shares the placement path, slot index,
candidate dependencies, retained tables, expression identities and generations. Each
child owns a row range and its selections. The first mutation can detach a shared
index. Publishing a completed prefix retires the scopes that have ended.

## Read dependencies

A job shares the source listing across scopes and cuts until a declaration
enters or leaves its reach. Direct projection subscribes to missing packed
descriptions and wires the emit when its arguments are available. Dictionary projection can open both inputs together
when it owes every surviving row. When an entry test can rule out the
codes, the planner waits for that test before opening or decoding them.
Only a later consumer of the codes observes a code failure. A grouping
key must itself be known before measure statistics can replace a grouped
reduction.

The planner describes possible future reads in the current layout.
It follows selected rows and output paths, skips the values of validity-only
inputs and stops descending when it exhausts one device wave. The immutable
device capacity limits this walk. It promises no credit. Each page gets
the probability that at least one of its live rows survives, estimated
from observed rejection per row and capped by the fraction of nonempty
batches. An unseen test starts at one half. These observations remain usable
without CPU samples.

The gate splits overlaps at demand boundaries. A piece takes its strongest
use, in descending order of required, purchased evidence and ahead. Adjacent
private ranges in one class can share a request without padding. The gate
reserves committed bytes across regions before padding or speculation.
An incomplete view of the queue rules out speculation. With spare slots
and credit, a page can leave if its expected saved wait exceeds its expected
unused transfer. Ready work and bytes in flight reduce exposed wait.
A standalone offer fits within one exposed round trip of bandwidth.
When every committed request can leave, contiguous offers can share an
existing slot. Such a join saves the entire request, including its queue
time. The gate allows up to a device wave of these bets and stops buying
them after a trip of misses. In both cases unclaimed bytes, including
outstanding requests and prior misses, must fit the bank budget at purchase.
A real pin refunds its exact overlap. Unused releases discount later
purchases for the scan. Equal-priced pages in the same region can join
across a small alignment gap when the transfer fits one worker’s share
of a trip. These gaps immediately count as misses.
Offers have scope pins and no result slots.
They cannot authorize decoding.

A trailer starts with a required suffix of at most 64 KiB. On success
Parquet and Vortex report the exact suffix needed. The two latest successes
inform a possible extension of the next request. The gate can attach it
when the expected saving pays for it and spare credit covers it. Only the
required suffix can borrow. A parser that needs more asks for the exact
prefix and reuses any part already held.

## From a map to rows

An evidence dependency carries one lazy `Runs` for that occurrence. The joined
planner evaluates each direct conjunct against the whole table once and stores its
excluded and passed row runs. Zone maps, row-group statistics and page indexes use
the same code. Two regions meeting the same zone intersect the answer with their
own open rows. Counts always refer to the original zone. Clear and deleted flag
runs likewise belong to the flag occurrence.

For field comparisons with literals the kernels compare the lower and upper arrays
in the expression's order. A missing bound leaves that direction open. Truncated
lower and rounded-up upper bounds can prove direction without proving attainment.
Null and NaN counts limit which kinds of values remain possible. Multiple maps
can supply different parts of the proof. Intersect the possibilities below, at and
above the literal, for NaNs and for nulls before deciding. A row-group count can
therefore certify a page even when the two cuts differ. Direct null tests and
non-float ranges also operate on columns. Other expressions, joint dictionary
proofs and nullable ancestor paths use scalar domains on demand.

For a direct moving inequality, sort relevant endpoints once in the promising
direction. A tighter bound finds the new end by binary search. Only newly excluded
zones leave the suffix. Unknown endpoints and NaNs that might qualify stay live.
Advice supplies no pass. Scheduling can still inspect individual surviving
endpoints for rank independently of the proof.

## Ranked scans

The ordering field can contribute resident bounds across children of a
resident concat. With no competing parent offer the planner considers the
siblings together before opening the first child. It leaves lazy children
alone. A whole-file advice map earns credit for subsequent live output at
the current piece’s estimated cost per row. A changed advisory generation
rechecks retained facts before a new decision. A prefix checks again before
requesting its slots and on resumption before running waiting recipes. It can withdraw the
whole output if the bound now excludes every row. Partly excluded batches
and those already in flight can still reach the host under an older bound.
The host checks them against the current heap.

For unordered ranked scans with advice, the core limits further exploration
when queued payloads and outputs already supply a worker wave and a flight
or ready region can advance. Packed columns count even before an emit exists.
A region waiting only for a structure description is exempt. The head retains its credit exception. Concurrent
owners and several reads per region can exceed one read per worker.
Ordinary scans retain their existing admission and division rules.

## Pricing and work

A forced legal step bypasses byte pricing and can submit its open with its consumer.
For competing guards with no resident evidence alternative the planner first estimates
the cost of removing all the exact work, charging each unjoined read separately. If
even that estimate falls below a 100 ns pricing allowance, it takes the first legal
guard. This is a heuristic in the cost model. It supplies no proof about rows.
Otherwise the planner compares legal first and second
guards and credits CPU on rejected rows and transfers on empty batches. An optional
purchase earns only savings that remain after a cheaper guard. A transfer disappears
when its last user disappears. All arguments of one emit share one exact alternative.
Direct needs are cached on the occurrence. The planner quotes distinct nonempty unions
of missing spans once per decision against the current Standings. It first
discards alternatives with no expected return, subject to a trial sampled
by declaration. A trial retains the weight of previous misses when
estimating the chance of success. Standings looks up overlapping live extents by source and
offset and also accounts for local hits. A later snapshot may
change paid bytes, link cost or exposed delay. CPU starts at 3 ns per field per row,
gathers at 1 ns per row and new evidence at one quarter coverage. Ledger updates these
estimates by goal, input and generation. A rank hint alone cannot purchase bytes.
A constant-key cut must pay for its extra group table and batch.

Placement of output-only fields can wait when the entire group fits the current batch
and limit and no row is ready. A natural boundary can still require all column shapes.
A winning zone proof runs before either a parallel division or a cut
for an adjacent guard segment.
A guard change can revisit placed siblings and competing alternatives. Nested
descriptions can require another walk of their enclosing field. Choosing a legal split among
staggered pages and declaring crossings can still visit columns. A group of fixed
sliceable leaves reuses that work for subsequent divisions. Grouped key and measure
expressions bind once against the packed schema. Dynamic expressions, new physical
dictionary shapes and scalar reductions still bind at the point of use. The planner has no
persistent invalidation index for marginal costs across snapshots. See the
[planner measurements](rounds/lattice.md) for the remaining work and CPU cost.

| Owner requirement in order | Responsible boundary |
|---|---|
| Keys for bytes and decode | Source with revision and interval, Work with declaration, range and selection |
| Format keys and scopes, engine release | Plan placement and held cells determine scope, core drops the last pin |
| Declarative formats | Plan supplies structure and pure recipes, Lattice chooses |
| Explore to feed I/O and work | Unresolved ranges bound discovery, core controls admission |
| Queue lengths and drain speeds | Core supplies marginal cost and exposed delay through Standings |
| Steady roles including I/O | Core workers retain roles across planner calls |
| One weighted evidence lattice | Candidate and Ledger price all goals, only Facts certifies coverage |
| Start each covered projection segment | Leaf dependencies bind independently before the final join |
| Fetch ahead only | The gate can buy scoped byte ranges while recipes wait for coverage |
| Dictionary node | Dict has codes and a shared entries domain |
| Deletes node over a plan | Each wrapper adds a visibility goal over its flag plan |
| Validity plan | Validity wraps a child and a Boolean plan, including primitive columns |
| Always push aggregates | Reduce accepts certified zone partials or uses exact arguments |
| Split expressions along plan | Split descends structs, codes, values, list offsets, sizes and elements |
| Host expressions, aggregates, unnest | Query binds Emit including element filter before limit |
| Explicit states | Frontier returns Ask, receives Made and holds unfinished candidates |
| Prevent mistakes | Domain boundaries, typed dependencies, one place to restrict proofs and cuts |
| Investigate surprises | Differential interpreter and paired work counts by query |
| Common paths first | Direct projection, dense counts, grouped kernels and shared tests |
