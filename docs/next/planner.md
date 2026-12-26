# Planner

A goal names what a region still owes the query. A candidate names a way to meet it.
Only facts can cover rows. Costs choose between legal candidates.

## From the request to a result

1. `BoundQuery::bind` binds the host’s emit once. The aggregate variant retains its keys,
   measure requests, argument paths, expression pack and scalar identity. A non-nullable
   non-float field count can use the row count. A nullable count can use validity alone.
   `Lattice::new` binds field ordinals and roots for a direct pack, indexes guard fields
   and relates evidence paths to conditions. It splits each required root test once and
   shares the residual and expression identities. An occurrence that discovers a new
   expression extends a private copy of those identities.
2. `Placed<R>` checks child shape, type and extent through the plan and memoizes sparse
   children by edge. The occurrence holds its declarations and root interval inline.
   Children derive their names from the parent's identity. They borrow the nearest
   ancestor with declared cells through one shared frame. A plain fixed leaf needs
   no shared counter. Fields, flags, validity and codes inherit the parent origin. A values edge
   starts at zero in its own domain. A split or proof must justify crossing domains.
3. `Facts` owns live stretches, passed tests, visibility still owed, placed occurrences,
   candidates and pending consumers. The union of outstanding required tests and visibility
   blocks output. Advice can exclude rows but cannot certify a pass. A fallible test waits
   for visibility and its written predecessors. A changed generation rejudges retained evidence.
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
   selections by scope and slot. Overlap reuses the intersection and decodes the holes.
   A limit reserves a proved prefix, counting expanded rows after UNNEST and its filters.
7. An aggregate goal carries the group keys, answers and end of owned coverage per measure.
   A fully selected, visible zone with a known grouping key or scalar result can supply
   a partial. A cut transfers its contribution only to the piece with the original first
   row. Other arguments use exact expressions. Checked sums, attained bounds and DISTINCT
   retain separate proof requirements. Empty scalar input emits the identity once.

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
only changes the path that was waiting for it. Zone claims preserve their original
counts and bounds even when the planner restricts the table walk to the live interval.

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
of missing spans once per decision against the current Standings. A later snapshot may
change paid bytes, link cost or exposed delay. CPU starts at 3 ns per field per row,
gathers at 1 ns per row and new evidence at one quarter coverage. Ledger updates these
estimates by goal, input and generation. A rank hint alone cannot purchase bytes.
A constant-key cut must pay for its extra group table and batch.

Placement of output-only fields can wait when the entire group fits the current batch
and limit and no row is ready. A natural boundary can still require all column shapes.
A guard change can revisit placed siblings and competing alternatives. Nested
descriptions can require another walk of their enclosing field. Two live halves
of a division still copy the placed walk and evidence candidates. Dynamic expressions,
dictionary and aggregate recipes still bind at the point of use. The planner has no
persistent invalidation index for marginal costs across snapshots. See the
[one-worker measurements](rounds/lattice.md) for the remaining work and CPU cost.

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
| Fetch ahead only | Span hints affect price only. The core lacks a separate ahead request |
| Dictionary node | Dict has codes and a shared entries domain |
| Deletes node over a plan | Each wrapper adds a visibility goal over its flag plan |
| Validity plan | Validity wraps a child and a Boolean plan, including primitive columns |
| Always push aggregates | Reduce accepts certified zone partials or uses exact arguments |
| Split expressions along plan | Split descends structs and codes, values, later list offsets and elements |
| Host expressions, aggregates, unnest | Query binds Emit including element filter before limit |
| Explicit states | Frontier returns Ask, receives Made and holds unfinished candidates |
| Prevent mistakes | Domain boundaries, typed dependencies, one place to restrict proofs and cuts |
| Investigate surprises | Differential interpreter and paired work and CPU by query |
| Common paths first | Direct projection, dense counts, grouped kernels and shared tests |
