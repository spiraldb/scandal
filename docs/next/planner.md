# Planner

A goal names what a region still owes the query. A candidate names a way to meet it.
Only facts can cover rows. Costs choose between legal candidates.

## From the request to a result

1. `BoundQuery::bind` binds the host’s emit once. The aggregate variant retains its keys,
   measure requests, argument paths, expression pack and scalar identity. A non-nullable
   non-float field count can use the row count. A nullable count can use validity alone.
   `Lattice::new` indexes guard and output fields and relates evidence paths to conditions.
2. `Placed<R>` checks child shape, type and extent through the plan and memoizes sparse
   children by edge. A shared declaration frame carries the node, root interval and held
   cells. Fields, flags, validity and codes inherit the parent origin. A values edge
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
   order. `Slots` tracks the scoped addresses, overlaps and notices. An arriving
   description can resume its covered selection by edge path while siblings wait.
   The final emit assembles results in selection order. A limit reserves a proved prefix,
   counting expanded rows after UNNEST and its filters.
7. An aggregate goal carries the group keys, answers and end of owned coverage per measure.
   A fully selected, visible zone with a known grouping key or scalar result can supply
   a partial. A cut transfers its contribution only to the piece with the original first
   row. Other arguments use exact expressions. Checked sums, attained bounds and DISTINCT
   retain separate proof requirements. Empty scalar input emits the identity once.

## Pricing and work

A forced legal step bypasses byte pricing. The planner compares legal first and second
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
Guard changes can revisit already placed siblings and alternatives. The planner has no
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
