# Planner

The unit of decision is a goal over live rows. A candidate owns its goal, reach, inputs and price.
The winner binds its inputs to keyed slots and consumes their results. There is no second policy in a recipe.
An exact continuation is always available. A prediction can choose work but cannot cover a row.

* Lattice binds Query, Plan, expression paths, aggregate arguments and ordering once.
* Facts owns the walk, live root rows, facts by range, unsettled visibility and partial ownership.
  A cut intersects facts and transfers each whole-zone contribution to the first piece only.
  A scalar reduction also owns one identity result when the root is empty.
* Place pairs a node and declaration with an interval. Split's Domain distinguishes Rows,
  Entries and Elements. The dictionary table has its own declaration and a zero-based interval.
  Entry tests cross to root rows only through code lookup or a proof over all reachable entries.
* Goals are visibility, test, advice, reduction and emission. A fallible test requires visibility
  and its written predecessors. Advice can exclude but can never certify a required pass.
* A Candidate can describe, map, open, decode, evaluate, reduce or emit. A new index supplies
  the same inputs, affected goals and range as a map. Results either refine the walk or intersect
  Facts. Tightening judges retained facts again and starts a fresh price history.
* Ledger learns CPU and fractions settled and excluded by goal, field, action and generation.
  Price compares expected remaining ns. Count the union of missing spans, exposed wait, evaluation,
  gathers and extra batches. Credit a transfer only when its last user goes. An optional continuation
  revealed by More competes again before acquiring its new inputs. Exact dependencies remain required.
* Discover evidence incrementally on still undecided rows. Output leaf goals run as soon as covered
  with survivors. A single Emit joins their keyed results, preserving selection order and limits.
  Simultaneously eligible contiguous leaves may share a codec call. A description is a prerequisite.
* Slots binds the winning work in dependency order and tracks notices. A recipe borrows its inputs.
  Ahead will offer only spans and likelihood to the core, with no binding or decode capability.

## Pricing and proof boundaries

Map records the field, declaring interval, cell and affected tests. A future index can supply this same
offer with its own dependencies. The winner retains the Map until it can consume the observations.
Required work compares legal first and second goals. For a later goal, charge the additional bytes
in the union, discounted by observed empty batches, and CPU on the expected surviving fraction.
An optional purchase earns the CPU its proof can save and whole transfers it can eliminate. Subtract
its incremental inputs and CPU. A cheaper first guard can reduce the expected savings to zero.
Cold estimates start at 3 ns per field per row, 1 ns per gather and one quarter coverage for an
untested map. Measured rates and returns update Ledger. When clock samples are zero, CPU keeps its prior.
A key-only cut pays for an extra group table and batch at the cold cost of a kernel batch. Prefer a
continuous run when the predicted work saved on constant keys falls below that charge.
A resident rank bound can change order. Buying bytes needs a filtering or reduction benefit.
More from an optional path or competing exact open returns its next dependencies to the frontier.
When only one dependency closure is legal, the core can extend its required byte spans directly.
A required failure belongs to its slot. An unavailable optional proof leaves the exact obligation live.
A candidate's row range bounds every observation. Facts intersects settled predicates and visibility
with live rows. A measure can use only an exact, wholly owned zone or a valid extremum bound.
A completed field description or test rechecks covered leaves even if a sibling still has missing inputs.
A limit reserves only a proved prefix. Per-leaf results stay keyed until the final ordered projection.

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
| Fetch ahead only | Future core span offer above, no recipe before coverage |
| Dictionary node | Dict has codes and a shared entries domain |
| Deletes node over a plan | Each wrapper adds a visibility goal over its flag plan |
| Validity plan | Struct validity here, [wrapper patch](planner-validity.patch) for a separate valid child |
| Always push aggregates | Reduce accepts certified zone partials or uses exact arguments |
| Split expressions along plan | Split descends structs and codes, values, later list offsets and elements |
| Host expressions, aggregates, unnest | Query binds Emit including element filter before limit |
| Explicit states | Frontier returns Ask, receives Made and holds unfinished candidates |
| Prevent mistakes | Domain boundaries, typed dependencies, one place to restrict proofs and cuts |
| Investigate surprises | Differential interpreter and paired work and CPU by query |
| Common paths first | Direct projection, dense counts, grouped kernels and shared tests |
