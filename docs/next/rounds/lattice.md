# Lattice

## Requested seam changes
- Let the frontier return a description error directly. Today a failed Emit slot carries it.
- Expose spans and declarations already asked in sibling regions and through More.
  The frontier can currently subtract only its own declared inputs and inherited work.
- Let More name declared cells as well as spans. A recipe asking for a new cell fails today.
- Expose remaining limit feedback to allow concurrent siblings under a filtered limit.
  For now a prefix settles first and the cut subtracts its surviving count.

## What runs
The existing scan loop remains in place. The separate Lattice implements Frontier<Engine>.
Facts carries region::Rows, the path, sources, generations, pending round and scoped slots.
Source discovery, Demand, Trial, Offer::choose and row judgement are shared with the existing engine.
The slot list remembers paid work across cuts. Keys use seam declarations and selections.
The current Plan still identifies repeated references to a held cell by Arc identity.
Selection hashing computes the digest lazily and equality checks the actual rows.

Each round prices open conjuncts, maps, dictionary values and refinements together.
A purchase must reduce expected cost. Probable inputs affect the price without issuing reads.
Maps with the same scope and unpaid inputs can teach one joint observation.
A changed bound rejudges retained facts. Exact work runs on survivors lacking a proof.
Projection waits for cover of the selected batch and narrows paid decodes, filling gaps only.
Cuts prefer declared ends within the batch. Query.rows intersects physical rows before filtering.
The splitter assigns parts and residuals. Dictionary tests charge entries plus mapping back to rows
with initial unit costs 3 and 1. Entry ranges of up to 65,536 share the declared table's lifetime.

## Bounds of this run
The recipes match the merged splitter at fda55bdc with an accessor for successful entry results.
This path emits Project only. Unnest and Aggregate need recipes. The merged Plan has no List.
The list price compares saved element decodes with mapping selected parents and is tested alone.
Deferred pages work under Concat. Deferred subfields of nested structs and deferred code children
still need discovery before evaluation. No host switch, worker run or performance comparison.

## Checks and size
Ohm library tests passed 290 with one existing ignored test. The 27 frontier tests
include a scripted Made table and 2,000 random descriptions without a core.
The oracle checks physical row IDs, duplicate keys, closed rows and cover before projection.
Serial passed both in-memory Arrow IPC tests, including a filtered limit and nullable codes.
Both return [5, 8, 5] and report zero duplicate key hits. The separate generated_cases passed
with SCANDAL_CASE_COUNT=2000. Arrow and generated_cases ran with Ohm defaults disabled.

Using /mnt/nvme/sn/loc.py against a2151a56, explore.rs 775, batch.rs 190,
evidence.rs 244 and evidence/price.rs 142 total 1,351. These include other duties.
The frontier totals 1,075 across lattice.rs 297, ledger 178, region 152, slots 267 and parts 181.
Recipes add 428 and shared files add 49 net. With both paths present, scandal-next grows
from 7,530 to 9,082. No deletion is counted as a saving.
