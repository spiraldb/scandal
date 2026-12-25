# Proposal: keyed, scoped items and three frontiers

Origin: the project owner. Details marked (?) are the orchestrator's and are open.

## Primitives

1. **Plan.** Rows, structure, evidence. What could be read.
2. **Item.** One unit of shareable work: fetch bytes, parse a footer, build a zone table, read a dictionary, open a page. It has
   - a **key**, for dedupe. A span of bytes is its own key.
   - a **scope**, a range in the hierarchical row domain: the rows whose processing can use the result. When they are all delivered or excluded, the result is dead.
   - **inputs**, spans or other items, and a function that returns a value or asks for more.
   - perhaps a **reuse hint**: worth keeping after its scope, for another scan.
3. **Decode** stays outside (?): its result depends on which rows survived, so it has one user and nothing to dedupe.

A footer has the scope of the file, a dictionary that of its row group, a page that of its rows. Metadata, shared table data and leaves stop being different kinds of thing.

Scope decides what to evict first, not what is correct (?). Too narrow costs a second read. Under memory pressure something in scope may have to go too. The key makes a reload the same value.

Scope may also say where the entry lives (?): an item whose scope lies inside one region can only be wanted by that region's tasks, so it needs no shared table. Only wider scopes meet at a lock. T10 measured the cost of a global registry: 14 to 45 times slower than direct decode at 32 threads.

## Three frontiers over the same items

1. **Interest.** Exploring walks the plan and registers interest in items, with the rows that want them and how likely that is. Costs no I/O and no payload memory. Registered interest is what makes coalescing possible.
2. **Dispatch.** Decides what is fetched into memory, and when: enough in flight to keep the link full, within the memory limit. It sees neighbours that are only of interest, so it can widen a read on purpose.
3. **Work.** Decides what CPU does next with what has arrived.

Between 1 and 2, evidence can withdraw interest at no cost. That is the gap in which work is avoided.

## What it should delete (?)

`Cell::{meta,data,ready}` and `Leaf` as separate concepts; `likely`; the `Required`/`Speculative` classes and the separate speculation rule; `MAX_GAP` as a constant (bridging a gap and speculating become one question: are these bytes, given the chance that they are wanted, cheaper now than in another round trip?); the retention list and its budget; memory grants handed to exploring tasks.

## Known pressure points

- Registering output columns for every explored batch must cost next to nothing per page. Before T10, the registry's 1 us per leaf dominated.
- Exploring needs I/O itself (footers, indexes, evidence), so frontier 1 waits on 2.
- DuckDB: a block shared by columns whose segments are not known yet. The scope can't be stated exactly.
- Batches finish out of order, so "all rows in scope are done" needs a cheap test.
- Bridged bytes are dropped today and sometimes read again: 17% of bytes on small DuckDB blocks (T12).
