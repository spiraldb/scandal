# D39 · Deferred list cuts

**D39 holds in this model at one and two levels.** For ordered pages and
monotone offsets, two page handles per pending walk per field suffice.
D38's general table interning children by occurrence and ordinal is more
machinery than these flat page sequences need. The cost here is updating
up to all live walks on a field resolution, quadratic over a wide window in
the worst order. I would keep the two handles unless that work measures hot.

## Mechanism in twenty lines

```text
Give each field of this occurrence its own ordered set of unresolved walks.
Order by parent position, even in the second element domain.
Each entry holds optional lower and upper page handles.
Represent the uncut suffix by one entry. Copy its bounds when splitting.
Drop empty or cancelled walks from all remaining sets.
For surviving parent runs [a,b), request offsets [a,b] including b.
Translate to [offset[a],offset[b]) only once the mapping is open.
Skip empty spans. Repeat for an inner list before visiting its payload.
Resolve each nonempty field in one atomic step as follows.
Remove this walk's entry and find its first and last demanded pages.
Reuse a matching handle from either side, else make an idle slot.
Use the same slot twice if first equals last.
Walk left, lowering upper bounds to first until one is already at most first.
Walk right, raising lower bounds to last until one is already at least last.
Keep the two handles locally while streaming this field.
Build and open interior pages privately as reached.
At an edge any demander can build an idle slot or open a built one.
Reuse an opened slot. Holding a handle alone requests nothing.
Drop local handles on field completion or withdrawal.
Last reference out releases the slot and its value.
```

## Why it works

For any two nonempty walks in parent order, the earlier walk's last
page is at most the later walk's first. Equality is the only possible
overlap. This includes a common offset endpoint. Filtering leaves the
inequality intact, as does composing two monotone mappings. Each level
discovers its own cuts without consulting the next walk.

An unresolved walk inherits the largest last page to its left and the
smallest first page to its right, among walks that published, even if
they have since finished. Both bounds are nondecreasing across the set,
which justifies stopping early. A stronger bound makes the displaced
page unreachable. Equal bounds preserve identity. Thus the first resolver
of a page reaches every possible later user before either can open it.
Cancellation cannot invalidate an ordering fact. A cancelled walk that
never published contributes no bound.

With C live cuts, count C+1 intervals including any uncut suffix. For F
fields including offset arrays there are at most (C+1)F pending entries
and 2(C+1)F handles **including** those in active walks. Resolving moves
the pair out of the set. No entry survives final retirement. Some handles
conservatively retain pages that turn out to have just one user.
This counts slots, not bytes. The input, private selections, page runs,
output, and test oracle have separate costs. Arbitrary ListViews violate
the ordering inequality.

## What failed

Handing each edge only to the adjacent pending walk failed
`outer_batches_meet_before_the_middle_resolves` at `Rc::ptr_eq` under
`rustc +ohm --test`. Cut offsets [0,1,1,2] after each parent. Resolve
batch 2, then 0, with one page [0,2). Both give batch 1 a handle but
neither sees the other's. Two batches cannot hide a third walk between them.
Propagating to all reachable walks fixed it. The regression passed on rerun.

The paused-builder test initially reported a stalled head after seven
turns. It had opened the last page and needed one retirement turn. The
test now uses the same bound for every walk, at most F resolutions, two
turns per demanded page and one retirement. A later worker can pause
between build and open while the head finishes unaided.

## Checks

[`listcuts.rs`](../../../crates/scandal-next/tests/listcuts.rs) uses no engine
API. The oracle expands individual surviving rows, both offset endpoints,
and each element at each level. It checks each walk's page sequence and
the union against separate construction and open events, rejecting duplicates
at the event. Cancellation takes effect before work or after a specified
number of page uses. Work already demanded counts. Random schedules interleave
up to four workers and sometimes run only the head to completion.

The growth run uses eight live batches of 250 parents plus a suffix,
999 repeated offsets between jumps, 64 offsets per page and payload
widths 37 and 101. Total batches grow from 400 to 4,000. Peaks count
pending entries, handle references and distinct slots independently.

| Levels | Schedule | Parents | Distinct pages built and opened | Entries | Handles | Slots |
|---|---|---:|---:|---:|---:|---:|
| 1 | Latest live first | 100,000 | 5,257 | 27 | 28 | 7 |
| 1 | Latest live first | 1,000,000 | 52,555 | 27 | 28 | 7 |
| 2 | Latest live first | 100,000 | 6,820 | 36 | 37 | 9 |
| 2 | Latest live first | 1,000,000 | 68,181 | 36 | 37 | 9 |
| 1 | Random, cancel alternate | 100,000 | 4,682 | 27 | 33 | 16 |
| 1 | Random, cancel alternate | 1,000,000 | 46,804 | 27 | 35 | 17 |
| 2 | Random, cancel alternate | 100,000 | 6,245 | 36 | 41 | 16 |
| 2 | Random, cancel alternate | 1,000,000 | 62,430 | 36 | 43 | 17 |

The fixed order has identical peaks at both sizes. The longer random
schedule reaches one more distinct slot at each depth. The bounds stay
54 and 72 handles respectively and are checked as the live set shrinks.

`cargo +ohm test -p scandal-next --test listcuts -- --nocapture` passed
all six tests offline with three build jobs. This includes seeds 1 through
10,000 **per depth**, reverse resolution across 128 batches with alternating
cancellation on a single payload page, disjoint pages and a million-element
list. Only the model ran. Atomic interleavings do not test real locking,
I/O in flight, scheduler fairness or engine performance. No engine changes,
engine suite, Loom run or benchmarks.
