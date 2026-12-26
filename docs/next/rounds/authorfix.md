# Tablet follow-up

## One list row

The owner's expression pushdown line applies. In lattice/elements, mapping asks
for both boundaries before element selection. For id 5003 (local row 1002),
that means offsets [1002,1004) and three i32 elements (5003 % 4 = 3).
The useful payload is 8 + 12 bytes. The declared inputs are 10004 + 15000.
There is no narrower bid. Anywhere prices a cut through an opened leaf (D85).
Ends.stride locates existing concat pieces, never rows within a leaf.

Proposal only — allow the same stride on Bytes going into a leaf. Validate
length = rows × width with checked arithmetic. Promise that a row-aligned
slice opens independently with local row zero. Keep the existing whole input
for dense scans. Price contiguous runs of selected rows plus gaps against
one whole read using unpaid bytes, available slots and exposed delay.
Key each slice by its interval and reuse coverage. No child per row.

## Author surface

Ends is cloneable. Its zones method uses the same row ends for materialized
statistics. Group-local Rows::deletes needs no synthesized flags elsewhere.
