# Asking and sizing

## Predictions before measurement

For seven adjacent dictionary columns in one region with room for all inputs,
I predict one joined read for the covered pack, one for grouping, and one
for scalar sums. A rejecting dictionary should take one dictionary-only
read. A two-column exact comparison should read both columns together.
A list mapping decides the element pages. Two independent mappings should
share the first turn, then selected elements can share the next.

## Seven columns

A 128-row group has seven adjacent 64-byte dictionary pages each followed
by 960 bytes of packed codes. The core joins the actual device reads.
Before the change the direct pack already made one read. Both scalar sums
and grouping with a computed measure made seven reads in eight slot turns.
Letting every exact reduction use the covered projection walk gives all
three one read of 7168 bytes on turn one, then one turn without reads.
The dictionary-only control read 64 bytes. All 204 lattice tests passed.
