# Native sum buffers

A batch maps each bound input or subexpression to a column. The kernel
visits children first and writes 512 values per column at a time. A
dictionary retains its codes. Read values by code in the current block.
The regression with 65,536 codes now holds two dictionary values.
The first implementation expanded the entire dictionary and kept each
product live for the batch. In the DuckDB Parquet Q1 profile, Vortex
fixed_width::take::avx2::take_avx2 for eight-byte values and u32 codes
took 71 samples. It disappeared from the leading functions with blocks.

For exact decimal +, − and ×, propagate the interval of resident values.
Check all four corners of a product, and enforce the precision at every
node. Use signed 32-bit arithmetic if inputs and result fit, otherwise
64-bit if proven. Keep common 64-bit slots. The largest group population
times either extreme bounds every prefix, including transient overflow.
No extra zone reads. Fall back to the checked reducer on failed proofs.

Each ID updates all compatible sums. SUM and AVG on the same expression
share one slot. Counts come from populations. Export the declared partial,
including constant empty and overflow flags. An all-valid batch of signed
integer and decimal sums can use this path. Single integer reductions
still exploit type bounds, resident statistics and checked replay.
Masked inputs, floats, unsigned sums, mixed unsupported measures and
scalar aggregates retain their existing reducers. Fallback expressions
can share checked children of strict decimal operators. Conditional
branches retain their evaluation guards.

## Costs that remain
Vortex f76caba requires canonical decimal widths. copy_to_canonical_width
calls widen_values, converting each narrow value via BigCast even when the
next operation could consume that narrow integer. On DuckDB Vortex Q1
widen_values has 62 i8→i64 and 17 i32→i64 samples out of 611.
This happens when requesting canonical arrays. The host also requires a
wide output type. At 65,536 groups decimal(39,0) still occupies 2,097,152
bytes versus 524,288 bytes of i64 sums. Q18 emits about 1.50M inner groups.

On Vortex Q1, Inputs::accumulate and bind have 54 and 42 samples in
DuckDB, 94 and 58 in DataFusion. Host aggregation spends 44 samples
in DuckDB TryClustered and 145 in Arrow try_binary_no_nulls respectively.
DuckDB Q18 still spends 52 in accumulate and 12 in Vortex
cast_value_in_precision widening i64 sums to i128 for export.

For runs, the counts already identify each row's slot. Consume the
remaining length of each run across block boundaries and reduce its
contiguous slice. A test spanning five runs and five blocks checks sums
and the absence of row IDs. Other reducers can still request the IDs.
DuckDB can keep an i128 sum buffer on widening to decimal(38,s) when
all entries are valid and the empty flag is constant false. Constant
false overflow flags do not need materialization.
