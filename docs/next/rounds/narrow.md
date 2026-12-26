# Native sum buffers

One expression graph per batch computes decimal +, − and × in blocks
of 512. Dictionary inputs stay encoded. Check all four product corners,
enforce every intermediate precision and use 32-bit arithmetic where
inputs and results fit. Signed 64-bit slots suffice when the largest
group population times either extreme bounds every prefix. On a failed
proof use the existing checked reducer. No additional zone reads.

Indexed groups update compatible sums together. SUM and AVG share a slot
for a common argument. Populations give counts on all-valid inputs.
Masked inputs, floats and incompatible measures retain their reducers.
Scalar aggregates have a separate path.

## Runs and singletons
The profiles showed that even with no hash table, short runs spent CPU
splitting blocks, updating active slots and converting i64 sums one by
one with BigCast. A single field SUM can use consecutive ranges of values
or codes directly. Its longest run bounds the accumulator. Singletons
evaluate a proven expression in blocks without adding or assigning IDs.
Both write the declared decimal state with constant false empty and
overflow flags. Precision of at least 19 covers every signed 64-bit value.
The trusted constructor checks storage layout. DuckDB can retain i128
when increasing precision to 38. DataFusion Q15 still receives an i256
state which Arrow narrows to Decimal128.

## Host merge
DuckDB used HUGEINT for unsigned COUNT states and DECIMAL(38,s) for
SUM. A local bound expires at the batch end. Before rewriting the scan,
keep its maximum row count if available. Ignore cardinality estimates.
Counts cannot exceed the input size. When that fits in BIGINT, cast
and merge with sum_no_overflow. The final SQL type stays unchanged.

For DECIMAL(p,s), n × (10^p − 1) bounds every unscaled partial and
merge prefix. If this fits 18 digits, cast to DECIMAL(18,s) and give
DuckDB the partial bounds through its aggregate statistics callback.
Requesting sum_no_overflow by name alone still bound ordinary decimal
sum. The optimizer can conservatively keep a wide accumulator.
Unknown maxima, wider inputs and larger bounds keep wide merges.
A test checks both narrow plans and an actual sum of 9 × 10^21.

This proves the count bound on C19. It cannot justify a scan-wide
narrow decimal merge from the observed values of Q15 or Q18. Those
still add DECIMAL(38,s). MIN, MAX and AVG retain their existing plans.
