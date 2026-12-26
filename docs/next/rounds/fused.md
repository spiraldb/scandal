# Fused sums

Base c0767b8c includes the parallel scalar scan changes. The present grouped
path gives eval_grouped_partials the original bound expressions. Slots::fused
interns common products and sums in 512-row blocks with range-proven i64
partials. Owner had already executed each argument before grouping.
