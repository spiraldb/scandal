# Joined 12

The baseline merges f889dc894 into 6139106aa. A reordered Top-N walk
claims its physical stretches in partition order before visiting them by
bound. Dictionary inputs use the same object and revision as page inputs.

## Memory

Planning uses growth only to size a refill. The strip grant, crossing
page grant, and planner's memory wait are gone. Pull pays for the physical
read. A longer range has to fit including its gap. Returned reads refund.
Slices hold the whole read, even if a host keeps a zero-copy result.
A page maker estimates added bytes, then exchanges the estimate for
retained array buffers. The queue shares these charges and pays for new
output buffers through pop. Copies retained after pop belong to the host.

DataFusion scans share by pool, DuckDB scans by buffer manager. Each
uses the stated limit. This is a bank for scans, with no reservation in
the host allocator. First head needing credit wins, even if another
scan holds the whole ordinary allowance. Handoff, repayment or leaving
reopens borrowing. Outstanding bytes still count. Pull and decode
refusals subscribe to returns across scans.
