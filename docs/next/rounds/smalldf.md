# Small Vortex queries in DataFusion

The T11 loss reproduced on the archived joined22 binary at 1.395× reader
CPU. Joined23 already contains the repair from mergefn (194f87ae3,
integrated in b7ad24cef). No new runtime change.

Eight workers, SF1, median CPU ratios. The first two columns use nine
fresh-process pairs as in the original comparison. The last isolates the
change with repeated queries in one build, toggling just the expansion
of projection indices in `decode::prepare::split_runs`.

| Query | joined23 / reader | joined23 / current Scandal | once per page / lazy |
|---|---:|---:|---:|
| T11 | 0.966 | 0.876 | 0.603 |
| T2 | 0.846 | 0.855 | 0.619 |
| T18 | | | 0.925 |

The machine denied perf events. Process CPU timer samples on T11,
percent of leaf instruction pointers including inlined calls, rounded.

| Function | joined22 | joined23 | reader | current Scandal |
|---|---:|---:|---:|---:|
| piecewise_sequence::materialize_ranges and its iterators | 20.2 | 3.1 | 0 | 0 |
| ArrayMap::get_matched_indices_with_limit_offset | 3.2 | 5.2 | 4.6 | 6.5 |
| fastlanes unpack_width_u64 | 2.1 | 2.6 | 0.9 | 2.4 |
| to_arrow_decimal128 | 0.9 | 1.5 | 2.1 | 2.0 |

Six 131,072-row run pages feed up to 16 host batches each. Slicing the
lazy index can expand a page per batch. The prepared dictionary shares
one primitive index across slices. The regression checks contiguous
index views across eight batches and fails with the original lazy codes.

T11 with 1,620,002 rows handed over on both arms, six scan nodes each.
The harness registered four files including part. Separate openat traces
counted 19 Vortex opens for Next and 27 for the reader, including reopens.
Next built four file plans and visited six files across 18 stretches,
decoding 51 pages. The reader reports 20 file groups, no page count.
Both produced 202 batches at the scan stream boundary. Next had 1,049
polls, 799 Pending and 798 waker calls, the reader 312, 90 and 70.
Pending can include productive steps. Skipping a yield after an idle
wait gave 0.976× CPU, within noise. Join filter arrival can change the
row count, down to 842,078 on another Next run.

In `/mnt/nvme/sn/bench/smalldf`, `cold` and `focus` record commands.
Run `python3 ../../ab.py -w 8 -- env LEGACY=1 ./q instrument T11 cursor 12 -- ./q instrument T11 cursor 12`.
All three isolated pairs matched the stored hashes. The two targeted
projection tests passed. No full suites.
