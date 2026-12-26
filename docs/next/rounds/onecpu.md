# One worker on the DataFusion host

I expected every step to rescan the parked regions. That predicts rising Ir
per group. Callgrind on the supplied compare (SCANDAL_PAIRS=count) says
otherwise. One partition, Owner::step only, inclusive millions of Ir.
12 and 196 are prefixes of SF1 and SF30 with original pages and offsets.

groups                 12       49      196
QJ total               67      277     1097
  eval_indices<u32>    22       90      360
QG total             1015     4221    16500
  selected_in         692     2917    11311
    visit_runs        440     1844     6989
    from_ranges       251     1068     4300

QG made runs of a bitmap across page evidence boundaries and rebuilt it.
RowSet::union_all appends packed pieces within the bitmap space budget.
Work depends on this selection alone. At 49 groups selected_in now costs
87 M, visit_runs zero. The region regression also checks zero run work.

QJ cost 5.6 M per group before. The harness freed millions of small cells
between timed scans. On the supplied binary, raising glibc mmap/trim to
1e9/1e11 changed new/owner CPU ms from 456/466 to 68/62 with equal rows
and unchanged reads. Compare now keeps the formatted cells in one buffer.

Separate breach of “not so far ahead” and drain speeds. Many regions can
subscribe to one pending read without filling the device. Count excess
waiters against the CPU refill, one worker wave cold, then measured cover.
One worker facing 2,048 subscribers stops after one replacement and resumes
the head on delivery. This did not explain the measured CPU spike.
