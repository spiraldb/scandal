# One worker on the DataFusion host

I expected each step to rescan parked regions, raising Ir per group.
The false assumptions were that joining bitmaps was cheap and that
comparison outside the timer could not affect the next timed allocation.
Keep masks packed and store formatted cells together between scans.

Callgrind, one partition, Owner::step only. Supplied compare in count mode,
inclusive M Ir. 12 and 196 use the first whole groups of SF1 and SF30,
with original pages and shortened footers (files in target/onecpu).
QJ filters on quantity, QG counts with the extra date range.

    groups                 12       49      196
    QJ total               67      277     1097
      eval_indices<u32>    22       90      360
    QG total             1015     4221    16500
      selected_in         692     2917    11311
        visit_runs        440     1844     6989
        from_ranges       251     1068     4300

QG turned bitmaps across evidence boundaries into runs and rebuilt them.
RowSet::union_all appends packed pieces within the bitmap space budget.
Work depends on this selection alone. At 49 groups selected_in now costs
87 M, visit_runs zero. scripts/onecpu.py runs compare --scan-only on
serial2.sql and four files, asserting max/min Ir per group ≤1.10.
Fixed M Ir/group at 12, 49, 196, 1465 (no warmup or comparison work)
are QJ 5.96 5.65 5.57 5.58 and QG 9.94 9.73 9.75 9.76. Both pass.

Separate breach of “not so far ahead” and drain speeds. Many regions can
subscribe to one flight without filling the device. Count excess waiters
against CPU refill in constant time, one worker wave cold, then measured
cover. With 2,048 potential subscribers one worker stops after one
replacement and resumes the head on delivery. This was not the CPU spike.

On supplied QJ, raising glibc mmap/trim to 1e9/1e11 changed new/owner CPU
ms from 456/466 to 68/62 at equal reads. Freeing millions of small cells
between scans distorted both arms. Paired supplied → fixed, owner at 1,
QJ default 471 → 64, QG raised 497 → 115, Q6 raised 855 → 315.

Both binaries use Ohm 1.100.0-18. Local release defaults and LTO off,
16 codegen units. Three alternating warm pairs through quiet.sh.
Both serial suites matched at 1 and 8. Default allocator, present/owner
median CPU ms, reads and approximate decimal MB.

    SF    query   1 CPU       reads     MB       8 CPU       reads     MB
     1    QJ       63/62      114/57     5.74     83/87      144/117    5.74
     1    QG       69/116     153/250   13.93    106/154     208/250   13.97/13.93
     1    QA      141/150      51/57    31.69    195/165      51/57    31.69
     1    Q6      223/305     228/448   48.16    314/373     297/448   48.17
    30    QA     4253/4513   1467/1577 968.2    5323/5015   1467/1577 968.2
    30    QH      953/1150   1467/1469  36.28   1192/1447   1467/1469  36.28

Both SF30 sums matched. The timeout did not reproduce. Pushed aggregates
still use about one core at 8. DuckDB was not rerun.
Lattice d772de28 → fixed CPU ms at 8/32, raised thresholds, same session.
SF30 LIKE 2037 → 2100 / 2893 → 2861, hits 1% 1668 → 1720 / 2031 → 2087.
All within 5% on both measures. Counts matched 51,428,430 and 1,005,457
rows. Owner reads 3070/3118 (~101 MB) and 1800/1800 (~879 MB).
Core, kernel, region and DataFusion tests passed. generated_cases 6250/6250.
