# Cursor bytes on Vortex Top-N

DataFusion, eight workers. One count run on local copies of the joined9
binaries and a fresh Ohm build at 705b388d8. C23 read 431 / 874 / 868 MB
at 5ab8a297f / dd42786c2 / 705b388d8. C24 read 83 / 145 / 150 MB.
All four answers including the first engine matched on each query.

The evidence branch alone took C24 from 81 to 147 MB. Checking the
merge and individual changes against column and zone map ranges.
