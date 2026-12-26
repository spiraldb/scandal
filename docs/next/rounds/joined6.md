# Joined6 integration

## Parquet SF1 T6 at one partition

Zonecut (1685866e, merged in 4bfd5d27) introduced the regression in
62eb4bab at the line that became `lattice.rs:365` on 76116636.
`f.undecided(self,r.rows.clone()).is_empty()` in `Lattice::advance`
builds masks for the remaining region to decide whether a scalar proof
should precede division. The current row group can be much shorter.
Each switch between that group and the remaining region replaces the
cached guard mask. Sparse matches in the current group then get unioned
with the untouched suffix over and over, even when division is impossible.

The prediction was that checking coverage before dividing costs one lookup.
The lookup reused a mask only when both spans were identical.
The division decision needs just the existence of an unmet required test.
