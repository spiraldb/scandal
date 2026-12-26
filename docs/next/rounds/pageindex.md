# Page indexes on the lattice

Prediction — a single row needs one of four pages, and three page minima exclude the rest for label < "043".
Assumption to check — every cheaper description reaches the price comparison before its coarse read.
The nullable value walk skips collection and the direct pack bypasses choice after coverage.

Toy reproduction in scandal-next-toy, selective_reads. Group 2 covers rows 37..74.
For id = -9, reconstruct the logged size with 37 labels of 32,002 bytes each.
For label < "043", use the checked-in shorter page minima. All labels use three decimal digits.
Before repair Serial and two workers at default read both streams whole, fetching no label index
for projection and 519 bytes of index for the predicate. Two workers at 1 GB/s and 50 µs agreed.
At 100 MB/s and 30 ms neither index was read. Values matched. Six fast-link assertions failed.
