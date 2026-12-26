# Tablet follow-up

## One list row

The owner's expression pushdown line applies. In lattice/elements, mapping asks
for both boundaries before element selection. For id 5003 (local row 1002),
that means offsets [1002,1004) at 161168..161176. They select elements
[1503,1506) at 173176..173188 (5003 % 4 = 3).
The useful payload is 8 + 12 bytes. The declared inputs are 10004 + 15000.
There is no narrower bid. Anywhere prices a cut through an opened leaf (D85).
`Ends::stride` locates existing concat pieces, never rows within a leaf.

Proposal only — declare `file.bytes(range)?.stride(width)?` on a leaf. Validate
length = rows × width with checked arithmetic. Promise that a row-aligned
slice opens independently with local row zero. Keep the existing whole input
for dense scans. Price contiguous runs of selected rows plus gaps against
one whole read using unpaid bytes, available slots and exposed delay.
Key each slice by its interval and reuse coverage. No child per row.

## Author surface

Clone Ends to reuse boundaries for parts and materialized statistics.
Wrapping only affected groups in Rows::deletes avoids fabricated flags.
File::config replaces File::identity, names the objects and defaults to Owner.
Unrelated hosts retain their Config::new default.
Ends::zones replaces the unused Zone re-export. Bloom follows the same paths
as Zones. A file-wide miss on [1] can skip even lazy group construction.
The predicate compiler currently extracts membership on top-level fields.
Dense count gets 11500 from the suffix. Mixed deletes give 500 of 600.

## City miss

Owner lines on one weighted evidence lattice, projection coverage and fetching
ahead. I traced choose, price, ahead and issued spans with a frozen serial host.
These are quoted nanoseconds, never elapsed time.

| Link | First exact | Bloom saving | Miss reads/bytes before | After |
|---|---:|---:|---:|---:|
| Local 3 GB/s 100 µs | 112980 | 56490 | 9/113469 | 3/65608 |
| 1 GB/s 50 µs | 63764 | 31882 | 9/113469 | 3/65608 |
| 100 MB/s 30 ms | 30024348 | 15012174 | 7/80461 | 3/65608 |

First group exact bid = 4000 × 3 plus one trip and transfer + 0.5 ns/B
on 1176 known bytes (dictionary 36, index 640, validity 500). Codes are
behind the index. Separate validity hides the unmasked dictionary proof.
The Bloom wins on every link at 50% prior, zero extra bytes (same dictionary)
and 36/16 = 2.25 ns. The id column never enters that bid.

The comparison mask skipped membership, unlike scalar evaluation. Two useless
trials on the faster links even trained the planner to skip the third.
So codes and validity became required for the exact test. Only then did
the issuer buy id (32000) and the price index (1008) at half odds with
spare slots and less than a trip in flight (8000 B versus 300000 or
50000 B). On the slow link the suffix group finished its exact test first,
so the estimated probability of needing these projections fell to zero.
The third group's dictionary and city pages are already inside the 65536 suffix.
Checking membership before bounds leaves just that suffix and two 36 B reads.

For id 5003 the resident zones beat exact (8625 saved of 34500 at zero cost).
The middle group's 20000 id bytes decide the row. On all links before and
after, 8/112642 including both list leaves. Full scan stays 16/286532,
11500 rows. Lima stays 18/286532, 2464 rows. Tablet comparisons pass.

Ohm passed condition tests, tablet, format (including the guide), the Parquet
membership differential and 2000 generated seeds. For the last two I used
`-Zohm-defaults=no` after custom-labels refused sharing. No wall timings,
full workspace run or independent review.
