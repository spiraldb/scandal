# Which Parquet pages did the ordered worker decode twice?

The [page log](repeats.csv) accounts for all 40 Misaligned and 140 Wide
repeats in the [original stress fixture](../predicate-work.md). Every
repeat was on worker 0 in a different scheduling window. No compressed
page was decoded twice. The wide string predicate itself had no repeats.

| Layout | Anchor rows | Repeated column | Pages | Stored bytes decoded again | Body bytes decoded again | Transfers covering each page |
| --- | ---: | --- | ---: | ---: | ---: | ---: |
| Misaligned | 512 | a | 40 | 62,240 | 61,440 | 2 |
| Wide | 256 | a | 80 | 124,480 | 122,880 | 2 |
| Wide | 256 | row | 60 | 246,960 | 245,760 | 1 |

One transfer served two decodes for every repeated row ID page. Adding
transfer reuse alone cannot remove those decodes. For a, there were two
possible suppliers over the complete scan. The counts do not identify which
transfer supplied which decode. A change in worker affinity alone cannot
address this single-worker case. Repeated bodies accounted for 11.1% of
Misaligned body bytes and 9.7% of Wide. These byte fractions do not measure
decoder time or justify a shared decoded cache.

The diagnostic joins the actual start row of each compute task with the
indexed file offset, row span and stored length. Delivery and physical
coordinates coincide in these two unpruned layouts. The test checks each
page's complete list of intersecting anchor windows against observed
decodes, including pages seen once. Page ordinals are zero-based within
one column of one row group. The two window starts are in row order.
The transfer column counts whole ranges covering each stored page.

Run inside the repository's trusted Ohm shell. The 30 ms profile informs
pricing only in this ordered diagnostic. Memory delivery is synchronous.
Keep these results separate from elapsed-time trials.

```sh
cargo +ohm --config profile.samply.codegen-units=16 --config profile.samply.debug=false \
  test --profile samply --locked -p scandal-parquet --test predicate_work \
  --features page-trace --no-run
SCANDAL_DELAY_MS=30 taskset -c 6 "$binary" --ignored --exact predicate_work --nocapture > ordered.log
sed -n 's/^repeat,//p' ordered.log > repeats.csv
```
