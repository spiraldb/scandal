# Output
No seam changes requested.

`Output<K,T>` moves a frontier continuation T beside the sole Rows for its range.
Offer children to the worker packet, pop locally, exchange to publish changes
and claim again. False means busy and preserves the packet. Flush before
waiting for the head or leaving a turn. Drop flushes. Dropped wanted rows
fail with Lost at their position. Cancel cannot replace an earlier end.
The window bounds starts in root addresses. The head always fits. A region
can cross the edge until the frontier supplies a legal cut. Atomic samples
are independent. ArcSwap publishes the selection to detached and newly cut
rows. Tightening intersects open and held-back rows. Ready batches have committed.

One lock per packet should have sufficed. Tree updates inside it still scaled
with every region and a full window attracted millions of empty claims.
Publish the first waiting row and hold a contiguous packet at one ring position.
A packet can arrive before its cuts. The ring splits at its outside edges.

Standalone example output, Ohm release, LTO off, 16 codegen units. Counts
first with private work off. Checked each range, value, count and work checksum.
At 32 workers these are finish packets / locks / allocations, ordinary then cut.

    140/1   5000/5000/5011  5000/5000/5051
    140/7    715/715/723     715/715/763
      6/166  579/579/587     579/579/842
Combined exchange adds up to one initial claim per worker. Failed tries take no
section. A busy benchmark worker yields and retries. A real worker can change role.

The final ALL=1 quiet.sh session, three rotating rounds. Median private control /
summed thread CPU in percent. Each cell is preclaimed finish / exchange, which
also claims from a full frontier. Values already made, host drain after timing.
Cut splits every thousandth region into 40, each with full private work.

    µs/items     cut        1 worker       16 workers      32 workers
    140/1         no     99.43/99.46     98.75/99.05     97.31/97.39
    140/1        yes     99.59/99.48     98.84/98.11     97.82/96.23
    140/7         no    99.66/100.19     99.53/99.46     99.51/99.53
    140/7        yes    100.22/99.63     99.61/99.06     99.65/99.42
      6/166       no     98.65/98.23     98.88/98.20     98.68/97.41
      6/166      yes     98.40/98.06     98.69/98.06     98.47/97.51

At 32 the 98% bar holds for packet finishes. Single returns and 6 µs
exchange miss. Singles still contend. Exchange adds retries and frontier moves.
16 Output tests including 20,000 serial comparisons and seven core Loom models
including three for Output passed. No scan wiring or integrated trial run.
