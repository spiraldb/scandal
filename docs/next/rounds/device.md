# Devices
Requested seam change — move Flight’s return guard into Read so issue,
Device::submit and land transfer the same owned token. Today no external
crate can obtain a bare seam Read from fetch or pass one back to land.

The host binds one immutable open File or listed ObjectMeta per exact Source.
Drop the per-scan device on end. The callback queues a packet and wakes
the I/O owner once. It must not block or panic. Use the issue clock’s epoch.
Local follows BLOG_SCAN_ENGINE_MXN wave 11 and BOARD T6. Active pread may finish.
The object_store client owns retries and timeouts as in ObjectStoreDriver.

Both implement seam::Device. With fetch use submit_flights. For each (flight, landing) call Reads::land.
Flight reports a discarded landing itself. A discarded bare Read cannot.
Remote polls one future per GET and returns ready results together.
Scan end cancels pending
requests. Runtime shutdown returns a Dropped error even before first poll.
Local returns the original token vector alongside results. Reader-local
size classes keep up to 16.5 MiB of reusable payload per reader plus padding.
Slices and conversion to Vortex share storage. Cross-read concat copies.

Ohm release, LTO off, 16 codegen units. 12 device tests passed. No full
scan integration, generated_cases, Loom, live cloud or independent review.
Ignored device::tests::measure::bars passed counts first. DEVICE_TIME=1
under quiet.sh failed the local CPU check. One session, five alternating
pairs, median process CPU ratios. Two pread threads on both sides.
200,000 warm 4 KiB reads per side, 819,200,000 bytes, permuted offsets,
64 per turn. Bare reuses one destination per thread. Device includes
asker startup, submission, channel wake, receipt and release of buffers.
Both exclude making flights and destroying tokens.

| Askers | Device / bare | Median receiver CPU |
| ---: | ---: | ---: |
| 1 | 1.245 | 18.6 ms |
| 4 | 1.262 | 18.2 ms |
| 32 | 1.364 | 20.6 ms |

All miss 1.10. Submission loops consumed at most 2.2 ms. At one asker
the median CPU totals were 307.5 vs 247.9 ms. Receipt explains only part.
Store passed at 95.6% of ideal (median of three). Each ran 32 waves of
64 at 30 ms, 2,048 counted GETs, 2,048 bytes, 33–35 packets.

loc.py counts 344 device lines plus one export vs 299 in comparable paths.
Compare host.rs 96–103/121/123–124/167–171/202–212, new.rs 88–104 and
store.rs 101–110 total 51. Unix io_driver.rs 507–597 adds 78 and Tokio
object_store_driver.rs 157–346 adds 170. Old hosts still need these paths.
