# Selection and link

Replace Selection with the core import. Rows hashes packed run edges and bounds, then checks rows on a hit.
Link::land reserves and publishes with two relaxed atomics. Estimate uses eight samples spanning <35 minutes.
Four reads and 1 MiB or 1 ms unlock measurement. Same-size serial reads need the host rate to infer delay.
Overlaps use delivery intervals. A window starting mid-queue can overstate latency. Price = latency × rate.
Seven focused Ohm tests and isolated Loom passed. Signed latency / rate errors (%) with ±2% jitter and reversed callbacks.
| Device | 8 reads | 32 | 64 |
|---|---|---|---|
| Local 100 µs, 3 GB/s | -2.12 / -0.34 | -0.06 / +0.04 | +0.42 / +0.21 |
| After 64 local reads, 900 µs, 0.4 GB/s | -1.98 / -0.41 | +0.10 / +0.06 | +0.50 / +0.22 |
| Store 30 ms, 1 GB/s, 8 streams | +0.49 / +0.06 | -0.60 / +0.03 | -0.48 / +0.21 |

Ohm release Divan ns/op, median of three medians on a busy machine, alternating rows at 1K / 64K / 1M.
Digest 191/3801/64660, all 36/37/37, count 4.1/4.3/4.2, first 625/3112/40430, clip 483/2718/38570,
meets 50/49/50, and 840/6794/93810, hit 41/169/3427, miss 1.7/1.7/1.8. Digest misses the 64K 1 µs estimate.
Landing 12 ns (1 thread), 879 ns (32, range 704–1070). Use --sample-count 96 --sample-size 524288 for landing.
Temporary binary with scandal (no defaults), scandal-next and divan 0.1.21, cargo +ohm run --release -- --bench.
```rust
use divan::{Bencher, black_box};
use scandal::kernel::RowSet;
use scandal_next::{selection::{Rows, Selection}, link::{Estimate, Link}};
fn main() { divan::main() }
macro_rules! rows {
    ($name:ident, $bit:literal, |$a:ident, $other:ident, $n:ident| $op:expr) => {
        #[divan::bench(args = [1024, 65536, 1048576])]
        fn $name(b: Bencher, $n: u64) {
            let make = |bit: u64| Rows::from(RowSet::from_indices((0..$n).filter(|i| i & bit == 0).collect()).unwrap());
            let ($a, $other) = (make(1), make($bit));
            b.bench(|| black_box($op))
        }
    }
}
rows!(digest, 2, |a, _b, n| Rows::from(black_box(a.as_set()).clone()));
rows!(all, 2, |_a, _b, n| Rows::all(black_box(0..n)));
rows!(count, 2, |a, _b, n| black_box(&a).count());
rows!(first, 2, |a, _b, n| a.first(n/4));
rows!(clip, 2, |a, _b, n| a.clip(&(n/4..3*n/4)));
rows!(meets, 2, |a, _b, n| a.meets(&(n/2..n)));
rows!(and, 2, |a, b, n| a.and(&b));
rows!(hit, 1, |a, b, n| a == b);
rows!(miss, 2, |a, b, n| a == b);
#[divan::bench(threads = [1,32])]
fn landing(b: Bencher) {
    let link = Link::new(Estimate { latency_ns: 100000, bytes_per_s: 3000000000 });
    b.bench(|| link.land(black_box(1048576), 0, black_box(450000)))
}
```
