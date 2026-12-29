SCANDAL_GLOSSARY.define("execution", {
  "stretch": { def: "A contiguous row range whose filter decision settles independently in the evidence lattice. A projection segment starts once every intersecting stretch is settled.", where: "work.html#stretches", code: "work::Stretch" },
  "slot": { def: "A shared synchronization cell for one byte span or Cell value: one maker populates it and many continuations subscribe until it lands.", where: "work.html#stretches", code: "work::Slot" },
  "cursor": { def: "The lock-free-style work coordinator holding ranges of runnable work and fixed worker seats; a worker claims a prefix and republishes the tail.", where: "work.html#frontier", code: "work::Cursor" },
  "worker": { def: "A host-owned handle occupying one seat in a Scan. Each call to worker.step(now) runs one synchronous frontier or CPU turn.", where: "hosts.html#pull", code: "scan::Worker" },
  "work-stealing": { def: "Splitting unclaimed work ranges and page tails at plan-hinted boundaries across seats without a global lock.", where: "parallel.html#frontier", code: "Cursor" },
  "late-materialization": { def: "Settling filter stretches before decoding projected columns, starting each projection page once its intersecting stretches decide, and reading ahead only when spare link capacity allows.", where: "materialization.html#late", code: "" },
  "selection-mask": { def: "A boolean mask selecting surviving rows in a decoded run or stretch.", where: "materialization.html#late", code: "Mask" },
  "conjunct-ordering": { def: "Ordering filter conjuncts through delivery in one time model, charging each shared input at first use and respecting fallible guards.", where: "predicates.html#conjunct-order", code: "finish::rank" },
  "run-ahead": { def: "The bounded speculative distance ahead of delivery—exploring just enough to feed I/O and issuing just enough I/O to feed CPU.", where: "execution.html#worker", code: "" }
});
