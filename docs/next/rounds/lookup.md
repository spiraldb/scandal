# Index lookup and shuffled reads

At 7bb658f96 the two expensive loops can be measured separately. [Condition::truth](../../../crates/scandal-next/src/condition/truth.rs) folds every literal into the answer for a zone, even for a prepared set. Preparing a hash table for rows does not shorten that loop.
Use the public proof and filter calls on the same sorted values to separate them from key reads and decoding. Compare against known matching positions and charge payload to both.

For training, compare consecutive slices of the same permutation. Count work per delivered row, including the first cold batch. Repeating hot addresses would test a different kind of reuse.
Disposable drivers and measurements live in `/mnt/nvme/sn/bench/lookup`. No engine changes.
