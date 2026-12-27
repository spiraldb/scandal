# Joined27

Started at efdb7c063. Merged joined22 b7699529a in 72569f3e6 and textkeys
669fb7d5c in ef168782e. Joined25 tip 5b3f7aeb1 was already an ancestor.
Kept the newer scoped readers, pin publication, shared store and resume types
where the earlier lint pass on textkeys overlapped. Kept the dictionary waits,
physical dictionary identity, ordered comparison counts and PLAIN decoding.

Gate logs, commands and timing records are in /mnt/nvme/sn/bench/joined27.
Ohm, six build jobs, CPUs 0–11, workspace defaults. Optimised generators use
fuzz with 16 codegen units and debug assertions. Seeds run in disjoint
processes. The Iceberg generator advances one continuous random stream.
Host aggregates count 40 inputs × 50 SQL comparisons each.
