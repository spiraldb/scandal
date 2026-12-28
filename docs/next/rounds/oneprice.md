# One price inside a file

The existing exposure and retirement operations publish the number of outstanding strips.
Prices read a relaxed snapshot. A single strip bears its own CPU cost.
No new lock or traversal is needed. The first publication can see only one strip.
