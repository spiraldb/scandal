// Glossary entries owned by patterns.html. Only the patterns chapter edits this file.
// Each def: at most 40 words, plain text. "where" is the chapter section that defines the term.
SCANDAL_GLOSSARY.define("patterns", {
  "point-lookup": { def: "A read that fetches a handful of rows by row id or key instead of scanning. Lookups run in batches over a segment cache, so each segment is paid for once.", where: "matrix.html#host-grid", code: "Probe" },
  "wave": { def: "A batch of point lookups executed together: row ids are sorted and deduplicated per chunk and their reads submitted as one batch, so neighbouring segments coalesce.", where: "matrix.html#host-grid", code: "WaveExecState" },
  "sorted-probe": { def: "Matching a sorted key stream against a file's zones with a forward-only cursor. It returns the matching rows, or for an anti-join every other row.", where: "patterns.html#sorted-probe", code: "SortedProbe" },
  "semi-join": { def: "A join that keeps the rows of one input that have at least one match in the other, and returns no columns from the match.", where: "patterns.html#sorted-probe", code: "MatchMode::Include" },
  "anti-join": { def: "A join that keeps the rows of one input that have no match in the other.", where: "patterns.html#sorted-probe", code: "MatchMode::Exclude" },
  "gallop": { def: "Exponential-then-binary search from a cursor that only moves forward: probe 1, 2, 4 zones ahead until the predicate flips, then bisect. Cost grows with the distance moved, not with the zone count.", where: "patterns.html#sorted-probe", code: "ZoneGallop" },
  "k-way-merge": { def: "A merge of K sorted runs into one sorted output. Here it reads zone key ranges first and decodes only the zones whose ranges overlap another run.", where: "patterns.html#merge", code: "Merge" },
  "loser-tree": { def: "A tournament tree that stores the loser of each match at its internal nodes, so the winner and the runner-up of K runs are found along one leaf-to-root path.", where: "patterns.html#merge", code: "LoserTree" },
  "passthrough-zone": { def: "A zone of one sorted run with no nulls whose key range ends strictly before every other run's next zone begins. A merge copies its bytes without reading keys or payload.", where: "patterns.html#merge", code: "check_passthrough_zone" },
  "merge-policy": { def: "How a merge treats equal keys: keep every row, keep the newest run's row, or fold duplicates, for example by summing.", where: "patterns.html#merge", code: "MergePolicy" },
  "positional-delete": { def: "A delete recorded as a file path and row position instead of by value. Iceberg v2 stores positional deletes in delete files that name the data file.", where: "patterns.html#deletes", code: "DeleteSource" },
  "deletion-vector": { def: "A bitmap of the deleted row positions of one data file, stored as a Puffin blob in Iceberg v3. The scan subtracts it from the live rows before reading.", where: "patterns.html#deletes", code: "RowSet::Roaring" },
  "split": { def: "A contiguous row range of a scan assigned to one worker or node, balanced by live rows after zone pruning and deletes.", where: "matrix.html#host-grid", code: "Splitter" }
});
