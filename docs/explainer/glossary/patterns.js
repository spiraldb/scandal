// Glossary entries owned by patterns.html. Each def <= 40 words.
SCANDAL_GLOSSARY.define("patterns", {
  "point-lookup": { def: "Fetching sparse rows by global row ID or indexed key in batched waves over S3FifoCache.", where: "patterns.html#probe", code: "Probe" },
  "wave": { def: "A bounded batch of point lookups sorted and deduplicated by chunk to coalesce random reads.", where: "patterns.html#probe", code: "WaveExecState" },
  "sorted-probe": { def: "Forward-only driver matching a sorted key stream against zone bounds for semi-joins and anti-joins.", where: "patterns.html#sorted-probe", code: "SortedProbe" },
  "semi-join": { def: "Returning table rows whose key appears in a sorted probe stream (MatchMode::Include).", where: "patterns.html#sorted-probe", code: "MatchMode::Include" },
  "anti-join": { def: "Returning table rows absent from a sorted probe stream while skipping unmatched zones (MatchMode::Exclude).", where: "patterns.html#sorted-probe", code: "MatchMode::Exclude" },
  "gallop": { def: "Exponential-then-binary search advancing monotonically across zone bounds in O(K log(Z/K)) comparisons.", where: "patterns.html#sorted-probe", code: "ZoneGallop" },
  "k-way-merge": { def: "Compacting K sorted runs into one sorted stream by combining zero-decode passthrough zones with overlap clusters.", where: "patterns.html#merge", code: "Merge" },
  "loser-tree": { def: "Tournament tree maintaining the smallest front key and runner-up across K sorted runs in O(log K) comparisons.", where: "patterns.html#merge", code: "LoserTree" },
  "passthrough-zone": { def: "Non-null zone whose max key strictly precedes every other run's front min key, spliced raw without decoding.", where: "patterns.html#merge", code: "PassthroughZone" },
  "merge-policy": { def: "Duplicate-key semantics across overlapping runs: KeepAll, LastWriteWins or Combine.", where: "patterns.html#merge", code: "MergePolicy" },
  "positional-delete": { def: "Iceberg v2 delete file listing sorted deleted row positions per data file, subtracted asynchronously via Plan::Deleted.", where: "patterns.html#deletes", code: "DeleteSource" },
  "deletion-vector": { def: "Iceberg v3 Roaring bitmap of deleted row positions applied in 64-row word masks before column reads.", where: "patterns.html#deletes", code: "RowSet::Roaring" },
  "split": { def: "Row-balanced partition produced from cached zone stats and delete cardinalities with zero remote data GETs.", where: "patterns.html#split", code: "Splitter" }
});
