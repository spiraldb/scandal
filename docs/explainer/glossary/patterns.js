SCANDAL_GLOSSARY.define("patterns", {
  "sorted-probe": { def: "Matching a sorted key stream against a file's zones with a forward-only cursor. It returns the matching rows, or for an anti-join every other row.", where: "patterns.html#sorted-probe", code: "operator::probe::SortedProbe" },
  "semi-join": { def: "A join that keeps the rows of one input that have at least one match in the other, and returns no columns from the match.", where: "patterns.html#sorted-probe", code: "MatchMode::Include" },
  "anti-join": { def: "A join that keeps the rows of one input that have no match in the other.", where: "patterns.html#sorted-probe", code: "MatchMode::Exclude" },
  "gallop": { def: "Exponential-then-binary search from a cursor that only moves forward: probe 1, 2, 4 zones ahead until a zone could hold the key, then bisect. Cost grows with the distance moved, not with the zone count.", where: "patterns.html#sorted-probe", code: "ZoneGallop" },
  "k-way-merge": { def: "Combining several runs ordered by the same comparator. Overlapping keys require a policy for equal values.", where: "patterns.html#merge", code: "operator::merge::Merge" },
  "passthrough-zone": { def: "A sorted block that can pass through a merge without decoding because its range is disjoint and its representation already suits the output.", where: "patterns.html#merge", code: "check_passthrough_zone" },
  "merge-policy": { def: "How a merge treats equal keys: keep every row, keep the newest run's row, or fold duplicates, for example by summing.", where: "patterns.html#merge", code: "DuplicateKeyPolicy" },
  "positional-delete": { def: "A removal identified by a file version and an original row ordinal. Pruning earlier rows leaves that ordinal unchanged.", where: "patterns.html#deletes", code: "DeleteSource" },
  "deletion-vector": { def: "A bitmap of deleted positions in a particular data file. Visibility checks subtract these positions before committing winners or aggregate results.", where: "patterns.html#deletes", code: "RowSet::from_roaring" },
});
