# Region

`Region<Walk>` explores and `Region<()>` evaluates. One partition operation owns the
physical cut, candidates, condition and non-null facts, pending deletes, rechecks,
column walks, leaves and decoded coverage. The next candidate never defines a second end.
The prefix takes the leaves it reached. Crossing openings, suffix facts and decoded
backings are shared. A split visits discovered obligations, never the unopened file.
Packing joins ordered compatible groups before decoding. Withdrawal starts from live rows.
Only Region changes candidates or facts and computes leaf offsets. A mask is applied
by rank in its tested rows and can only reject open candidates. Both wait and credit
refusal park compactly. Visit still reports findings, with dictionary semantics unchanged.

## Independent model

300 randomized files of three groups, including gaps at 2^40 strides and near u64::MAX,
skewed selections, different leaf cuts, reverse completion, late deletes and zero columns.
Before integration both tests passed. Four temporary mutations failed separately and were removed.

- 110 shifted evidence without clipping and returned 17..110 instead of 17..20.
- 111 skipped pending deletes with zero columns and kept six rows instead of three.
- 114 ended the left half at the next candidate, producing 10..16 and 13..20.
- 147 gave withdrawal 10..20 instead of 10..12 plus 16..17.

Two stronger checks caught mistakes in my implementation. Inspecting the right half
immediately saw 51 candidates instead of 47. Access now scopes the shared backing.
Rejoining a cut leaf visited four values twice. Append now unifies the crossing opening.

## Checks

Core lines fell from 6,754 at b90160f5 to 6,745, counting comments and blanks under
scandal-next/src and excluding test files and test-only items. Ohm rejected custom-labels
sharing. Used -Zohm-defaults=no, trust off, five jobs, ci profile and core opt-level 2.
