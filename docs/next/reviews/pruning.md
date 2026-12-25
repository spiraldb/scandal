# Review: can pruning return wrong rows?

Reviewed commit 8acfb57b in `/mnt/nvme/scandal-next-review`, by reading only. No test, build or
reproduction was run, so every trace below is from the code. Paths are relative to `crates/`.

Result: one real wrong-rows defect, which the default Vortex writer does not trigger. One unstated
contract on dynamic conditions that loses rows when a host breaks it. Nothing found in the Parquet path.

## 1. High: a zone map below a dictionary is read as statistics of the values

`scandal-next-vortex/src/column.rs:48-52`, with `scandal-next-vortex/src/stats.rs:34-37`.

`Column::plan` recurses into the codes of a `Dict` layout (`column.rs:56-60`), directly or through
`Chunked`. If it meets a `Zoned` layout there, it attaches the zone map as evidence for the field. The
map holds min and max of the codes. `stats::zones` takes the dtype from the layout, so the table has
the dtype of the codes. The only later check is the dtype check at
`scandal-next/src/condition.rs:187-191`, which passes when the codes and the field have the same type.

Table `a: u16 = [1000, 1000, 5, 5]`; dictionary `[1000, 5]`; codes `[0, 0, 1, 1]`; zone min 0, max 1.

| predicate | proof on the zone | expected | actual |
|---|---|---|---|
| `a = 1000` | max 1 < 1000, all excluded | rows 0, 1 | none |
| `a < 10` | max 1 < 10, no nulls, all proven | rows 2, 3 | rows 0, 1, 2, 3 |

If the types differ (a string column with u8 codes), the same check returns an error, which
`scandal-next/src/evidence.rs:245` propagates, so a readable file fails to scan.

Reach: the default writer puts `Zoned` outside `Dict` (`vortex-file/src/strategy.rs`, `ZonedStrategy`
wraps `DictStrategy`), so its files are fine. A custom strategy or another writer can produce this layout.

Fix: in the `Zoned` arm, return the child plan without evidence when `self.dictionary.is_some()`.
Add a test with a u16 column and a `ZonedStrategy` for the codes.

## 2. Medium: exclusions by a dynamic condition are permanent, and nothing states or checks that it may only tighten

`scandal-next/src/evidence.rs:33-49` (the memo unions), `evidence.rs:210-221` (findings from the first
visit), and `Known`, which never reopens rows. `Conditions::compile` accepts any dynamic node.

Vortex's contract for `DynamicExpressionSource` (`vortex-functions/src/dynamic_expression.rs`) allows
replacement by any predicate. It only requires a new generation number.

Table `a = 1..=30`, zones of 10 rows, filter `a < x`. The scan starts with x = 5, which excludes zones 2
and 3. The source is then replaced by x = 25. Under the final predicate the rows are 1..24, but
the scan can return at most zone 1: rows 11..24 are lost. Dynamic conditions are otherwise only advisory
(`scan.rs:232-233`), so the host filters again, but it cannot restore missing rows.

The same happens for:
- a dynamic comparison below a negation, where a tighter bound makes the condition looser;
- `DynamicComparison` with `default = false` and no value yet. The snapshot is `false`
  (`scandal/src/compile/program/dynamic.rs:43`), so every zone that has a table is excluded before
  the bound arrives.

Top-N bounds and completed join filters only tighten, so they are safe. Not checked: whether any host
in this repository sends another kind.

Fix: state the rule on `Conditions::compile` ("each later predicate must imply the earlier one"), and
prove nothing for a dynamic node that has no value yet or is below a negation.

## 3. Low: a proof that fails to evaluate fails the scan

`scandal-next/src/evidence.rs:41`, `:236` and `:245`. The comment at `:224` says evidence is optional,
but that holds only for loading. An error from `prove` or `prove_values` is propagated. No wrong rows.
Fix: decide nothing on error, and count it in the ledger so that it stays visible.

## 4. Low, unverified: the rule for truncated maxima does not see through extension types

`scandal-next/src/condition.rs:407` (same check in `scandal-vortex/src/format/zone_table.rs:661` and
`scandal/src/compile/stats_expr.rs:187`). The rule drops an inexact maximum that equals the minimum, but
only for `Utf8` and `Binary`. For an extension type stored as a string, rows `["aaab", "aaac"]` with both
bounds truncated to `"aaa"` and the maximum not rounded up, `a > 'aaa'` would return none of the 2 rows.
I found no reader that produces such a column with such statistics today.
Fix: test the storage type of an extension.

## Judged sound by reading

- **Nulls and three-valued logic.** Proofs that rows pass need a null count of 0. A missing null count
  stays unknown, including the Parquet page index and row groups. All-null pages have no bounds. AND and
  OR combine correctly. NOT has no rule, so it proves nothing.
- **Floats.** NaN bounds are dropped on both sides and signed zeros are widened. In total order a proof
  needs a NaN count of 0. IEEE order without that count declines `!=`.
- **Strings.** Truncation flags, unknown maxima, LIKE prefixes with escapes, and maximum code points.
- **IN lists.** Long lists use their extrema or an exact integer set.
- **Casts, decimals, timestamps.** Statistics pass only through casts that keep order and cannot fail. A
  different decimal type, unit or time zone is a dtype mismatch and proves nothing. INT96 bounds are
  dropped if either overflows the unit.
- **Parquet.** Deprecated min/max are masked (`scandal-next-parquet/src/stats.rs:136`), the column order is
  checked, and page counts and page starts are checked against the offset index.
- **Page alignment.** `root_rows` is the only shift from node rows to root rows, and it clips. Proofs
  over several columns need identical cuts.
- **Dictionaries.** Used only if every data page is dictionary-encoded. Unused entries only weaken
  a proof. Nulls are handled apart from the values.
- **Fallible predicates.** They wait for all earlier conditions and are never evaluated on dictionary
  values. A dynamic condition that may guard one becomes required.
- **Limits and deletes.** Rows count as certain only with no pending deletes, no dynamic condition and
  no open condition. Deletes apply before any row is evaluated.
- **`row_idx`.** `is_infallible_expr` does not reject it, but executing it always returns an error,
  so it cannot produce wrong rows.

## Gaps in the tests

`proofs_agree_with_exact_filters` (`scandal-next/src/condition.rs`) covers nulls, NOT, OR and both float
orders. It does not cover negative NaN, casts, LIKE, IN, decimals, timestamps or dynamic conditions.
Those parts rest on reading alone.
