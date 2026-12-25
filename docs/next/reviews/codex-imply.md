**Send back.** I found no wrong-row counterexample with honest evidence and tightening advice. I did find an arrival-order stall, a new quadratic path through ordinary scans, and lost pruning when advice tightens.

Read-only review of `b90160f5..96baeff8`. No builds or tests. Rust paths below are relative to `crates/scandal-next/src`.

### Correctness verified by reading

- **High confidence.** AND, OR, NOT and IS NULL use the complete predicate for each dictionary and first-null trial. SQL null becomes false only at the final mask. Unused entries weaken proofs safely. Null entries are removed before testing values. `condition.rs:237–253,304–320,351–355`.
- **High confidence.** A missing null count cannot establish validity. The synthetic zero describes the non-null case, and each possible first null vetoes an incompatible decision. A child's zero count cannot establish its parent's validity. `condition.rs:122–136,283–295,586`.
- **High confidence.** Coverage is clipped into root coordinates, then intersected with open candidates. Applied exclusions cannot be restored. Multi-column predicates cannot use dictionaries. Joint zone evaluation requires matching cuts. `condition.rs:263–281,300–302`, `known.rs:37–39,73–98`.
- **High confidence.** Dictionary and null trials share one snapshot. An older advice conclusion can still exclude after tightening because advice never contributes satisfaction. Its generation is used for accounting. `condition.rs:283–294,305–319,339–375`, `evidence.rs:75–92`.

### Findings inferred from the execution paths

1. **High — Arrival order can still stall an ordinary scan.** Take A `[7,NULL]`, dictionary `[7,8]`, zero nulls on row zero, B `[1,-1]`, filter `a>=0 AND b>=0`. Put the evidence directly on the struct or its fields. Withhold another A table.
   Deliver the dictionary first and the implication works. Deliver B first and `ask.rows` falls to one. The two-entry dictionary is discarded on arrival, leaving the redundant table blocking output. The size rule is inherited. The new model bypasses it and the stalled test uses one entry. `explore.rs:180–183`, `evidence.rs:262–266,294–301,455–456,566`. Apply the size decision once at admission, or remove it for evidence already bought.

2. **High — The nullable-parent model supplies facts the scan need never discover.** One valid nullable `s`, required `x=7`, dictionary `[7]`, resident zero count for `s`, filter `s.x>0`. The model inserts parent validity directly. The scan asks for `s.x`, so the parent table can remain unused and the payload read unnecessarily. `evidence.rs:354–368,479–485`, `condition.rs:263–266`. Test this through `Scan`.

3. **High — Tightening loses combined evidence.** For `a=7`, advice `a IS NULL OR a<10`, tighten to `<5`. Give one table the minimum and another the zero count. Each `Recheck` starts with fresh knowledge, so neither can exclude the row alone. The queued read survives. Dictionaries also receive no new trial on tightening, consistent with `docs/next/DESIGN.md:93` but short of `reviews/codex-contracts.md:306`. `evidence.rs:35–40,262–285`, `scan.rs:1095–1105`.

4. **High — Joint proofs depend on placement.** One row, `a=2,b=1`, filter `a<b`. Put A's minimum on the struct and B's maximum on its field. They become separate offers and never meet. Within one offer, staggered arrivals evaluate A and then A+B. Exactly once holds for a dictionary offer, not evidence generally. `evidence.rs:253–278,332–347`.

### Cost

5. **High — New quadratic work and unbounded retained rules across a rejected prefix.** Repeat two-row pages where A's positive bounds and partial zero counts prove only the first row, then B excludes both. Each page leaves a conditional rule. Every subsequent visit scans every old rule. `skip` advances knowledge but leaves rules behind until a batch is cut. P rejected pages can cost O(P²) visits and O(P) retained conclusions. `evidence.rs:87–91,109–112,291`, `explore.rs:253–254,497–507,594–601`.

6. **High — The ledger can predict more than 100% savings.** A nullable dictionary above a struct records no tested count. A child zero count later discharges it with zero tested and positive decided. With 751 rows the estimate becomes 1.001. `evidence.rs:79–81,290–293`, `ledger.rs:126–142`, `policy.rs:33`.

7. **Verified additional work.** Each fresh column visit now clips knowledge eagerly. Each conditional zone proof builds zero-count and all-null masks. Each decision performs further set operations. Removing `Recheck.memo` also repeats whole-table evaluation across batches sharing a snapshot. `explore.rs:762–766`, `condition.rs:122–135,287–294`, `evidence.rs:35–40`.

8. **Medium confidence on the CPU cause.** The reported 58.9→62.9 ms across 80 trials is 50 μs extra per trial on average. The new path eagerly constructs and evaluates every nullable depth, even for mixed dictionaries or established validity. Base skipped both cases. Parquet dictionary entries are already non-nullable, making validity filtering an unlikely primary cause there. `condition.rs:238–253,312–316`, base `condition.rs:299–306`, `crates/scandal-parquet/src/pages/dict.rs:327–333`. The measurements cannot attribute the difference further. `docs/next/rounds/imply.md:31–36,50`.

### Delete next

- Remove rules from finished batches. Nothing there consumes them. Retire expired rules on skips and reconsider surviving rules only when relevant validity grows. `batch.rs:65,206–217`, `evidence.rs:89–110`.
- Compute first-null outcomes once per predicate snapshot. Delete repeated trial construction, the eager clipping of evidence-free visits, and the separate recheck decision path. Use the same closure for arrivals and tightening.

**Send back.**