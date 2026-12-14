# Evaluating the unproven rows of a dictionary filter

Use `ScanOptions::new().with_partial_dictionary_evaluation(true)` to
enable this experiment on one scan. The default is off. The host creating
that scan can restore the original path by passing false. The switch leaves
ordering, windows, optional evidence and ordinary dense dictionary
pushdown unchanged.

The planner may select a dictionary for a static partial predicate when
the field has no other consumer. A cached column, shared projection,
dynamic expression, unsafe dictionary expression or input that needs
staging keeps the normal path. A synchronous chain yields back to this
decision before it would consume partial codes. The worker and compute
task obtain their scopes from the same proof state used for direct
evaluation. The cache holds a value mask for the dictionary and predicate.
Codes and ancestor validity cover only unresolved rows. A full mask can
skip codes only when nullability and other consumers permit it.

A negative result removes only the evaluated rows. A positive island
survives even if no evaluated code matched. Existing cached columns narrow
by the mask relative to all live rows. Partial codes never enter that
cache as a complete column and cannot publish a full filter bitmap.

## Results

Eight alternating [process pairs](dictionary.csv), seven trials of ten
scans per shape in each process. One ordered worker materializes and
checks every output ID and any projected string. Each request has eight
4,096-row partitions sharing one value table. The proven zone moves
between partitions, leaving two outstanding runs. Each timing scan starts
fresh, with late reads and no observer. The independent reference uses
plain strings. Both encodings are also checked against scalar prefix
matching with nullable ancestors and keys handled explicitly.

Median µs per scan and median paired wall change, compared with 01898049.

| Case | 16 entries | 4,096 entries |
| --- | ---: | ---: |
| All match | 753 → 656 (−13.0%) | 978 → 689 (−29.4%) |
| Mixed | 842 → 761 (−9.7%) | 1,013 → 849 (−15.9%) |
| No residual hits | 752 → 696 (−7.4%) | 899 → 776 (−13.8%) |
| Nullable codes | 1,137 → 1,015 (−10.6%) | 1,370 → 1,057 (−23.0%) |
| Nullable parent | 1,226 → 1,007 (−17.8%) | 1,508 → 1,058 (−29.7%) |
| Also projected | 1,218 → 1,221 (+0.2%) | 1,176 → 1,167 (−1.1%) |

In the all-match case the opt-in removed all 28,672 code decodes. The
projected case still decoded 32,768. In the no-residual-hits case the
4,096 proven rows survived. A wholly negative table has no sound positive
island and already skips codes. The largest paired median regression on
plain controls was 1.1%. The small changes are inconclusive on this node.
These are resident scans. The timing run predates the final guards for
staged inputs and synchronous chains, which these single-filter inputs
never exercise. The separate I/O regression reverses completion order,
checks buffer coverage, and exercises enabled and disabled scans on the
same binary. It requires code decodes to return after rollback.

An [independent timing repeat](dictionary-reviewed.csv) on the reviewed
implementation at d17a1857 includes both final guards. The same eight
pairs of processes and all 28 shapes reproduced the code counts. All-match
fell from 754 to 664 µs with 16 entries (−11.7% paired), and from 978 to
694 µs with 4,096 entries (−29.2%). Mixed fell 9.2% and 16.3% respectively.
The largest increase on plain controls was 1.2%. These runs used CPU 30
while other workloads shared the node.

## Profiles and boundaries

Linux perf sampled user CPU at 499 Hz with call chains. All four profiles
reported zero lost samples. The [scaling](scaling.md) CPU driver showed
the old slot reconstruction on 176 of 628 parent stacks. The new
retention lookup occurred on 2 of 496. Maximum within-thread sample
gaps were 6.01 and 4.01 ms. Across all dictionary and plain arm shapes,
LIKE frames appeared on 117 of 1,205 parent stacks and 76 of 1,053
candidate stacks. Both had 4.01 ms maximum gaps. These are sampled
stacks, including setup. They cannot count expression invocations or
attribute short gaps to contention.

[Repeated Parquet decodes](repeats.md) need separate treatment. A
partially proven dictionary mask does not share decoded pages. The
observed repeats do not justify extending physical buffer lifetimes.

## Reproduce

Use the trusted Ohm shell, the same codegen settings on both builds
and CPU 30. The parent used the same resident driver with the opt-in
removed. The normal test target checks rollback, shared projections,
staged list offsets, nullable inputs and a preceding filter. Run
`measure_partial_dictionary` separately on each optimized binary.

```sh
cargo +ohm test -p scandal --locked --profile ci --test partial_dictionary
cargo +ohm --config profile.samply.codegen-units=16 --config profile.samply.debug=false \
  test -p scandal --locked --profile samply --test partial_dictionary --no-run
taskset -c 30 "$binary" --ignored --exact measure_partial_dictionary --nocapture
```
