# The recording that the model reads

One directory for each case, two files of JSON lines and one object. Times in ns, measured on one quiet core.

`scan.json`: `{"case","rows","ordered","limit","rank","columns":[{"name","role":"filter|output|both"}],"device":{"latency_ns","bytes_per_s","slots"},"memory","host":{"take_ns","wake_ns","partial_ns"},"needs_cpu_ns"}`

`units.jsonl`, one line for each thing that is read, opened or decoded once: `{"id","column","kind":"meta|zone|dict|page|segment","object","offset","len","rows":[from,to],"open_ns","bytes_open","cut":"anywhere|whole"|[row,...],"needs":[id,...]}`

`rows.jsonl`, one line for each finest stretch between two legal ends of any column, at most 8,192 rows: `{"rows":[from,to],"decode_ns":{"col":ns},"test_ns":{"filter":ns},"pass":{"filter":rows},"zone":{"filter":"none|all|some"},"out_rows","out_bytes","groups","plan_ns"}`

`advice.jsonl`, optional: `{"after_rows","filter","pass_from":<index into rows.jsonl>,"pass":[rows,...]}`, a bound that comes or tightens after so many rows were handed over.

Decoding a stretch of a unit that can't be cut there costs the unit's whole `decode_ns` over all its stretches again, unless
the opened or decoded value is still held. Whoever needs a field that isn't here adds it, optional, with a line in this file.

## Optional fields that the recorder writes

- `scan.json` `filters`: `[{"name","advice","columns","expr"}]`. `f0`, `f1`… are the conjuncts of the filter, `a0`, `a1`… one tip of `advice.jsonl` each, which only excludes rows.
- `scan.json` `longest_ns`: the longest opening of a unit with what it waits for, and its decode where it can't be cut. `needs_reads`, `needs_bytes`, `device_ns`: the reads that no order can avoid, and their time.
- `rows.jsonl` `encoded_ns`: `{"filter":ns}`, decoding and testing in one, on the values as the codec leaves them. The lesser of this and `decode_ns` + `test_ns` is what a test costs. A dictionary's entries are tested once, in its first stretch.
- `rows.jsonl` `select_ns`: `{"col":ns}`, decoding only the rows that pass every filter. `decode_ns` is of all the rows.
- `rows.jsonl` `emit_ns`: projecting, adding up or grouping `out_rows`. `answered`: columns whose zones already hold what the aggregate asks.
- `advice.jsonl` `of`: which dynamic filter of the host the tip belongs to. A later tip of the same one replaces it.
- `units.jsonl`: an `object` with `len` 0 is not read by itself, its bytes come with a unit it needs. A `dict` counts its decode as opening.
- `scan.json` `host`: `tell_ns` is the waker's own cost of a wake, `fault_ns` the first touch of a page. `partial_ns` is 0 where the host adds up no partials.
- What holds from the start, for `needs_cpu_ns`, `select_ns`, `emit_ns` and `out_*`: the filter, and the tips with `after_rows` 0.
- `call_ns` of a column or a filter in `scan.json`: what one decode or one test costs however few rows it has, measured on one row. `host.batch_ns`: the same for one projection or partial. `decode_ns`, `test_ns`, `encoded_ns` and `emit_ns` are without them where a unit can be cut, so whoever takes many rows at once pays them once.
- `needs_cpu_ns` takes the rows in order, tests each only on what is left to it, applies tips when they are due, stops at the limit, and has no fixed costs, reads or Arrow in it.
- `host.core_visit_ns`: the new core's CPU for each lock visit that the first engine doesn't make, about 10,000 where it makes many (5 to 18 µs in most such cases). It stands for the bookkeeping around a visit, and is the same number in every recording.
