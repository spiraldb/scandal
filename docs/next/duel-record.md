# The recording that the model reads

One directory for each case, two files of JSON lines and one object. Times in ns, measured on one quiet core.

`scan.json`: `{"case","rows","ordered","limit","rank","columns":[{"name","role":"filter|output|both"}],"device":{"latency_ns","bytes_per_s","slots"},"memory","host":{"take_ns","wake_ns","partial_ns"},"needs_cpu_ns"}`

`units.jsonl`, one line for each thing that is read, opened or decoded once: `{"id","column","kind":"meta|zone|dict|page|segment","object","offset","len","rows":[from,to],"open_ns","bytes_open","cut":"anywhere|whole"|[row,...],"needs":[id,...]}`

`rows.jsonl`, one line for each finest stretch between two legal ends of any column, at most 8,192 rows: `{"rows":[from,to],"decode_ns":{"col":ns},"test_ns":{"filter":ns},"pass":{"filter":rows},"zone":{"filter":"none|all|some"},"out_rows","out_bytes","groups","plan_ns"}`

`advice.jsonl`, optional: `{"after_rows","filter","pass_from":<index into rows.jsonl>,"pass":[rows,...]}`, a bound that comes or tightens after so many rows were handed over.

Decoding a stretch of a unit that can't be cut there costs the unit's whole `decode_ns` over all its stretches again, unless
the opened or decoded value is still held. Whoever needs a field that isn't here adds it, optional, with a line in this file.
