# Format API

## One home per fact
A reader describes tables as `Rows` and columns as `Col`. Scandal schedules the work. The format prelude exposes 15 operations.
`File::bytes`, `known`, `parse`, `each`, `Ends`, `structure`, `concat`, `any_of`, `array`, `leaf`, `dict`, `list`, `nullable`, `deletes` and `evidence`.

| File fact | What to write | What fails |
|---|---|---|
| Object | `File(name, revision, len)` names an immutable file. | A conflicting length or stale delivery fails the scan. |
| Location | `file.bytes(a..b)` names absolute `[a,b)`. Empty ranges bind locally. | Reversed ranges or ends past EOF fail. |
| Literal | `known(x)` gives a typed `Cell<T>`. | Source spans and child plans cannot be literals. |
| Computed value | `parse(inputs, f)` returns a cell. Name each operand. | Missing or mistyped operands fail to compile. Cycles fail at bind. |
| Footer | Parse the last field for the range. Return `any_of([parse(file.bytes(range), readFooter)])`. | Reject bad magic or length underflow. |
| Inline links | Parse all headers in one extent together. Return slices. | The reader test rejects a chain of reads inside the extent. |
| External links | Return a plan for the next extent. Expose known targets with `when`. | Reject cycles and unlisted targets even on cache hits. |
| Reuse | Clone a cell or entry column into each user. | Use outside its scope fails placement. Reader tests flag duplicate opens. |
| File root | Write `Rows(schema, Exact(n), plan)`. Use `Unknown` until resolved. | A conflicting count fails at bind. |
| Independent column | Use `Col(type, count, plan)` for entries or elements. | A child count fails to compile. Only roots take `Exact(n)`. |
| Fields | Use `structure(each(i => field(i)))` in schema order. Vectors convert to `each`. | Wrong arity, type or length fails at the field edge. |
| Pieces | `concat(ends, each(p => part(p)))` passes index, rows and any span. | Missing children or wrong lengths fail at bind. |
| Row ends | `Ends(rows)` lists increasing local exclusive ends. | Reject repeats, overflow and a final end unequal to the parent count. |
| Byte ends | Use `Ends.pairs(base, sizes)` for cumulative row and byte ends or `Ends.stride(base, width)`. | Bad spans or zero width fail. |
| Deferred plan | `any_of(routes)` takes equivalent plans or plan cells in any order. | Reject empty choices, type changes or changed row addresses. |
| File tag | Put `when(tag, value, plan)` in `any_of` for each known arm. | An unmatched tag fails. Reader tests check visible dependencies. |
| Decoded array | `Col::array(parse(x, decode))` or `Col::array(known(a))`. | Wrong type or full length fails before slicing. |
| Selective values | `Col::leaf(parse(x, open), decoder, cost)` opens or decompresses once. | Missing `len(&T) -> u64` or wrong full length fails. |
| Run | `decode(run, ctx)` follows mask order. Reuse the decoder. | Wrong type or selected count fails. Tests check order and fusion. |
| Cut cost | Give `leaf` a cost of `known(Anywhere)`, `known(At(ends))`, `known(Whole)` or `parse(open, cost)`. | Bad ends or a read just for cuts fail. |
| Dictionary | `dict(codes, entries)` keeps integer sign and width. | Reject nonintegers and reached non-null codes outside the actual table. |
| Lists | `list(offsets, sizes?, elements)` uses n+1 monotone offsets or n offset/size pairs. | Reject null or noninteger indices and invalid ranges. |
| Separate validity | `nullable(values, Present(bits))` means true is present. | Reject `Deleted`, nullable bits and wrong lengths. |
| Interleaved nulls | Return a nullable array or decoder result. A non-null child fits a nullable field. | Reject the reverse. |
| Row removal | `Rows::deletes(rows, Deleted(bits))` means true removes. | Reject fields, `Present` and nullable or misaligned bitmaps. |
| Logical evidence | Add `evidence(path, kind)` at the node storing it. Use relative ordinals or `[]` for self. | Invalid paths or types fail. |
| Domain | Give facts on the assembled logical field. | Reject evidence on codes or beneath the field's separate validity. |
| Statistics | `Evidence::Zones(cell)` takes a `ZoneTable` with `Ends` and columns. | Reject wrong coverage, counts or column lengths. |
| Bounds | Round min down and inclusive upper up, or omit. Mark attainment separately. | A decoded value outside a bound fails the reader audit. |
| Membership | `Evidence::Bloom(cell)` holds a pure `Fn(&Scalar) -> bool`. True proves absence. | Excluding a stored value fails the reader audit. |

## Toy file and serial host
The file holds little-endian i32 values and a trailing u32 count. With `[-2,7,3]` and count 3, the host gets `[7,3]`.
```text
schema = struct { x: i32 }
describe(file):
  end = file.len
  require end >= 4
  return any_of([parse(file.bytes(end-4..end), word =>
    n = u64(le_u32(word))
    require 4*n == end-4
    x = Col::array(parse(file.bytes(0..4*n), decodeLEIntegers))
    return Rows(schema, Exact(n), structure([x])))])
plan = describe(File("toy", "v1", data.len))
query = Query(rows=None, filter=gt(col("x"), lit(0i32)).bind(schema), emit=Path.project(schema, [FieldOrdinal(0)]), ordered=true, wanted=Wanted.All)
scan = Scan.open(plan, query, Config.new(new_scan_session()))
worker, now_ns = scan.worker(), () => 0                     # frozen test clock, one free read slot
loop match worker.step(now_ns, max_reads=1):
  Reads(rs) => for r in rs: r.complete(now_ns(), Ok(data.slice(r.span.range)))
  Output(b) => yield b.array
  Continue => continue
  Idle => fail("no outstanding work in this serial host")
  Done => break
```
A concurrent host listens before stepping and waits on Idle for notification or capacity. It checks revisions and completes each ticket once.
The host binds output expressions, aggregates and unnest. It merges partials by key.

## What Scandal derives
* **Scope** comes from the node whose `describe`, `parse` or `each` callback made the declaration. Clones and both sides of a cut keep it.
  Bind inputs once before a cut. Release with the last holder. Only scopes that cross regions need a shared registry.
* **Identity** comes from the occurrence, local declaration and operation. Add domain, interval, selection, expression and generation where relevant.
  One maker serves each key. Reuse intersections and decode only holes. A dictionary binds one route for its shared entry root.
* **Count and type** come from the schema and parent edge. Subtract adjacent ends for pieces. Codes and offsets carry their own physical types.
  Resolve unknown roots from headers, ends or actual length. Check `decoder.len(input)` against the full extent once at bind, before any selection.
  Presence and deletion plans require non-null Bool in parent rows. Deletes preserve positions. Null codes and null entries both yield null.
* **Required inputs** lie on every viable route to a demanded result. A false guard rules out an arm. A route is optional while another remains.
  Only failed alternatives retire. The last failure reaches its users. Invalid declarations and unusable evidence always fail.
  `Config::strict()` also fails every retired optional route and every unused evidence item. Reader differentials enable it.
* **Coverage** keys bytes by object, revision and range. One index tracks flights, host loans, parser inputs and bytes held by slices.
  The file root keeps extra suffix bytes after the footer parse. Scandal sizes the suffix, joins flights and issues only gaps.
* **Output** starts per segment when the lattice decides every row and some pass. Price routes again on the actual survivors.
  For a chosen test or covered outputs, request all certain bytes together across columns, pages and dictionaries. Wait only for decisions.
  As reads run low, spare I/O may fetch bytes ahead. Leaf and array inputs count as payload even if used for cuts. Opens and decodes wait for demand.
* **Evidence** follows the logical path and row mapping. Scandal maps each fact to the rows it covers. Only explicit mappings lift element facts.
  Rank joint evidence and exact tests by expected exact work saved per cost. Fallible tests wait for visibility and earlier conditions.
  Push expressions into codes, entries, offsets and elements. Always push aggregates down. Dense structures without deletes answer `COUNT(*)` directly.
  A zone can answer only for fully visible rows with exact results, compatible semantics and no overflow.
  Zone columns hold optional min, upper, sum and null, NaN or distinct counts. Null means unknown. Each bound has its own attainment mask.

`parse` calls `Fn(Bound<I>, &mut ExecutionCtx) -> Result<T>` once on demand. Cells lend `&T`. Records and vectors preserve names and holes.
`decode(Run<&T>, &mut ExecutionCtx) -> Result<ArrayRef>` skips empty masks. Group adjacent pieces with one decoder before allocating slots.
Callbacks are pure and synchronous. Charge each backing allocation once, including buffers, metadata and external decoder allocations.

## Cut cost
`enum CutCost { Anywhere, At(Ends), Whole, Pending }` prices cuts within one input. Slicing an already decoded array is free.
A `Cell<CutCost>` observes only inputs bound for other work. It cannot trigger a fetch or an open.

* `Anywhere` allows constant or logarithmic seeks, as in bit packing, codes, FSST and run ends.
* `At` gives independent boundaries such as Zstd frames or Pco pages.
* `Whole` requires decoding the unit together. A decoder may still exploit sparse masks.
* `Pending` is the cost before inputs bind. Use only piece ends. On open, intersect legal cuts across the encoding tree.

Start at a natural unit such as a row group. Consider a cut for idle peers, output above the worker's memory share, a limit or a partial zone proof.
The plan supplies legal ends and costs. The owning worker alone decides when and where to cut. Prefer common ends, then the fewest pages crossed.
Never cut through a compressed page. Savings must exceed planning, decoding and handoff. Only an unstarted tail can change hands between recipes.
A worker can cut between open and decode. Both halves share one opened input and decode their own rows. Output batch size is independent.

## Five readers
The examples omit clones, context and error propagation. Byte fields denote `file.bytes` cells. Reader functions check headers and ranges.

**Parquet** · The last eight bytes locate the footer.
```text
filePlan = any_of([parse(file.bytes(end-8..end), tail =>
  any_of([parse(file.bytes(checkedFooterRange(tail, end)), groupsFromFooter)]))])

chunk(c):
  ix = c.offsetIndex.map(b => parse(b, checkedOffsets))
  if !c.pageDecoder: routes = [Col::array(parse(c.bytes, decodeChunk))]
  else:
    plain, codes = pageDecoders(c)                           # one pair for all pages, u32 codes inherit nullability
    page(b, decoder) = leaf(parse(b, raw => openCheckedPage(raw, decoder)), decoder, known(Whole))
    entries(b) = Col::array(parse(parse(b, decompressDictionary), decodeEntries))
    coded = c.allDictionary && c.footerDictionary.exists
    headers = parse(coded ? c.dataBytes : c.bytes, checkedHeaders)  # mixed chunks include the dictionary, no decompression
    if c.footerDictionary: source = entries(c.footerDictionary)
    else:
      sources = [parse(headers, h => entries(require(h.dictionary)))]
      if ix: sources.add(parse(ix, t => entries(require(t.prefix))))
      source = any_of(sources)
    d = Col(c.entryType, Unknown, source)                    # one table even if different regions use different routes
    base = any_of([parse(headers, h => concat(h.ends, each(p =>
      b, k = h.span(p), h.isCoded(p)
      require !coded || k
      if !k: return page(b, plain)
      return coded ? page(b, codes) : dict(page(b, codes), d))))])   # fold a single page after checking its extent
    routes = [coded ? dict(base, d) : base]
    if ix: routes.add(parse(ix, t => concat(t.ends, each(p =>
      b = t.span(p)
      if !c.footerDictionary && !t.prefix: return page(b, plain)
      k = dict(page(b, codes), d)
      if c.allDictionary: return k
      tag = parse(b, isCoded)
      return any_of([when(tag, true, k), when(tag, false, page(b, plain))])))))
  col = any_of(routes)
  if !c.promoted && ix && c.columnIndex: col.evidence([], Zones(parse({ix, columns:c.columnIndex}, pageZones)))
  if !c.promoted && c.sizedBloom: col.evidence([], Bloom(parse(c.sizedBloom, definiteMissTest)))
  return col
```

**DuckDB** · Group overflow starts by block. Isolate the last start, which may continue. The open segment has a row offset table.
```text
strings(seg):
  blocks = {id:parse(blockSpan(id), verifyChecksum) for id in seg.overflowBlocks}
  follow(run, prefix):
    next = parse(prefix, p => checkedMissingBlock(run.starts, p.overflow, blocks.keys))  # validate even on hits
    arms = [when(next, None, leaf(prefix, stringsDecoder, known(Anywhere)))]
    for id,b in blocks:
      arms.add(when(next, Some(id), parse({prefix,b}, x => follow(run, known(x.prefix.extend(id,x.b))))))
    return any_of(arms)
  return any_of([parse(seg.dataAndValidity, payload =>
    runs = overflow.runs(OverflowStart.ofSegment(seg, payload))
    return concat(runs.ends, each(p => follow(runs[p.index], known(Segment(seg.start+p.start, p.rows, payload))))))])
```

**Vortex** · By default the tree is at the end of the segment. Opening parses it without decompressing values.
```text
flat(f, encodedDecoder):
  a = parse(f.segment, b => openEncoded(b, f.layoutTree))
  cost = !f.layoutTree ? parse(a, treeCost) : known(treeCost(f.layoutTree))
  return leaf(a, encodedDecoder, cost)                # shared across chunks, len reads the encoded array's length
zoned(z):
  col = column(z.child(0))
  for m in z.supportedMaps:
    require m.length > 0 && m.table.rows == ceilDiv(z.rows, m.length)
    col.evidence([], Zones(parse(flatSegments(m.table), bs => checkedZoneTable(m, bs, z.rows))))
  return col
```

**Lance** · Dense scans can fetch sizes and data together. Sparse scans can wait for sizes. The last mini-block takes the remaining rows.
```text
mini(n, layout, words, data, dictionary):
  sizes = parse(words, raw =>
    r = b = 0
    for w in checkedLEWords(raw, layout.large ? 32 : 16):
      require last || (w & 15) != 0
      r = last ? n : checkedAdd(r, 1 << (w & 15))
      b = checkedAdd(b, 8 * ((w >> 4) + 1))
      yield (r,b))
  decoder = chunkDecoder(layout, dictionary ? unsignedWidth(layout.decodedBytesForEightCodes) : valueType)
  col = concat(Ends.pairs(data, sizes), each(p => leaf(p.bytes, decoder, known(Whole))))
  return dictionary ? dict(col, Col(valueType, Exact(layout.items), Col::array(parse(dictionary, decodeBlock)))) : col
```

**Arrow IPC** · Record headers supply row ends. Entry plans alone depend on the shared dictionary headers.
```text
ipc(schema, records, blocks):
  fields = checkedScalarFieldsById(schema)                    # reject incompatible uses
  headers = parse([b.header for b in blocks], hs => checkedPartsById(fields, blocks, hs))  # one base then deltas per ID
  for id,f in fields:
    tables[id] = Col(f.type, Unknown, any_of([parse(headers, parts =>
      cols = require(parts[id])
      return Col::array(parse([c.optionalBuffers for c in cols], bs =>
        import(f, concatArrow([c.array(b) for c,b in zip(cols,bs)])))))]))
  groups = concat(records.ends, each(p => structure(each(j =>
    field(j).dictionary ? dict(keys(p,j), tables[field(j).id]) : column(p,j)))))
  return Rows(schema, Exact(records.rows), groups)
```

## One word per question · 60 terms shared by planner and executor

| Query and decisions | Plan and data | Execution |
|---|---|---|
| Query · What did the host bind? | Plan · What does the file contain? | Scan · Which invocation is this? |
| Emit · What output did it request? | Shape · How do parts compose? | Frontier · Who proposes the next step? |
| Limit · How much prefix is owed? | Child · Which part do we visit? | Region · Who owns this interval in its current state? |
| Rank · Which unit comes first? | Leaf · Where does descent stop? | Worker · Who runs this turn? |
| Field · Which schema member? | Run · Which inputs decode together? | Role · Which queue does the worker serve? |
| Path · How do we reach it? | Decoder · How are selected rows decoded? | Mark · When should a worker change roles? |
| Condition · What must pass in what order? | Dictionary · What do codes denote? | Bank · What credit remains? |
| Advice · What can the host recheck? | Zones · What holds over each interval? | Link · What rate and latency did we observe? |
| Generation · Which bound version? | Deleted · Which bit removes a row? | Ask · Which transition did the planner choose? |
| Expression · Which scalar function? | Cell · Which typed result is promised? | Layout · Which wiring commits together? |
| Pushdown · Where can each part run? | Domain · What do positions index? | Edge · Who needs whom for which operand? |
| Residual · What runs above that point? | Walk · Where does a list test resume? | Binding · Which inputs were captured? |
| Grouping · Which rows contribute together? | Occurrence · Where is this plan placed? | Recipe · What computation produces the result? |
| Partial · What can be merged? | Declaration · Which local definition? | Key · When is this the same result? |
| Accumulator · How are partials combined? | Selection · Which rows in which coordinates? | Registry · Where is the shared maker found? |
| Lattice · How do proofs combine? | Source · Which object revision? | Slot · What is the result's state? |
| Goal · What remains to decide? | Span · Which byte interval? | Coverage · Which bytes are here or on the way? |
| Candidate · What could settle it? | Cut · Where and when should the owner divide? | Ticket · Which transfer must settle once? |
| Cost · What do past charges predict now? | Scope · Which holders keep results alive? | Batch · What did this region close with? |
| Facts · What remains possible, visible or proved? | Value · What was computed? | Output · What can we deliver next? |

## Build order
Run both spikes before deleting anything. Use independent review and paired controls against the preceding commit at each step.
Compare ordered rows, errors, reads, bytes, opens, allocations and CPU instructions with the same workers, files, masks, credits and clocks.
Stop for extra reads, CPU or reader complexity. Keep `SCANDAL_CASE_COUNT=2000` for `generated_cases`.

1. **Spike** · Substitute `Unopened` for `Packed` in Parquet chunks and pages and DuckDB dictionary segments.
   Pair hits 1% (1,800 opens for 1,800 chunks), Q6, hits_phrase, mixed pages, `a_chunk_that_describes_itself`, DuckDB long (1.59 MB) and 1/37.
   Any loss blocks the merge. Identify the missing fact behind one-wave binding or `coarse_bytes` pricing and express it first.
2. **Spike** · Lower the 15 operations onto current types in a small crate. Port the toy and Parquet chunk. Give another author only the table.
   Record every ambiguous choice and every missing engine check. Replay the 11/37-row boundaries and the shared index for evidence and routing.
3. Retire Present after host parity on cancellation and failed reads. Keep seven-column sums at one read and dictionary rejection at 64 B.
4. Derive scope and coverage. Drop holds and reader suffix sizing. Require zero rereads, including mixed chunks with a footer dictionary and no index.
   Replay five rereads within 5,660 B, crossing prefixes, oversized footers and stale revisions. Audit shared and foreign charges before dropping weights.
5. Introduce optional routes with strict mode. Replace restarts, child variants and refinement flags. Force each route and poison unused dependencies.
   Trace routes, alternatives and charges per span. Require 1/37 to skip the 1,184,254 B stream using the index. Check LIMIT, sparse IPC and overflow.
6. Retire alternate leaf, validity, deletion and evidence builders. Audit proofs against decoded rows. Test invalid codes, nulls, lists and loose bounds.
7. Replace fixed grouping and cut flags. Test both Vortex layouts, dense and sparse Lance and one decode for a page crossing four batches.
8. Remove planner slot and layout copies after atomic binding and reuse across submissions. Replay cuts, unrelated failures, wakes and Loom.
