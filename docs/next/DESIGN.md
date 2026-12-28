# Scan design

Formats describe data and supply synchronous recipes. Scandal decides which work to do and how much to run. The host supplies workers, I/O, memory limits and a monotonic nanosecond clock. The scan starts no thread, task, timer or runtime.

## From a file to a query

A format builds a typed `Plan`. A directory assigns disjoint address ranges to files even when a footer has yet to give an exact length. Concatenations supply row ends and children, possibly constructed on demand. A field can have its own page boundaries. A coarse node may offer a finer layout. An unopened node requires a description. A packed page carries its description in its payload.

A `Cell` names bytes or other cells as inputs. A synchronous recipe returns a value or names further prerequisites. A walk checks for cycles before entering a shared maker. A `Codec` opens the input of a leaf and decodes a run within the legal cuts the format supplied. A scope binds local object numbers to names and revisions. Shared inputs survive while their declared scope or consumers hold them. Retained bytes can satisfy a later request, including the suffix of a longer span. A host can also lend resident bytes without blocking.

`Scan::open` binds a query to this plan. The query gives the visible addresses, exact filter, output, order and demand. Advice may tighten during execution. A host that still rejects candidates owns its final limit. A scan with an exact row limit can end once its prefix contains enough survivors.

## Scheduling and evidence

The execution program holds bound fields, predicates, aggregate requests, observed costs and attained extrema. The scheduler admits files, exposes the next work and delivers output. Its `Cursor` keeps ranges of runnable work and worker seats. A worker takes a prefix of a range. Work waiting for inputs subscribes to their slots and releases the seat to do other work.

A `Stretch` covers a row range whose decision can settle independently. A `Slot` has one maker and can have many subscribers. Intersections connect each stretch to the pages it needs. A shared projection page can open once its users have settled. The rows to decode are the union of their selections. A page used in a filter can supply the output too. A settled, unshared primitive page can shed rejected rows while other fields arrive.

A step costs its bytes at the link rate, its CPU divided among the workers that have spans to work on, and its remaining wait shared among undelivered strips. At layout installation the scan intersects the initial selection with resident evidence. It counts strips that still have candidates until delivery and forecasts each missing layout from the file being priced. After a limit fills, only the ranked prefix awaiting delivery counts. Gather shares the wait over unfinished blocks. Each block holds one reference while running, ready or parked. Completion and cancellation drop that reference even if an old read is still flying.

The strip order ends in delivery. Charge each shared input at its first use. The chance of a nonempty page weights fixed work and the surviving fraction of rows weights row work. With disjoint inputs and equal row and page survival, sort by cost per cut. Otherwise insert each test at the cheapest legal position, keeping fallible evaluations behind their guards. Insert measured advice only when the order gets cheaper or a trial earns a place. Commit the first action and reconsider as answers arrive.

Price a proof against the same order. Rejection saves the work through its test, or through delivery for an omitted test. Acceptance removes the test and leaves other users to pay for their inputs. A miss leaves exact work, with any inputs bought by the proof already paid. A shared map spreads its cost over its remaining uses. Summaries and element maps have a single fallback step. A finer layout must beat the cost of the coarse read including the cost of finding the finer addresses.

A zone, membership test or dictionary may prove acceptance or rejection on part of a field. Unresolved rows go to the exact test. Nulls, parent validity and deletes matter in the same physical coordinates. Failed optional evidence leaves the exact test responsible. A required input propagates its error. Each subscriber sees the result of the same read.

List offsets map parents to child ranges. Element evidence masks those child coordinates. A membership witness can remove the rest of that parent's range where no other use or fallible expression needs it. Expansion counts output elements, including the requested null and empty cases. Where the output count is already known the limit can cut the child demand inside a page.

Ranking joins decisions in address order for a prefix. Once the rank is met the scheduler withdraws later demand. A dense unfiltered prefix can avoid constructing later groups. Ordered handoff is a separate join. Batches carry their addresses and sequence. Aggregates emit partial results for the host to combine. Complete statistics can answer eligible requests. An attained integer extremum can rule out later groups.

## Driving a scan

1. Create at most `Config.workers` live worker handles. Latch notifications before stepping or asking for reads. Each handle uses one seat. A worker calls `step(now)` for one turn and receives output, continued work, idle or done.
2. When a read can start, call `Scan::next_read(now)`. This is where Scandal drops obsolete requests, joins adjacent spans of one revision, **charges memory for the physical read** and counts it in flight. Pending requests have no read buffer charge. `Config.reads` bounds concurrency. The link estimate and queued work determine how much of it to use.
3. Complete the token once with bytes or an error. Dropping the token returns still wanted ranges and releases its charge. Read slices retain their charge. Decoded output is charged through handoff. Host arrays may outlive that charge, so memory limits are soft.
4. `more_reads()` estimates the number of calls worth scheduling. `ReaderQueue::fill` accounts for queued calls. Each scheduled reader asks for a read when it starts. A dropped call returns its place. Only a pull returning None arms the reader wait. Recheck after a step or landing.
5. An idle worker waits for a latched wake. A host can supply a common notification or ring one seat. Callbacks must not reenter the scan. Cancellation, failure and completion are shared. An unwinding host entry closes a live scan and resumes unwinding. Dropping the scan cancels unfinished work. A late reader can finish safely.

For a footer, `seam::Load` exposes the same read token and charges physical bytes from pull through the last slice. Use `Load::with_bank` to share the host pool. The root is one delivery. Only required inputs can borrow and only when no other read of that load is in flight. Step the load, pull its requests and return their results until binding finishes.

## Memory and measurements

Scans can share the bank of a host pool. Decode admission estimates new bytes. Actual buffers take the credit they retain. Views share backing credit. Queued output counts until handoff. Splitting credit cannot increase the charge. Each client can overdraw for its earliest unfinished delivery and its dependencies. A paused client cannot hold another client’s right to borrow. A shortfall goes through the same admission check. On refusal the worker discards the result and retries from its inputs after a refund or promotion. Optional compaction can simply keep the original page.

Read counts and bytes include issued reads that later failed or were dropped. Joined gaps, overlapping bytes, withdrawn needs, bytes in flight and pending bytes have separate counters. Abandoned bytes count completions after teardown. Snapshot pressure includes the shared bank's peak and debt. The link starts with the host estimate and learns from completions. Page decodes and files visited count physical work. The counters feature adds per-column, advice and reduction detail.

## Physical positions

A position names a file and a physical row in the directory bound at opening. Deletes leave holes. A saved position requires the same ordered file names and revisions. Open handles can keep replaced files alive. Overwriting files in place is unsupported.

SQL exposes a position column only by request. Literal position restrictions select scan rows. DataFusion can use Gather for a bare inner equality on this column. DuckDB accepts a table of positions through its take functions. Ordinary keys still use filter evidence.

Gather shares reads and decodes across announced batches. Complete aligned resident columns share a scatter map. Gaps, partial coverage and deletes go through the plan. Deliveries preserve repeats and report missing input ordinals. DataFusion’s Take drives Gather reads while the caller polls for the next Arrow batch.

## Host bindings

DataFusion partitions poll the same scan. On local files a Tokio blocking worker pulls again after each completion, leaving when no read is wanted. It keeps one handle across consecutive reads of the same file and checks its revision after each read before releasing bytes. Object store futures check the revision. DataFusion supplies no hard read limit. Scandal measures demand independently of metadata prefetch. Scans share a bank keyed by the task memory pool. An infinite pool has no finite cap. Dropping the last unfinished partition stops the reads. A late partition may resume if no batch has left the scan. Otherwise the execution must be reset.

DuckDB uses its file system and a bank keyed by its buffer manager with that manager's maximum memory. Local pipeline workers pull reads directly. For remote files DuckDB can run reader calls on its async pool. With no async threads, pipeline workers read. A blocked pipeline resumes through its interrupt state. Global teardown drains the executor before releasing files.
