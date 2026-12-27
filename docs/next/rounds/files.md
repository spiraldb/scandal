# One file reader

```rust
Files<L, V>::new(locations: Vec<L>, name: impl Fn(&L) -> Vec<u8>) -> Self
Files::pin(index: usize, observed: V) -> Result<&V>       // V includes length
Files::version(index: usize) -> Option<&V>
Files::read_async(span, open, conditional_get) -> impl Future<Output = Result<ByteBuffer>>
Files::io() -> (u64, u64)

open(location: &L) -> Result<(H, V)>
read(handle: &mut H, span: Span, wait: bool) -> Result<Option<ByteBuffer>>
version(handle: &H, pin: &V) -> Result<V>

Reader<H>::read(&mut self, files: &Files<L, V>, span: Span, wait: bool,
                open, read, version) -> Result<Option<ByteBuffer>>
Reader::lend(share: impl FnOnce(&H) -> Option<H>) -> Option<Self>
Handoff<H>::serve(request: &Read, span: Span, use_reader) -> Result<T>
Load::run(read, wait) -> Result<Arc<T>>
Load::run_async(read, wait) -> impl Future<Output = Result<Arc<T>>>
```

**DuckDB.** Bind opens the schema file through the client file system and
drives Load on the calling thread with an interruptible latch. Each pipeline
worker keeps one reader. Switching files or leaving releases its handle.
An exclusive remote handle can pass to another reader of that object in
the same execution while the scan wants it. Only pins and footer recipes
survive a copy of the bind. A read checks the observed version before bytes
leave, and output and final checks cover early stops and metadata answers.

**DataFusion.** Bind drives the same load with futures and a latched wake.
An object store supplies its observation from HEAD and each conditional GET.
Local opens and validation run on the blocking pool. A poller borrows a
checked descriptor and tries once within its budget. A miss transfers the
reader, any prefix and the same request to a blocking worker. That worker
finishes the range, checks the version and pulls again. Neither a local
operation nor its continuation needs a boxed future.
