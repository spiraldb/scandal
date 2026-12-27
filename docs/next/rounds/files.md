# One file reader

```rust
Files<L, V>::new(locations: Vec<L>, name: impl Fn(&L) -> Vec<u8>) -> Self
Files::pin(index: usize, observed: V) -> Result<&V>       // V includes length
Files::version(index: usize) -> Option<&V>
Files::io() -> (u64, u64)

trait FileOps {
    type Location;
    type Context;
    type Version: Eq;
    fn open(context: &Context, location: &Location) -> Result<(Self, Version)>;
    fn read(&mut self, context: &Context, span: Span, wait: bool) -> Result<Option<ByteBuffer>>;
    fn version(&self, location: &Location) -> Result<Version>;
    fn lend(&self) -> Option<Self> { None }
}

Reader<H: FileOps>::read(&mut self, files, context, span, wait) -> Result<Option<ByteBuffer>>
Reader::lend(&self) -> Option<Self>
Load::run(read, wait) -> Result<Arc<T>>
Load::run_async(read, wait) -> impl Future<Output = Result<Arc<T>>>
```

**DuckDB.** Bind opens the schema file through the client file system and
drives Load on the calling thread with an interruptible latch. Each pipeline call
or async task owns one reader. Switching files, parking or returning
releases its handle. Async tasks pull again while reads are wanted. Only pins and footer recipes
survive a copy of the bind. A read checks the observed version before bytes
leave, and output and final checks cover early stops and metadata answers.

**DataFusion.** Bind drives the same load with futures and a latched wake.
An object store supplies its observation from HEAD and each conditional GET.
Local opens and validation run on the blocking pool. A poller borrows a
checked descriptor and tries once within its budget. The last active
consumer releases the loan before waiting or returning. A miss transfers the
reader, any prefix and the same request to a blocking worker. That worker
finishes the range, checks the version and pulls again. Neither a local
operation nor its continuation needs a boxed future.
