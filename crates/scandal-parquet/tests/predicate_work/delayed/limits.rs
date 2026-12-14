//! Invariant checks only. No host slicing or timed comparisons here.
use arrow_array::ListArray;
use arrow_array::types::UInt64Type;
use scandal::plan::{Chunking, Emit, UnnestNullHandling, UnnestSpec};
use vortex_array::dtype::FieldPath;

use super::*;

#[derive(Debug, Default)]
struct HardCap {
    limit: usize,
    current: AtomicUsize,
    peak: AtomicUsize,
    rejected: AtomicUsize,
}

impl HostMemoryAccountant for HardCap {
    fn try_grow(&self, bytes: usize) -> VortexResult<()> {
        let Ok(previous) = self
            .current
            .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(bytes).filter(|&next| next <= self.limit)
            })
        else {
            self.rejected.fetch_add(1, Ordering::Relaxed);
            vortex_bail!("Parquet hard cap {} denied {bytes} bytes", self.limit)
        };
        self.peak.fetch_max(previous + bytes, Ordering::Relaxed);
        Ok(())
    }

    fn shrink(&self, bytes: usize) {
        assert!(self.current.fetch_sub(bytes, Ordering::AcqRel) >= bytes);
    }
}

fn checked_scan(
    bytes: &Bytes,
    limit: usize,
    chunking: Chunking,
    request: impl FnOnce(&ParquetFile) -> VortexResult<ScanRequest>,
) -> VortexResult<(Output, Vec<Range<u64>>)> {
    let object = object_spec(bytes)?;
    let file = open(&object, bytes, true)?;
    let request = request(&file)?;
    let account = Arc::new(HardCap {
        limit,
        ..Default::default()
    });
    let budget = SegmentBudget::new(64 << 20).with_accountant(Arc::clone(&account) as _);
    let scheduler = Arc::new(IoScheduler::new(
        IoLimits::unlimited(),
        Some(budget.clone()),
    ));
    let driver = MemoryObjectDriver::new();
    driver.insert(scheduler.register(object), bytes.clone());
    let scan = Scan::builder_with_scheduler(
        Arc::new(Plan::Lazy(Arc::new(file))),
        request,
        scheduler,
        ScanOrder::RowOrdered,
    )?
    .map_options(|options| options.with_chunking(chunking))
    .start();
    let result = drive(&scan, &driver, &budget, 1, Variant::Base);
    // Check teardown on failure too. The pump joins after its final ack.
    drop(scan);
    assert_eq!(budget.active_bytes(), 0);
    assert_eq!(budget.resident_bytes(), 0);
    drop(budget);
    assert_eq!(account.current.load(Ordering::Acquire), 0);
    let peak = account.peak.load(Ordering::Acquire);
    let rejected = account.rejected.load(Ordering::Acquire);
    eprintln!("hard cap {limit}, peak {peak}, denied requests {rejected}");
    assert!((1..=limit).contains(&peak));
    assert!(rejected > 0, "expected at least the rounded grant to fail");
    let (mut outputs, io) = result?;
    assert!(!io.ranges.is_empty());
    let out = outputs.pop().ok_or_else(|| vortex_err!("missing worker"))?;
    assert_eq!(out.chunks, out.batches);
    Ok((out, io.ranges))
}

#[test]
fn hard_limit_retries_exact_grants_and_releases_on_denial() -> VortexResult<()> {
    let case = Case::Misaligned;
    let bytes = case.write(true)?;
    let request = |file: &ParquetFile| {
        case.check_layout(file)?;
        Ok(case.request(file)?.with_hints(ScanHints::default()))
    };
    // The host may refuse the rounded reservation but must fund the
    // exact transfer when it fits. A smaller cap rules out a full input.
    let (out, _) = checked_scan(&bytes, 512 << 10, Scan::DEFAULT_CHUNKING, request)?;
    assert!(
        out.rows
            .into_iter()
            .eq((0..ROWS).filter(|&r| case.a(r) > 0 && case.b(r) > 0))
    );
    let Err(error) = checked_scan(&bytes, 192 << 10, Scan::DEFAULT_CHUNKING, request) else {
        vortex_bail!("unexpected success below the required input size")
    };
    assert!(error.to_string().contains("Parquet hard cap"), "{error}");
    Ok(())
}

#[test]
fn unnest_chunks_before_host_delivery() -> VortexResult<()> {
    let items = ListArray::from_iter_primitive::<UInt64Type, _, _>([
        Some((0..257).map(Some)),
        Some((0..0).map(Some)),
        None,
        Some((257..300).map(Some)),
    ]);
    let batch = RecordBatch::try_from_iter([("items", Arc::new(items) as ArrayRef)])
        .map_err(|e| vortex_err!("{e}"))?;
    let mut data = Vec::new();
    let mut writer =
        ArrowWriter::try_new(&mut data, batch.schema(), None).map_err(|e| vortex_err!("{e}"))?;
    writer.write(&batch).map_err(|e| vortex_err!("{e}"))?;
    writer.close().map_err(|e| vortex_err!("{e}"))?;
    let bytes = Bytes::from(data);
    let mut baseline = None;
    for max_rows in [1024, 128] {
        let (out, reads) =
            checked_scan(&bytes, 512 << 10, Chunking::Aligned { max_rows }, |file| {
                let path = FieldPath::from_name("items");
                let dtype =
                    UnnestSpec::virtual_row_dtype(file.dtype(), &path, UnnestNullHandling::Drop)?;
                let spec = UnnestSpec::new(path, bound::root(dtype));
                Ok(ScanRequest::new(None, Emit::unnest(spec)))
            })?;
        eprintln!(
            "engine chunk {max_rows}, batches {}, largest {}",
            out.batches, out.largest_batch
        );
        assert!(out.rows.into_iter().eq(0..300));
        assert_eq!(out.largest_batch, max_rows.min(300));
        assert_eq!(out.batches, 300usize.div_ceil(max_rows));
        if let Some(previous) = baseline.replace(reads.clone()) {
            assert_eq!(reads, previous);
        }
    }
    Ok(())
}
