// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! One cooperative DuckDB scan over the bound table.

mod files;
mod readers;
mod reduction;
mod scan;
mod statistics;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use ::vortex::array::ArrayRef;
use ::vortex::array::ExecutionCtx;
use ::vortex::array::IntoArray as _;
use ::vortex::array::VortexSessionExecute as _;
use ::vortex::array::arrays::Chunked;
use ::vortex::array::arrays::DecimalArray;
use ::vortex::array::arrays::StructArray;
use ::vortex::array::arrays::chunked::ChunkedArrayExt as _;
use ::vortex::array::builtins::ArrayBuiltins;
use ::vortex::dtype::DecimalDType;
use ::vortex::dtype::DecimalType;
use ::vortex::error::VortexExpect;
use ::vortex::error::VortexResult;
use ::vortex::error::vortex_bail;
use ::vortex::error::vortex_err;

use crate::duckdb::duckdb_vector_size;
use vortex::session::VortexSession;

pub(crate) use self::readers::Reader;
use crate::convert::opaque::{Bound, DuckScalar};
use crate::cpp;
use crate::duckdb::BindResultRef;
use crate::duckdb::DataChunkRef;
use crate::duckdb::TableInitInput;
use crate::exporter::ArrayExporter;
use crate::exporter::ConversionCache;
use crate::native_io::ReaderScan;
use crate::registration::Source;
use crate::table_function::Cardinality;
use crate::{BindInput, TableScan};
pub(crate) use scan::TakeState;

use crate::native_io::Polled;
use crate::native_io::Waiting;
use crate::native_io::is_remote_path;
use crate::table_function::BindState;
#[derive(Clone)]
pub(crate) struct TableBindState {
    pub bind: BindState,
    source: Arc<scan::Bound>,
    pub(crate) file_count: u64,
}

impl TableBindState {
    /// Holes in a directory make its address extent an upper bound,
    /// never an estimate. Only a pinned snapshot can prove it.
    pub(crate) fn max_rows(&self) -> Option<u64> {
        (self.source.query.is_some() && self.bind.unnest.is_none() && !self.bind.has_reduction())
            .then(|| self.source.plan.rows())
    }
}

pub(crate) fn table_scan_bind(
    registration: &TableScan,
    client_context: cpp::duckdb_client_context,
    paths: Vec<String>,
    args: Vec<String>,
    allow_statistics: bool,
    positioned: bool,
    result: &mut BindResultRef,
) -> VortexResult<TableBindState> {
    let session = &registration.session;
    let remote = paths.iter().any(|path| is_remote_path(path));
    let input = BindInput {
        args: &args,
        paths: &paths,
        session,
        remote,
    };
    let Source { format, formats } = &registration.source;
    let query = files::Query::current(client_context).filter(|_| allow_statistics);
    let mut file = scan::Bound::bind(format, formats, result, input, client_context, query)?;
    if positioned {
        file.pin_positions(client_context)?;
    }
    let dtype = file.plan.dtype().clone();
    let rows = file.cardinality();
    let mut bind = BindState::from_dtype(dtype, rows, session.clone(), remote, result)?;
    bind.pinned_reader = true;
    bind.multi_file = paths.len() > 1;
    if registration.replayable {
        static UNVERSIONED: AtomicU64 = AtomicU64::new(0);
        bind.revision = file.revision(query).unwrap_or_else(|| {
            UNVERSIONED
                .fetch_add(1, Ordering::Relaxed)
                .to_le_bytes()
                .to_vec()
        });
    }
    Ok(TableBindState {
        bind,
        source: Arc::new(file),
        file_count: paths.len() as u64,
    })
}

enum Engine {
    Scan(scan::Host),
    Metadata(scan::Metadata),
}

pub(crate) struct TableGlobalState {
    engine: Engine,
    cache: Arc<ConversionCache>,
    max_threads: u64,
    session: VortexSession,
    sums: Vec<(usize, bool)>,
    calls: Vec<Option<Arc<Bound>>>,
}

impl TableGlobalState {
    pub(crate) fn cancel(&self) {
        match &self.engine {
            Engine::Metadata(_) => {}
            Engine::Scan(host) => host.reading.scan.cancel(vortex_err!("DuckDB scan failed")),
        }
    }

    /// Maximum concurrent DuckDB threads for this table scan.
    pub(crate) fn max_threads(&self) -> u64 {
        self.max_threads
    }

    pub(crate) fn progress(&self) -> f64 {
        match &self.engine {
            Engine::Metadata(_) => 100.,
            Engine::Scan(host) => host.progress(),
        }
    }

    pub(crate) fn stats(&self) -> Option<scandal::scan::Stats> {
        match &self.engine {
            Engine::Scan(host) => Some(host.reading.scan.stats()),
            _ => None,
        }
    }
}

pub(crate) fn table_scan_init_global(
    table: &TableBindState,
    init_input: &TableInitInput,
    output_limit: Option<u64>,
    ordered: bool,
) -> VortexResult<TableGlobalState> {
    // A direct table function emits only the requested columns, in projection
    // order. Filters still address the complete scan column list.
    let columns = init_input.column_ids();
    let projected;
    let output = if init_input.projection_ids().is_empty() {
        columns
    } else {
        projected = init_input
            .projection_ids()
            .iter()
            .map(|&i| {
                columns
                    .get(usize::try_from(i)?)
                    .copied()
                    .ok_or_else(|| vortex_err!("invalid DuckDB projection index {i}"))
            })
            .collect::<VortexResult<Vec<_>>>()?;
        &projected
    };
    let sums = table
        .bind
        .grouped_agg()
        .iter()
        .flat_map(|g| {
            g.measures.iter().enumerate().filter_map(|(i, m)| {
                let index = g.keys.len() + i;
                match m {
                    crate::table_function::GroupedMeasure::WideSum(_) => Some((index, true)),
                    crate::table_function::GroupedMeasure::DecimalSum(_) => Some((index, false)),
                    _ => None,
                }
            })
        })
        .collect::<Vec<_>>();
    let mut calls = Vec::new();
    if !table.bind.has_reduction() && table.bind.unnest.is_none() {
        for (idx, &slot) in output.iter().enumerate() {
            if let Some(field) = table.bind.columns.get(usize::try_from(slot)?)
                && let Some(expr) = &field.projection_expr
                && let Some(call) = expr.as_opt::<DuckScalar>()
            {
                calls.resize(idx + 1, None);
                calls[idx] = Some(Arc::clone(call));
            }
        }
    }
    let engine = table
        .source
        .start(init_input, output, output_limit, ordered)?;
    Ok(TableGlobalState {
        max_threads: if matches!(engine, Engine::Metadata(_)) {
            1
        } else {
            init_input.max_threads() as u64
        },
        engine,
        cache: Arc::new(ConversionCache::accounted(crate::allocator::Account::new(
            init_input.client_context(),
        ))),
        session: table.bind.session.clone(),
        sums,
        calls,
    })
}

enum LocalWorker {
    Scan(scan::Local),
    Metadata,
}

/// The pipeline task also retains any partially exported batch.
pub(crate) struct TableLocalState {
    worker: Option<LocalWorker>,
    output: Output,
}

impl TableLocalState {
    pub(crate) fn partition(&self) -> (u64, usize) {
        match &self.worker {
            Some(LocalWorker::Scan(worker)) => (worker.sequence, worker.file),
            _ => (0, 0),
        }
    }
}

struct Output {
    exporter: Option<ArrayExporter>,
    pending: Vec<ArrayRef>,
    ctx: Option<ExecutionCtx>,
}

/// Creates a per-thread worker attached to the table-wide scan. Performs no I/O.
pub(crate) fn table_scan_init_local(global: &TableGlobalState) -> TableLocalState {
    TableLocalState {
        worker: Some(match &global.engine {
            Engine::Scan(host) => {
                #[cfg(feature = "_test-harness")]
                crate::native_io::NATIVE_IO_STATS
                    .scan_workers
                    .fetch_add(1, Ordering::Relaxed);
                LocalWorker::Scan(host.local())
            }
            Engine::Metadata(_) => LocalWorker::Metadata,
        }),
        output: Output {
            exporter: None,
            pending: Vec::new(),
            ctx: Some(global.session.create_execution_ctx()),
        },
    }
}

/// Produces the next DuckDB `DataChunk` for this thread's worker, or blocks on DuckDB async I/O.
pub(crate) fn table_scan_scan(
    global: &TableGlobalState,
    local: &mut TableLocalState,
    chunk: &mut DataChunkRef,
    waiting: Waiting<'_>,
) -> VortexResult<ReaderScan> {
    let Some(worker) = &mut local.worker else {
        return Ok(ReaderScan::Finished);
    };
    let result = match (&global.engine, worker) {
        (Engine::Metadata(state), LocalWorker::Metadata) => state.emit(chunk),
        (Engine::Scan(host), LocalWorker::Scan(worker)) => match &host.output {
            scan::Output::Scalar(state) => host.reduce(
                state,
                worker,
                waiting,
                chunk,
                local.output.ctx.as_mut().vortex_expect("aggregate context"),
            ),
            scan::Output::Rows(slot) => local.output.export(global, chunk, *slot, || {
                host.next(worker, waiting, &global.session)
            }),
        }
        .inspect_err(|error| host.reading.scan.cancel(error.clone())),
        _ => vortex_bail!("DuckDB local worker does not belong to this scan"),
    }?;
    if matches!(result, ReaderScan::Finished) {
        local.worker = None;
    }
    Ok(result)
}

impl Output {
    fn export(
        &mut self,
        global: &TableGlobalState,
        chunk: &mut DataChunkRef,
        row_number: Option<usize>,
        mut next: impl FnMut() -> Polled<VortexResult<ArrayRef>>,
    ) -> VortexResult<ReaderScan> {
        if self.exporter.is_none() {
            let array = match self.pending.pop() {
                Some(array) => array,
                None => loop {
                    match next() {
                        Polled::Ready(None) => return Ok(ReaderScan::Finished),
                        Polled::Ready(Some(res)) => {
                            let array = res?;
                            if !array.is_empty() {
                                // A scan batch can join chunks from multiple layout chunks.
                                // Canonicalizing it would decode their dictionaries, so export
                                // each chunk individually.
                                break match array.as_opt::<Chunked>() {
                                    Some(chunked) => {
                                        self.pending.extend(chunked.chunks().into_iter().rev());
                                        self.pending.pop().unwrap_or(array)
                                    }
                                    None => array,
                                };
                            }
                        }
                        Polled::Blocked => return Ok(ReaderScan::Blocked),
                    }
                },
            };
            if array.is_empty() {
                chunk.reset();
                return Ok(ReaderScan::HaveMoreOutput);
            }
            let mut ctx = self
                .ctx
                .take()
                .unwrap_or_else(|| global.session.create_execution_ctx());
            let array = if !global.sums.is_empty() {
                export_sums(array, &global.sums, &mut ctx)?
            } else {
                array
            };
            self.exporter = Some(ArrayExporter::project(
                array,
                &global.calls,
                &global.cache,
                ctx,
            )?);
        }

        let exporter = self.exporter.as_mut().vortex_expect("no exporter");
        exporter.export(chunk, row_number)?;
        if exporter.is_exhausted()
            && let Some(exporter) = self.exporter.take()
        {
            self.ctx = Some(exporter.into_ctx());
        }
        Ok(ReaderScan::HaveMoreOutput)
    }
}

/// Decimal partials retain their scale. Wide integer partials use decimal
/// precision 39 as an i128 carrier and are exposed as DuckDB HUGEINT.
fn export_sums(
    array: ArrayRef,
    sums: &[(usize, bool)],
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let len = array.len();
    let parts = array.execute::<StructArray>(ctx)?.into_data_parts();
    let mut fields = parts.fields;
    for &(index, wide) in sums {
        let field = &mut fields[index];
        let dt = *field
            .dtype()
            .as_decimal_opt()
            .ok_or_else(|| vortex_err!("expected decimal sum"))?;
        let values = field.clone().execute::<DecimalArray>(ctx)?;
        if wide {
            // Materialize even a constant as a decimal vector. The exporter
            // transfers its unscaled words into DuckDB's HUGEINT storage.
            *field = values.into_array();
        } else {
            let output = DecimalDType::new(38, dt.scale());
            *field = if dt.precision() <= 38 && values.values_type() == DecimalType::I128 {
                DecimalArray::try_new_handle_from_trusted_values(
                    values.buffer_handle().clone(),
                    DecimalType::I128,
                    output,
                    values.validity()?,
                )?
                .into_array()
            } else {
                values.into_array().cast(::vortex::dtype::DType::Decimal(
                    output,
                    ::vortex::dtype::Nullability::Nullable,
                ))?
            };
        }
    }
    Ok(StructArray::try_new(
        parts.struct_fields.names().clone(),
        fields,
        len,
        parts.validity,
    )?
    .into_array())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cpp::duckdb_type::DUCKDB_TYPE_HUGEINT;
    use crate::duckdb::{DataChunk, LogicalType};
    use ::vortex::array::arrays::struct_::StructArrayExt;
    use ::vortex::array::arrays::{Decimal, SliceArray};
    use ::vortex::array::validity::Validity;
    use ::vortex::buffer::Buffer;
    use ::vortex::dtype::{FieldNames, i256};

    #[test]
    fn populated_sums_keep_their_buffer_without_a_mask() -> VortexResult<()> {
        let mut ctx = crate::SESSION.create_execution_ctx();
        let sum = DecimalArray::from_iter([-12i128, 41], DecimalDType::new(25, 2));
        let original = sum.buffer::<i128>();
        let batch = StructArray::from_fields(&[("s", sum.into_array())])?.into_array();
        let out = export_sums(batch, &[(0, false)], &mut ctx)?.execute::<StructArray>(&mut ctx)?;
        let field = out.unmasked_field(0);
        assert_eq!(
            field.dtype().as_decimal_opt(),
            Some(&DecimalDType::new(38, 2))
        );
        assert!(field.is::<Decimal>());
        let decimal = field.clone().execute::<DecimalArray>(&mut ctx)?;
        assert!(matches!(
            decimal.validity()?,
            Validity::NonNullable | Validity::AllValid
        ));
        assert_eq!(decimal.buffer::<i128>().as_ptr(), original.as_ptr());
        Ok(())
    }

    #[test]
    fn wide_sum_to_hugeint_ignores_null_garbage_and_preserves_slice() -> VortexResult<()> {
        let mut ctx = crate::SESSION.create_execution_ctx();
        let dec39 = DecimalDType::new(39, 0);
        // Slot 0 is outside the 1..4 slice (and carries a value > DEC38_MAX);
        // slot 2 is NULL inside the slice (and carries out-of-range i256::MAX garbage).
        let validity = Validity::from_iter([true, true, false, true]);
        const OVER_DEC38: i128 = 100_000_000_000_000_000_000_000_000_000_000_000_000;

        // I256 with out-of-range garbage in the NULL slot and outside the slice.
        let i256_col = DecimalArray::new(
            Buffer::from(vec![
                i256::from_i128(OVER_DEC38),
                i256::from_i128(100),
                i256::MAX,
                i256::from_i128(-5),
            ]),
            dec39,
            validity,
            &mut ctx,
        )
        .into_array();

        let table = StructArray::try_new(
            FieldNames::from(["s256"]),
            vec![i256_col],
            4,
            Validity::NonNullable,
        )?
        .into_array();
        let sliced = SliceArray::try_new(table, 1..4)?.into_array();

        let narrowed = export_sums(sliced, &[(0, true)], &mut ctx)?;
        let mut exporter =
            ArrayExporter::try_new_from_array(narrowed, &ConversionCache::default(), ctx)?;
        let mut chunk = DataChunk::new([LogicalType::new(DUCKDB_TYPE_HUGEINT)]);
        assert!(exporter.export(&mut chunk, None)?);
        let values = chunk.get_vector(0).as_slice_with_len::<i128>(3);
        assert_eq!(values, &[100, 0, -5]);
        assert!(String::try_from(&*chunk)?.contains("100, NULL, -5"));
        Ok(())
    }
}
