//! Single-column selection from resident bytes. Both timers start with a fresh
//! reader and end with materialized Arrow values, including dictionary expansion.
#![allow(
    clippy::unwrap_used,
    reason = "A bad fixture invalidates the benchmark."
)]

use std::hint::black_box;
use std::sync::Arc;
use std::time::Instant;

use arrow_array::{Array, ArrayRef, BooleanArray, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{Field, Schema};
use arrow_select::{concat::concat, filter::filter};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder, RowSelection,
    RowSelectionPolicy,
};
use parquet::basic::{Compression, Encoding};
use parquet::file::properties::WriterProperties;
use parquet::file::serialized_reader::SerializedPageReader;
use scandal::destination::Packed;
use scandal::session::new_scan_session;
use scandal_parquet::bench::{ParquetDictDecoder, ParquetPage, ParquetPageData};
use scandal_parquet::initialize_session;
use vortex_array::arrays::DictArray;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::{Canonical, ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex_arrow::{ArrowExportOptions, CompactBuffers, ExecuteArrowExt};
use vortex_mask::Mask;

const PAGE: usize = 20_000;
const N: usize = 10 * PAGE;

fn shuffle<T>(items: &mut [T], mut seed: usize) {
    for i in (1..items.len()).rev() {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        items.swap(i, seed % (i + 1));
    }
}

struct Column {
    bytes: Bytes,
    metadata: ArrowReaderMetadata,
    input: ArrayRef,
    dtype: DType,
    entries: usize,
}

impl Column {
    fn new(strings: bool, entries: usize, nullable: bool) -> Self {
        let mut keys: Vec<_> = (0..N)
            .map(|i| i % if entries == 0 { N } else { entries })
            .collect();
        shuffle(&mut keys, 12345);
        let mut valid: Vec<_> = (0..N).map(|i| !nullable || i % 10 != 0).collect();
        shuffle(&mut valid, 54321);
        let nullability = if nullable {
            Nullability::Nullable
        } else {
            Nullability::NonNullable
        };
        let (input, dtype): (ArrayRef, _) = if strings {
            let values = keys
                .iter()
                .zip(valid)
                .map(|(k, v)| v.then(|| format!("{k:020}")))
                .collect::<StringViewArray>();
            (Arc::new(values), DType::Utf8(nullability))
        } else {
            (
                Arc::new(Int64Array::from_iter_values(
                    keys.into_iter().map(|k| i64::try_from(k).unwrap()),
                )),
                DType::Primitive(PType::I64, nullability),
            )
        };
        let schema = Arc::new(Schema::new(vec![Field::new(
            "x",
            input.data_type().clone(),
            nullable,
        )]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::clone(&input)]).unwrap();
        let props = WriterProperties::builder()
            .set_compression(Compression::UNCOMPRESSED)
            .set_encoding(Encoding::PLAIN)
            .set_dictionary_enabled(entries != 0)
            .set_dictionary_page_size_limit(usize::MAX)
            .set_data_page_row_count_limit(PAGE)
            .set_write_batch_size(PAGE)
            .build();
        let mut writer =
            ArrowWriter::try_new(Vec::new(), Arc::clone(&schema), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let bytes = Bytes::from(writer.into_inner().unwrap());
        let metadata =
            ArrowReaderMetadata::load(&bytes, ArrowReaderOptions::new().with_schema(schema))
                .unwrap();
        assert_eq!(metadata.metadata().num_row_groups(), 1);
        Self {
            bytes,
            metadata,
            input,
            dtype,
            entries,
        }
    }

    fn ours(
        &self,
        projected: bool,
        compact: bool,
        masks: &[Mask],
        ctx: &mut ExecutionCtx,
    ) -> (u128, Vec<ArrayRef>) {
        let column = self.metadata.metadata().row_group(0).column(0);
        let descr = column.column_descr_ptr();
        let reader =
            SerializedPageReader::new(Arc::new(self.bytes.clone()), column, N, None).unwrap();
        let field = self.metadata.schema().field(0);
        let start = Instant::now();
        let mut dictionary = None;
        let mut output = Vec::new();
        let mut pages = Vec::new();
        for page in reader {
            let page = page.unwrap();
            if page.is_dictionary_page() {
                assert_eq!(page.num_values() as usize, self.entries);
                dictionary = Some(
                    ParquetDictDecoder::decode_eager_values(
                        &page,
                        &descr,
                        &self.dtype,
                        ctx.allocator(),
                    )
                    .unwrap(),
                );
                continue;
            }
            assert_eq!(page.num_values() as usize, PAGE);
            let ty = if self.entries == 0 {
                assert_eq!(page.encoding(), Encoding::PLAIN);
                self.dtype.clone()
            } else {
                assert_eq!(page.encoding(), Encoding::RLE_DICTIONARY);
                DType::Primitive(PType::U32, self.dtype.nullability())
            };
            let data = ParquetPageData::from_page(page, &descr).unwrap();
            if projected {
                pages.push((data, masks[pages.len()].clone()));
                continue;
            }
            let selected = ParquetPage::try_new(data, ty, PAGE)
                .unwrap()
                .filter(masks[output.len()].clone())
                .unwrap()
                .execute::<Canonical>(ctx)
                .unwrap()
                .into_array();
            let values = if let Some(dict) = &dictionary {
                DictArray::try_new(selected, dict.clone())
                    .unwrap()
                    .into_array()
                    .execute::<Canonical>(ctx)
                    .unwrap()
                    .into_array()
            } else {
                selected
            };
            let options = ArrowExportOptions::default().with(CompactBuffers(compact));
            output.push(
                values
                    .execute_arrow_with_options(Some(field), &options, ctx)
                    .unwrap(),
            );
        }
        if projected {
            let ty = DType::Primitive(PType::U32, self.dtype.nullability());
            let codes = scandal_parquet::bench::projected_codes(pages, &ty, ctx).unwrap();
            let entries = dictionary.unwrap();
            let values = Packed::project(codes, entries, ctx).unwrap();
            let options = ArrowExportOptions::default().with(CompactBuffers(compact));
            output.push(
                values
                    .execute::<Canonical>(ctx)
                    .unwrap()
                    .into_array()
                    .execute_arrow_with_options(Some(field), &options, ctx)
                    .unwrap(),
            );
        }
        (start.elapsed().as_nanos(), output)
    }

    fn parquet(
        &self,
        selection: &RowSelection,
        policy: RowSelectionPolicy,
    ) -> (u128, Vec<ArrayRef>) {
        let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(
            self.bytes.clone(),
            self.metadata.clone(),
        )
        .with_batch_size(PAGE)
        .with_row_selection(selection.clone())
        .with_row_selection_policy(policy)
        .build()
        .unwrap();
        let start = Instant::now();
        let values = reader
            .map(|batch| Arc::clone(batch.unwrap().column(0)))
            .collect();
        (start.elapsed().as_nanos(), values)
    }

    fn measure(&self, label: &str, bits: &[bool], ctx: &mut ExecutionCtx) {
        let masks: Vec<_> = bits
            .as_chunks::<PAGE>()
            .0
            .iter()
            .map(|chunk| Mask::from_iter(chunk.iter().copied()))
            .collect();
        let filter_bits = BooleanArray::from(bits.to_vec());
        let selection = RowSelection::from_filters(std::slice::from_ref(&filter_bits));
        let expected = filter(&self.input, &filter_bits).unwrap();
        let mut samples = [const { Vec::new() }; 6];
        let methods = if self.entries == 0 { 3 } else { 6 };
        for round in 0..22 {
            for step in 0..methods {
                let method = (round + step) % methods;
                let (ns, values) = match method {
                    0 => self.ours(false, true, &masks, ctx),
                    1 => self.parquet(&selection, RowSelectionPolicy::Mask),
                    5 => self.ours(false, false, &masks, ctx),
                    3 | 4 => self.ours(true, method == 3, &masks, ctx),
                    _ => self.parquet(&selection, RowSelectionPolicy::Selectors),
                };
                if round == 0 {
                    let arrays: Vec<_> = values.iter().map(AsRef::as_ref).collect();
                    assert_eq!(concat(&arrays).unwrap().as_ref(), expected.as_ref());
                } else {
                    samples[method].push(ns);
                }
                black_box(values);
            }
        }
        let [ours, mask, selectors, scan, views, page_views] = samples.map(|mut times| {
            if times.is_empty() {
                return f64::NAN;
            }
            times.sort_unstable();
            times[times.len() / 2] as f64 / N as f64
        });
        println!(
            "{label:18} {ours:8.3} {mask:8.3} {selectors:8.3} {scan:8.3} {views:8.3} {page_views:8.3}"
        );
    }
}

fn main() {
    let session = new_scan_session();
    initialize_session(&session);
    let mut ctx = session.create_execution_ctx();
    println!(
        "column selection       ScanDAL     Mask Selectors Scan ScanViews PageViews (ns/input row)"
    );
    for (name, strings, entries, nullable) in [
        ("i64", false, 0, false),
        ("i64d200", false, 200, false),
        ("strd200", true, 200, false),
        ("strd50k", true, 50_000, false),
        ("str", true, 0, false),
        ("nullable", true, 200, true),
    ] {
        let column = Column::new(strings, entries, nullable);
        for rate in [1, 10, 100, 500, 990, 1000] {
            let mut bits: Vec<_> = (0..N).map(|i| i < N * rate / 1000).collect();
            shuffle(&mut bits, 98765);
            column.measure(
                &format!("{name} {}%", f64::from(u32::try_from(rate).unwrap()) / 10.),
                &bits,
                &mut ctx,
            );
        }
        let runs: Vec<_> = (0..N).map(|i| i % 10_000 < 1000).collect();
        column.measure(&format!("{name} runs"), &runs, &mut ctx);
    }
}
