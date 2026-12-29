//! Files made by Lance's own writer.

use std::collections::{BTreeMap, HashMap};
use std::io::Cursor;

use arrow_array::RecordBatch;
use bytes::Bytes;
use lance_core::datatypes::Schema;
use lance_encoding::decoder::PageEncoding;
use lance_encoding::encoder::EncodedBatch;
use lance_encoding::format::metadata::page_layout::Layout;
use lance_file::reader::EncodedBatchReaderExt;
use lance_file::version::ConcreteFileVersion;
use lance_file::versions;
use lance_file::writer::FileWriterOptions;
use lance_io::object_store::ObjectStore;

#[expect(
    clippy::disallowed_types,
    reason = "Lance field metadata uses std HashMap."
)]
pub struct Options {
    pub version: ConcreteFileVersion,
    /// Of each write, and of the bytes that a column buffers before it makes a page.
    pub rows: usize,
    pub page: u64,
    /// Lance's settings for each field.
    pub settings: Vec<HashMap<String, String>>,
}

/// Lance is on another release of Arrow. The IPC format is the same in both.
fn convert(batch: &RecordBatch) -> arrow58::array::RecordBatch {
    let mut out = vec![];
    let mut writer = arrow_ipc::writer::StreamWriter::try_new(&mut out, &batch.schema()).unwrap();
    writer.write(batch).unwrap();
    writer.finish().unwrap();
    drop(writer);
    arrow58::ipc::reader::StreamReader::try_new(Cursor::new(out), None)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
}

pub fn write(batch: &RecordBatch, options: &Options) -> Bytes {
    let batch = convert(batch);
    let fields = batch
        .schema()
        .fields()
        .iter()
        .enumerate()
        .map(|(i, field)| {
            field
                .as_ref()
                .clone()
                .with_metadata(options.settings.get(i).cloned().unwrap_or_default())
        })
        .collect::<Vec<_>>();
    let schema = std::sync::Arc::new(arrow58::datatypes::Schema::new(fields));
    let batch = batch.with_schema(schema).unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let (store, path) = (ObjectStore::memory(), "file.lance".into());
        let schema = Schema::try_from(batch.schema().as_ref()).unwrap();
        let limits = FileWriterOptions {
            data_cache_bytes: Some(options.page * batch.num_columns() as u64),
            max_page_bytes: Some(options.page * 2),
            ..Default::default()
        };
        let mut writer = versions::create_writer(
            options.version,
            store.create(&path).await.unwrap(),
            schema,
            limits,
        )
        .unwrap();
        let mut start = 0;
        while start < batch.num_rows() {
            let len = options.rows.min(batch.num_rows() - start);
            writer.write_batch(&batch.slice(start, len)).await.unwrap();
            start += len;
        }
        writer.finish().await.unwrap();
        store.read_one_all(&path).await.unwrap()
    })
}

/// Counts what the writer chose, so that a test says what it has covered.
pub fn layouts(file: &Bytes, seen: &mut BTreeMap<String, usize>) {
    for page in EncodedBatch::try_from_self_described_lance(file.clone())
        .unwrap()
        .page_table
        .iter()
        .flat_map(|column| column.page_infos.iter())
    {
        let layout = match &page.encoding {
            PageEncoding::Structural(layout) => layout.clone(),
            _ => continue,
        };
        let kind = |encoding: &Option<lance_encoding::format::metadata::CompressiveEncoding>| {
            let text = format!(
                "{:?}",
                encoding.as_ref().unwrap().compression.as_ref().unwrap()
            );
            text.split('(').next().unwrap().to_string()
        };
        let name = match layout.layout.unwrap() {
            Layout::MiniBlockLayout(l) => format!(
                "chunks {}{}",
                kind(&l.value_compression),
                if l.dictionary.is_some() {
                    " dictionary"
                } else {
                    ""
                }
            ),
            Layout::FullZipLayout(l) => format!(
                "zipped {}{}",
                kind(&l.value_compression),
                if page.buffer_offsets_and_sizes.len() > 1 {
                    " index"
                } else {
                    ""
                }
            ),
            Layout::ConstantLayout(l) => format!(
                "constant {}{}",
                if l.inline_value.is_some() {
                    "inline "
                } else {
                    ""
                },
                page.buffer_offsets_and_sizes.len()
            ),
            Layout::BlobLayout(_) => "blob".into(),
        };
        *seen.entry(name).or_default() += 1;
    }
}
