use super::*;
use vortex_array::dtype::FieldPath;
use vortex_layout::layouts::indexed::IndexedLayout;
use vortex_layout::segments::SegmentSinkRef;
use vortex_layout::sequence::{SendableSequentialStream, SequencePointer};
use vortex_layout::{LayoutStrategy, LayoutWriterContext};

// The pinned writer elides the wrapper when there are no configured indexes.
struct Indexed<T>(T);

#[async_trait::async_trait]
impl<T: LayoutStrategy> LayoutStrategy for Indexed<T> {
    async fn write_stream(
        &self,
        ctx: LayoutWriterContext,
        sink: SegmentSinkRef,
        stream: SendableSequentialStream,
        eof: SequencePointer,
        session: &VortexSession,
    ) -> VortexResult<LayoutRef> {
        let data = self.0.write_stream(ctx, sink, stream, eof, session).await?;
        Ok(IndexedLayout::try_new(data, vec![], vec![])?.into_layout())
    }
}

#[test]
fn indexed_table_and_list_children() -> VortexResult<()> {
    let session = session();
    let lists =
        ListArray::from_iter_primitive::<arrow_array::types::Int32Type, _, _>((0..1000).map(|i| {
            match i % 7 {
                1 => None,
                2 => Some(vec![]),
                _ => Some(vec![Some(i), None, Some(i + 1)]),
            }
        }));
    let batch = RecordBatch::try_from_iter([
        (
            "k",
            Arc::new(Int32Array::from_iter_values(0..1000)) as ArrayRef,
        ),
        ("xs", Arc::new(lists) as ArrayRef),
    ])
    .unwrap();
    let flat = || {
        Arc::new(Indexed(ChunkedLayoutStrategy::new(
            FlatLayoutStrategy::default(),
        )))
    };
    let table = TableStrategy::new(flat(), flat()).with_list_layout();
    // Statistics are themselves a table. Reading the data must not require
    // the zone table to have the flat layout used by the default writer.
    let stats = TableStrategy::new(flat(), flat());
    let zones = ZonedStrategy::new(
        FlatLayoutStrategy::default(),
        stats,
        ZonedLayoutOptions {
            block_size: 100.try_into().unwrap(),
            ..Default::default()
        },
    );
    let table = table.with_field_writer(FieldPath::from_name("k"), Arc::new(Indexed(zones)));
    let file = write_table(batch.clone(), Indexed(table), &session)?;
    let mut seen = BTreeMap::new();
    layouts(&file, &session, &mut seen);
    assert!(seen.contains_key("vortex.zoned"), "{seen:?}");
    check(&file, &file, &session)?;
    let table = TableStrategy::new(flat(), flat()).with_list_layout();
    let data = to_array(batch, &session)?;
    let chunks = ChunkedArray::try_new(
        vec![data.slice(0..345)?, data.slice(345..1000)?],
        data.dtype().clone(),
    )?;
    let file = encode(
        chunks.into_array(),
        ChunkedLayoutStrategy::new(Indexed(table)),
        &session,
    )?;
    let mut seen = BTreeMap::new();
    layouts(&file, &session, &mut seen);
    assert!(seen.contains_key("vortex.chunked"));
    check(&file, &file, &session)
}

pub(super) fn write_table(
    batch: RecordBatch,
    table: impl LayoutStrategy,
    session: &VortexSession,
) -> VortexResult<Bytes> {
    encode(to_array(batch, session)?, table, session)
}

fn to_array(batch: RecordBatch, session: &VortexSession) -> VortexResult<vortex_array::ArrayRef> {
    let schema = Field::new("", DataType::Struct(batch.schema().fields().clone()), false);
    session
        .arrow()
        .from_arrow_array(Arc::new(StructArray::from(batch)), &schema)
}

fn encode(
    a: vortex_array::ArrayRef,
    table: impl LayoutStrategy,
    session: &VortexSession,
) -> VortexResult<Bytes> {
    let mut out = ByteBufferMut::empty();
    block_on(|handle| async {
        session
            .clone()
            .with_handle(handle)
            .write_options()
            .disable_editions()
            .with_strategy(Arc::new(table))
            .write(&mut out, a.to_array_stream())
            .await
    })?;
    Ok(Bytes::copy_from_slice(out.freeze().as_slice()))
}

pub(super) fn check(file: &Bytes, oracle: &Bytes, session: &VortexSession) -> VortexResult<()> {
    let output = pack([("xs", col("xs"))], Nullability::NonNullable);
    for n in [0, 1, 500, 999, 1000] {
        let filter = lt(col("k"), lit(n));
        let want = existing(oracle, Some(&filter), &output, session)?;
        let (got, _) = scan(&mut Rng(5), open, file, Some(&filter), &[1], session)?;
        assert_eq!(got.iter().map(|a| a.len()).sum::<usize>(), n as usize);
        if n > 0 {
            let form = arrow(want[0].clone(), session);
            assert!(same_rows(
                &concat(got, &form, session),
                &concat(want, &form, session)
            ));
        }
    }
    Ok(())
}
