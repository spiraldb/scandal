//! The pinned writer has no ListView layout. Supply the plugin used by
//! Scandal's list_pack tests, with four flat columns and no metadata.
use super::indexed::{check, write_table};
use super::*;
use futures::StreamExt;
use vortex_array::dtype::{DType, PType};
use vortex_error::{vortex_bail, vortex_err};
use vortex_layout::layouts::struct_::StructLayout;
use vortex_layout::segments::{SegmentSinkRef, SegmentSource};
use vortex_layout::sequence::{
    SendableSequentialStream, SequencePointer, SequentialStreamAdapter, SequentialStreamExt,
};
use vortex_layout::session::LayoutSessionExt;
use vortex_layout::{
    DynLayout, EmptyLayoutData, Layout, LayoutBuildContext, LayoutChildType, LayoutDeserialization,
    LayoutId, LayoutParts, LayoutPlugin, LayoutReaderContext, LayoutReaderRef, LayoutSerialization,
    LayoutStrategy, LayoutWriterContext, VTable, layout_children,
};
use vortex_session::registry::CachedId;

#[derive(Clone, Debug)]
struct Views;

impl VTable for Views {
    type LayoutData = EmptyLayoutData;

    fn id(&self) -> LayoutId {
        static ID: CachedId = CachedId::new("vortex.listview");
        *ID
    }

    fn nslots(_layout: &Layout<Self>) -> usize {
        4
    }

    fn slot_to_child(layout: &Layout<Self>, slot: usize) -> Option<usize> {
        match slot {
            0..=2 => Some(slot),
            3 => layout.dtype().is_nullable().then_some(3),
            _ => None,
        }
    }

    fn child_dtype(layout: &Layout<Self>, slot: usize) -> VortexResult<DType> {
        match slot {
            0 => layout
                .dtype()
                .as_list_element_opt()
                .map(|dt| dt.as_ref().clone())
                .ok_or_else(|| vortex_err!("expected DType::List")),
            1 | 2 => Ok(DType::Primitive(PType::U32, Nullability::NonNullable)),
            3 if layout.dtype().is_nullable() => Ok(DType::Bool(Nullability::NonNullable)),
            _ => vortex_bail!("invalid Views slot {slot}"),
        }
    }

    fn child_type(_layout: &Layout<Self>, slot: usize) -> LayoutChildType {
        match slot {
            0 => LayoutChildType::Auxiliary("elements".into()),
            1 => LayoutChildType::Auxiliary("offsets".into()),
            2 => LayoutChildType::Auxiliary("sizes".into()),
            _ => LayoutChildType::Auxiliary("validity".into()),
        }
    }

    fn new_reader(
        _layout: &Layout<Self>,
        _name: Arc<str>,
        _segment_source: Arc<dyn SegmentSource>,
        _session: &VortexSession,
        _ctx: &LayoutReaderContext,
    ) -> VortexResult<LayoutReaderRef> {
        vortex_bail!("Views has no upstream reader")
    }
}

impl LayoutPlugin for Views {
    fn is_indivisible(&self) -> bool {
        VTable::is_indivisible(self)
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn id(&self) -> LayoutId {
        VTable::id(self)
    }

    fn serialize(&self, _: &dyn DynLayout, _: &VortexSession) -> VortexResult<LayoutSerialization> {
        Ok(LayoutSerialization {
            serialized_id: VTable::id(self),
            metadata: vec![],
        })
    }

    fn deserialize(
        &self,
        parts: LayoutDeserialization<'_>,
        _: &LayoutBuildContext<'_>,
    ) -> VortexResult<LayoutRef> {
        Ok(parts.into_layout(self, EmptyLayoutData))
    }
}

// One batch. Write its four physical children through the ordinary table writer.
struct Children(vortex_array::ArrayRef);

#[async_trait::async_trait]
impl LayoutStrategy for Children {
    async fn write_stream(
        &self,
        ctx: LayoutWriterContext,
        sink: SegmentSinkRef,
        stream: SendableSequentialStream,
        eof: SequencePointer,
        session: &VortexSession,
    ) -> VortexResult<LayoutRef> {
        let dtype = stream.dtype().clone();
        let parts = self.0.clone();
        let stream = SequentialStreamAdapter::new(
            parts.dtype().clone(),
            stream.map(move |item| item.map(|(id, _)| (id, parts.clone()))),
        );
        let flat = || Arc::new(FlatLayoutStrategy::default());
        let table = TableStrategy::new(flat(), flat())
            .write_stream(ctx, sink, stream.sendable(), eof, session)
            .await?;
        let children = (0..4)
            .map(|i| Ok(table.slot(StructLayout::field_slot(i))?.unwrap()))
            .collect::<VortexResult<Vec<_>>>()?;
        Ok(LayoutParts::new(
            Views,
            dtype,
            table.row_count(),
            vec![],
            layout_children(children),
            EmptyLayoutData,
        )
        .into_layout())
    }
}

#[test]
fn overlapping_views_match_an_ordinary_list_file() -> VortexResult<()> {
    let session = session();
    session.layouts().register(&Views as &dyn LayoutPlugin);
    let start = |i: u32| (i * 37) % 103 * 8;
    let size = |i: u32| (i + 3) % 17;
    let valid = |i: u32| i % 7 != 3;
    let elements = Int32Array::from_iter((0..1000).map(|i| (i != 999).then_some(i)));
    let parts = RecordBatch::try_from_iter([
        ("values", Arc::new(elements) as ArrayRef),
        (
            "starts",
            Arc::new(UInt32Array::from_iter_values((0..1000).map(start))) as ArrayRef,
        ),
        (
            "sizes",
            Arc::new(UInt32Array::from_iter_values((0..1000).map(size))) as ArrayRef,
        ),
        (
            "valid",
            Arc::new(BooleanArray::from_iter((0..1000).map(valid))) as ArrayRef,
        ),
    ])
    .unwrap();
    let schema = Field::new("", DataType::Struct(parts.schema().fields().clone()), false);
    let parts = session
        .arrow()
        .from_arrow_array(Arc::new(StructArray::from(parts)), &schema)?;
    let lists = ListArray::from_iter_primitive::<arrow_array::types::Int32Type, _, _>(
        (0..1000).map(|i| valid(i).then(|| (start(i)..start(i) + size(i)).map(|v| Some(v as i32)))),
    );
    let batch = RecordBatch::try_from_iter([
        (
            "k",
            Arc::new(Int32Array::from_iter_values(0..1000)) as ArrayRef,
        ),
        ("xs", Arc::new(lists) as ArrayRef),
    ])
    .unwrap();
    let oracle = super::serial::shredded(&batch, &session);
    let writer = TableStrategy::new(
        Arc::new(FlatLayoutStrategy::default()),
        Arc::new(Children(parts)),
    )
    .with_field_writer(
        vortex_array::dtype::FieldPath::from_name("k"),
        Arc::new(FlatLayoutStrategy::default()),
    );
    let file = write_table(batch, writer, &session)?;
    check(&file, &oracle, &session)
}
