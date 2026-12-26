use std::sync::Arc;

use scandal_next::plan::{Cuts, Input, Inputs, Need, Shape, Step};
use scandal_next_vortex::open;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_buffer::ByteBufferMut;
use vortex_error::VortexResult;
use vortex_file::WriteOptionsSessionExt;
use vortex_io::runtime::single::block_on;
use vortex_io::session::{RuntimeSession, RuntimeSessionExt};
use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;
use vortex_layout::layouts::table::TableStrategy;
use vortex_pco::Pco;
use vortex_zstd::Zstd;

#[test]
fn compressed_pages() -> VortexResult<()> {
    let session = scandal::session::new_scan_session().with::<RuntimeSession>();
    vortex_layout::initialize(&session);
    vortex_file::register_default_encodings(&session);
    vortex_zstd::initialize(&session);
    let mut ctx = ExecutionCtx::new(session.clone());
    let values = PrimitiveArray::from_iter(0..524288i64);
    let zstd = Zstd::from_primitive(&values,1,131072,&mut ctx)?;
    let pco = Pco::from_primitive(values.as_view(),1,131072,&mut ctx)?;
    let table = StructArray::from_fields(&[("z",zstd.into_array()),("p",pco.into_array()),("i",values.into_array())])?;
    let bytes = block_on(|handle| async {
        let session = session.clone().with_handle(handle);
        let flat = Arc::new(FlatLayoutStrategy::default());
        let options = session.write_options().disable_editions()
            .with_strategy(Arc::new(TableStrategy::new(flat.clone(),flat)));
        let mut out = ByteBufferMut::empty();
        options.write(&mut out,table.into_array().to_array_stream()).await.unwrap();
        out.freeze()
    });
    let get = |s:scandal_next::plan::Span| bytes.slice_unaligned(s.offset as usize..s.offset as usize + s.len as usize);
    let plan = scandal_next::seam::load(&open(0,bytes.len() as u64,&session),&session,|s| Ok(get(s)))?;
    for i in 0..3 {
        let field = plan.field(i)?;
        let Shape::Leaf(leaf) = field.shape() else { panic!("expected flat column") };
        let [Need::Bytes(s)] = leaf.inputs() else { panic!() };
        let Step::Ready(opened,_) = leaf.open(&Inputs(&[Input::Bytes(get(*s))]))? else { panic!() };
        let expected = if i == 2 { Cuts::Anywhere } else { Cuts::At(Arc::from([131072,262144,393216])) };
        let inline = std::env::var("FLAT_LAYOUT_INLINE_ARRAY_NODE").is_ok_and(|v| v == "1");
        assert_eq!(leaf.cuts(None),if inline { expected.clone() } else { Cuts::Unknown });
        assert_eq!(leaf.cuts(Some(&opened)),expected,"field {i}");
    }
    Ok(())
}
