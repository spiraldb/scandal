use super::*;
use scandal_next::fields::Path;
use scandal_next::scan::*;
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::ExecutionCtx;
use vortex_buffer::ByteBuffer;
use vortex_session::VortexSession;

#[test]
fn projection() -> VortexResult<()> {
    let mut data: Vec<_> = [4i64, -6, 8].into_iter().flat_map(|v| (!v).to_le_bytes()).collect();
    let footer = serde_json::to_vec(&Block { offset: 0, len: 24, rows: 3 }).unwrap();
    data.extend(&footer);
    data.extend((footer.len() as u64).to_le_bytes());
    let plan = file(data.len() as u64)?;
    let emit = Path::project(plan.dtype(), vec![Path::from(scandal::plan::FieldOrdinal(0))])?;
    let query = Query { rows: None, filter: None, emit, ordered: true, wanted: Wanted::All };
    let session = VortexSession::empty();
    let scan = Scan::open(Arc::new(plan), query, Config::new(session.clone()))?;
    let mut ctx = ExecutionCtx::new(session);
    let mut output = vec![];
    loop {
        match scan.worker().step(|| 0, 1)? {
            Progress::Reads(reads) => for read in reads {
                let span = read.span();
                let start = span.offset as usize;
                let bytes = ByteBuffer::copy_from(&data[start..start + span.len as usize]);
                read.complete(0, Ok(bytes));
            },
            Progress::Output(batch) => {
                let columns = batch.array.execute::<StructArray>(&mut ctx)?;
                for i in 0..columns.len() {
                    output.push(columns.unmasked_field(0).execute_scalar(i, &mut ctx)?.as_primitive().as_::<i64>());
                }
            }
            Progress::Continue => {}
            Progress::Idle => panic!(),
            Progress::Done => break,
        }
    }
    assert_eq!(output, [Some(4), Some(-6), Some(8)]);
    Ok(())
}
