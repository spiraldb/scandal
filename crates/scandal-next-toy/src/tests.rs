use vortex_array::arrays::struct_::StructArraySlotsExt;
use super::*;
use scandal_next::fields::Path;
use scandal_next::scan::*;
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::ExecutionCtx;
use vortex_buffer::ByteBuffer;
use vortex_session::VortexSession;

use crate::writer::{Row, write};
use scandal::plan::{AggRequest, Emit, FieldOrdinal, IntegerSum, SumWidth};
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator};
use vortex_expr::{Expression, col, compare_with_mode, lit};

fn run(data: &[Vec<u8>; 2], emit: Emit, filter: Option<Expression>, wanted: Wanted)
    -> VortexResult<Vec<Vec<Scalar>>>
{
    let plan = file(data[0].len() as u64)?;
    let filter = filter.map(|e| e.bind(plan.dtype())).transpose()?;
    let query = Query { rows: None, filter, emit, ordered: true, wanted };
    let session = VortexSession::empty();
    let scan = Scan::open(Arc::new(plan), query, Config::new(session.clone()))?;
    let mut ctx = ExecutionCtx::new(session);
    let mut output = vec![];
    loop {
        match scan.worker().step(|| 0, 1)? {
            Progress::Reads(reads) => for read in reads {
                let span = read.span();
                let start = span.offset as usize;
                let object = &data[span.object as usize];
                let bytes = ByteBuffer::copy_from(&object[start..start + span.len as usize]);
                read.complete(0, Ok(bytes));
            },
            Progress::Output(batch) => {
                let columns = batch.array.execute::<StructArray>(&mut ctx)?;
                for i in 0..columns.len() {
                    output.push((0..columns.fields().len()).map(|j| {
                        columns.unmasked_field(j).execute_scalar(i, &mut ctx)
                    }).collect::<VortexResult<Vec<_>>>()?);
                }
            }
            Progress::Continue => {}
            Progress::Idle => panic!(),
            Progress::Done => break,
        }
    }
    Ok(output)
}

fn rows() -> Vec<Row> {
    (0..103).map(|i| (
        (i < 37 || i % 7 != 0).then_some(i - 52),
        (i >= 37 || i % 5 != 0).then(|| ["alpha", "βeta", "zebra", ""][i as usize % 4].to_owned()),
    )).collect()
}

fn project(fields: &[usize]) -> VortexResult<Emit> {
    Path::project(&schema(), fields.iter().map(|&i| Path::from(FieldOrdinal(i as _))).collect())
}

fn number(s: &Scalar) -> Option<i64> {
    s.as_primitive().as_()
}

fn text(s: &Scalar) -> Option<String> {
    s.as_utf8().value().map(|s| s.to_string())
}

#[test]
fn projection() -> VortexResult<()> {
    let input = rows();
    for indexed in [false, true] {
        let data = write(&input, indexed, &[]);
        let result = run(&data, project(&[0, 1])?, None, Wanted::All)?;
        assert_eq!(result.iter().map(|r| (number(&r[0]), text(&r[1]))).collect::<Vec<_>>(), input);
    }
    Ok(())
}
