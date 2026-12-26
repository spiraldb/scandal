use vortex_functions::expr::is_null;
use std::collections::BTreeMap;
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

#[test]
fn filters_and_limit() -> VortexResult<()> {
    let rows = rows();
    let deleted = [0, 15, 36, 37, 80, 102];
    let live: Vec<_> = rows.iter().enumerate()
        .filter(|(i, _)| !deleted.contains(&(*i as u64))).map(|(_, r)| r).collect();
    for indexed in [false, true] {
        let data = write(&rows, indexed, &deleted);
        let int = compare_with_mode(CompareOperator::Gte, CompareMode::TOTAL_ORDER, col("id"), lit(-22i64));
        let result = run(&data, project(&[1])?, Some(int), Wanted::First(23))?;
        assert_eq!(result.iter().map(|r| text(&r[0])).collect::<Vec<_>>(),
            live.iter().filter(|r| r.0.is_some_and(|n| n >= -22)).take(23).map(|r| r.1.clone()).collect::<Vec<_>>());

        let string = compare_with_mode(CompareOperator::Eq, CompareMode::TOTAL_ORDER, col("label"), lit("βeta"));
        let result = run(&data, project(&[0])?, Some(string), Wanted::All)?;
        assert_eq!(result.iter().map(|r| number(&r[0])).collect::<Vec<_>>(),
            live.iter().filter(|r| r.1.as_deref() == Some("βeta")).map(|r| r.0).collect::<Vec<_>>());

        let result = run(&data, project(&[0])?, Some(is_null(col("label"))), Wanted::All)?;
        assert_eq!(result.iter().map(|r| number(&r[0])).collect::<Vec<_>>(),
            live.iter().filter(|r| r.1.is_none()).map(|r| r.0).collect::<Vec<_>>());
    }
    Ok(())
}

#[test]
fn grouped_sum() -> VortexResult<()> {
    let input = rows();
    let deleted = [1, 5, 40, 75];
    let mut expected = BTreeMap::new();
    for (i, (key, label)) in input.iter().enumerate() {
        if !deleted.contains(&(i as u64)) {
            *expected.entry(label.clone()).or_insert(0i128) += i128::from(key.unwrap_or_default());
        }
    }
    for indexed in [false, true] {
        let data = write(&input, indexed, &deleted);
        let sum = AggRequest::expr(col("id").bind(&schema())?, IntegerSum.bind(SumWidth::Wide));
        let emit = Emit::grouped_aggregate(vec![col("label").bind(&schema())?], vec![sum])?;
        let result = run(&data, emit, None, Wanted::All)?;
        let mut actual = BTreeMap::new();
        for r in result {
            *actual.entry(text(&r[0])).or_insert(0i128) += IntegerSum::wide_value(&r[1])?.unwrap_or_default();
        }
        assert_eq!(actual, expected);
    }
    Ok(())
}
