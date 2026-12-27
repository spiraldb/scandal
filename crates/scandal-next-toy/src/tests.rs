#[path = "pageindex.rs"]
mod pageindex;

use std::collections::BTreeMap;

use scandal::plan::{AggRequest, Emit, FieldOrdinal, IntegerSum, SumWidth};
use scandal_next::fields::Path;
use scandal_next::scan::*;
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::{StructArrayExt, StructArraySlotsExt};
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator};
use vortex_buffer::ByteBuffer;
use vortex_expr::{Expression, col, compare_with_mode, lit};
use vortex_functions::expr::is_null;

use super::*;
use crate::writer::{Row, write};
use scandal_next_format::{Exact, Rows, structure};

fn run(
    data: &[Vec<u8>; 2],
    emit: Emit,
    filter: Option<Expression>,
    wanted: Wanted,
) -> VortexResult<Vec<Vec<Scalar>>> {
    let second = match &wanted {
        Wanted::All => Wanted::All,
        Wanted::First(n) => Wanted::First(*n),
        Wanted::Candidates(v) => Wanted::Candidates(v.clone()),
    };
    let n = data[0].len() as u64;
    let baseline = scan_file(data, file(n)?, emit.clone(), filter.clone(), wanted)?;
    let actual = scan_file(data, format::file(n)?, emit, filter, second)?;
    assert_eq!(actual, baseline);
    eprintln!("paired toy rows={} work={:?}", actual.0.len(), actual.1);
    Ok(actual.0)
}

#[expect(
    clippy::type_complexity,
    reason = "Keep the fixture and its expected values together."
)]
fn scan_file(
    data: &[Vec<u8>; 2],
    plan: Plan,
    emit: Emit,
    filter: Option<Expression>,
    wanted: Wanted,
) -> VortexResult<(Vec<Vec<Scalar>>, (u64, u64, u64))> {
    let mut whole_file_read = false;
    let filter = filter.map(|e| e.bind(plan.dtype())).transpose()?;
    let query = Query {
        rows: None,
        filter,
        emit,
        ordered: true,
        wanted,
    };
    let session = VortexSession::empty();
    let scan = Scan::open(
        Arc::new(plan),
        query,
        Config {
            engine: scandal_next::scan::Engine::Cursor,
            objects: (0..2u8)
                .map(|i| scandal_next::plan::Object {
                    name: vec![i],
                    revision: vec![],
                })
                .collect(),
            ..Config::new(session.clone())
        },
    )?;
    let mut ctx = ExecutionCtx::new(session);
    let mut output = vec![];
    loop {
        match scan.worker().step(|| 0, 1)? {
            Progress::Reads(reads) => {
                for read in reads {
                    let span = read.span();
                    if span.object == 0 {
                        assert!(
                            !whole_file_read,
                            "a held whole-file suffix should satisfy this read"
                        );
                        whole_file_read = span.len as usize == data[0].len();
                    }
                    let start = span.offset as usize;
                    let object = &data[span.object as usize];
                    let bytes = ByteBuffer::copy_from(&object[start..start + span.len as usize]);
                    read.complete(0, Ok(bytes));
                }
            }
            Progress::Output(batch) => {
                let columns = batch.array.execute::<StructArray>(&mut ctx)?;
                for i in 0..columns.len() {
                    output.push(
                        (0..columns.fields().len())
                            .map(|j| columns.unmasked_field(j).execute_scalar(i, &mut ctx))
                            .collect::<VortexResult<Vec<_>>>()?,
                    );
                }
            }
            Progress::Continue => {}
            Progress::Idle => panic!(),
            Progress::Done => break,
        }
    }
    let stats = scan.stats();
    Ok((output, (stats.reads, stats.bytes_read, stats.leaves_opened)))
}

fn rows() -> Vec<Row> {
    (0..103)
        .map(|i| {
            (
                (i < 37 || i % 7 != 0).then_some(i - 52),
                (i >= 37 || i % 5 != 0)
                    .then(|| ["alpha", "βeta", "zebra", ""][i as usize % 4].to_owned()),
            )
        })
        .collect()
}

fn project(fields: &[usize]) -> VortexResult<Emit> {
    Path::project(
        &schema(),
        fields
            .iter()
            .map(|&i| Path::from(FieldOrdinal(i as _)))
            .collect(),
    )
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
        assert_eq!(
            result
                .iter()
                .map(|r| (number(&r[0]), text(&r[1])))
                .collect::<Vec<_>>(),
            input
        );
    }
    Ok(())
}

#[test]
fn filters_and_limit() -> VortexResult<()> {
    let rows = rows();
    let deleted = [0, 15, 36, 37, 80, 102];
    let live: Vec<_> = rows
        .iter()
        .enumerate()
        .filter(|(i, _)| !deleted.contains(&(*i as u64)))
        .map(|(_, r)| r)
        .collect();
    for indexed in [false, true] {
        let data = write(&rows, indexed, &deleted);
        let int = compare_with_mode(
            CompareOperator::Gte,
            CompareMode::TOTAL_ORDER,
            col("id"),
            lit(-22i64),
        );
        let result = run(&data, project(&[1])?, Some(int), Wanted::First(23))?;
        assert_eq!(
            result.iter().map(|r| text(&r[0])).collect::<Vec<_>>(),
            live.iter()
                .filter(|r| r.0.is_some_and(|n| n >= -22))
                .take(23)
                .map(|r| r.1.clone())
                .collect::<Vec<_>>()
        );

        let string = compare_with_mode(
            CompareOperator::Eq,
            CompareMode::TOTAL_ORDER,
            col("label"),
            lit("βeta"),
        );
        let result = run(&data, project(&[0])?, Some(string), Wanted::All)?;
        assert_eq!(
            result.iter().map(|r| number(&r[0])).collect::<Vec<_>>(),
            live.iter()
                .filter(|r| r.1.as_deref() == Some("βeta"))
                .map(|r| r.0)
                .collect::<Vec<_>>()
        );

        let result = run(
            &data,
            project(&[0])?,
            Some(is_null(col("label"))),
            Wanted::All,
        )?;
        assert_eq!(
            result.iter().map(|r| number(&r[0])).collect::<Vec<_>>(),
            live.iter()
                .filter(|r| r.1.is_none())
                .map(|r| r.0)
                .collect::<Vec<_>>()
        );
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
            *actual.entry(text(&r[0])).or_insert(0i128) +=
                IntegerSum::wide_value(&r[1])?.unwrap_or_default();
        }
        assert_eq!(actual, expected);
    }
    Ok(())
}

#[test]
fn selective_projection() -> VortexResult<()> {
    let mut input = rows();
    for (i, r) in input.iter_mut().enumerate() {
        r.1 = Some(format!(
            "{i:03}{}",
            "x".repeat(if (i % 37) % 11 == 0 { 0 } else { 32000 })
        ));
    }
    for indexed in [false, true] {
        let data = write(&input, indexed, &[]);
        let int = compare_with_mode(
            CompareOperator::Eq,
            CompareMode::TOTAL_ORDER,
            col("id"),
            lit(-9i64),
        );
        let result = run(&data, project(&[1])?, Some(int), Wanted::All)?;
        assert_eq!(result.len(), 1);
        assert_eq!(text(&result[0][0]), input[43].1);
        let pred = compare_with_mode(
            CompareOperator::Lt,
            CompareMode::TOTAL_ORDER,
            col("label"),
            lit("043"),
        );
        let result = run(&data, project(&[0])?, Some(pred), Wanted::All)?;
        assert_eq!(
            result.iter().map(|r| number(&r[0])).collect::<Vec<_>>(),
            input[..43].iter().map(|r| r.0).collect::<Vec<_>>()
        );
    }
    Ok(())
}

// Exercise the same refined leaves even when the scan prefers the coarse stream.
#[test]
fn indexed_payloads_without_headers() -> VortexResult<()> {
    let input = rows();
    let mut bytes = vec![];
    let ids = input.iter().map(|r| r.0.map(Value::Number)).collect();
    let chunk = writer::chunk(&mut bytes, ids, Value::Number(0), false, true);
    let index = chunk.index.unwrap();
    let table: Index = serde_json::from_slice(&bytes[index.offset as usize..]).unwrap();
    for page in &table.pages {
        let start = page.data.offset as usize;
        bytes[start - 8..start].fill(0xff);
    }
    let ty = DType::Primitive(PType::I64, NonNullable);
    let column = indexed(ty.clone(), &table.pages)?;
    let root = DType::Struct(StructFields::new(["id"].into(), vec![ty]), NonNullable);
    let plan = Plan::group(
        chunk.stream.rows,
        root.clone(),
        Children::resident(vec![Arc::new(column)]),
    )?;
    let emit = Path::project(&root, vec![Path::from(FieldOrdinal(0))])?;
    let input_file = scandal_next_format::File {
        object: 0,
        len: bytes.len() as u64,
    };
    let shim = format::indexed(
        input_file,
        &DType::Primitive(PType::I64, NonNullable),
        &table.pages,
    )?;
    let shim = Rows::new(root, Exact(chunk.stream.rows), structure(vec![shim]))?;
    let data = [bytes, vec![]];
    let (result, stats) = scan_file(&data, plan, emit.clone(), None, Wanted::All)?;
    assert_eq!(
        scan_file(&data, shim, emit, None, Wanted::All)?,
        (result.clone(), stats)
    );
    assert_eq!(
        result.iter().map(|r| number(&r[0])).collect::<Vec<_>>(),
        input
            .iter()
            .map(|r| Some(r.0.unwrap_or_default()))
            .collect::<Vec<_>>()
    );
    Ok(())
}

#[test]
fn footer_larger_than_initial_suffix() -> VortexResult<()> {
    let input = vec![(Some(17), Some("λ".repeat(40000))); 2];
    let data = write(&input, true, &[]);
    let result = run(&data, project(&[1])?, None, Wanted::All)?;
    assert_eq!(
        result.iter().map(|r| text(&r[0])).collect::<Vec<_>>(),
        input.into_iter().map(|r| r.1).collect::<Vec<_>>()
    );
    Ok(())
}

#[path = "../../scandal-next/tests/support/shares.rs"]
mod shares;

#[test]
fn shares_match_source() -> VortexResult<()> {
    let data = write(&rows(), true, &[]);
    let names = [0, 1].map(|i: u8| scandal_next::plan::Object {
        name: vec![i],
        revision: vec![],
    });
    let files: Vec<_> = names.into_iter().zip(&data).collect();
    let key = schema().as_struct_fields().names()[0].to_string();
    shares::check(
        || Arc::new(file(data[0].len() as u64).unwrap()),
        &files,
        &scandal::session::new_scan_session(),
        &key,
        &[0, 1],
        rows()
            .into_iter()
            .enumerate()
            .map(|(i, (id, label))| (i as u64, vec![id.into(), label.into()])),
    );
    Ok(())
}
