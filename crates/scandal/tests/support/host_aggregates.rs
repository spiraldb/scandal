//! Reproducible Parquet inputs and SQL for the two native host comparisons.
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{
    ArrayRef, Decimal128Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
    RecordBatch, StringArray, TimestampMicrosecondArray,
};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::{EnabledStatistics, WriterProperties};

/// Each seed writes one input shared by fifty SQL comparisons.
pub fn seeds() -> std::ops::Range<usize> {
    let setting = |name, default| {
        std::env::var(name)
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or(default)
    };
    let start = setting("SCANDAL_SEED", 100);
    start..start + setting("SCANDAL_CASE_COUNT", 100)
}

pub fn input(seed: usize, path: &Path) -> RecordBatch {
    let (batch, props) = generate(seed);
    write(path, &batch, props);
    batch
}

/// Partition the same ordered rows without changing the row group, dictionary
/// or statistics options. Vary the file count independently of worker parity.
pub fn files(seed: usize, dir: &Path) -> (RecordBatch, Vec<PathBuf>) {
    let (batch, props) = generate(seed);
    let files = split(&batch, dir, seed, 1 + (seed / 2) % 4, props);
    (batch, files)
}

fn split(
    batch: &RecordBatch,
    dir: &Path,
    seed: usize,
    parts: usize,
    props: WriterProperties,
) -> Vec<PathBuf> {
    let n = batch.num_rows();
    let parts = parts.min(n);
    (0..parts)
        .map(|i| {
            let start = i * n / parts;
            let path = dir.join(format!("{seed}-{i}.parquet"));
            write(
                &path,
                &batch.slice(start, (i + 1) * n / parts - start),
                props.clone(),
            );
            path
        })
        .collect()
}

fn write(path: &Path, batch: &RecordBatch, props: WriterProperties) {
    let mut writer =
        ArrowWriter::try_new(File::create(path).unwrap(), batch.schema(), Some(props)).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
}

#[expect(
    clippy::many_single_char_names,
    reason = "The names match columns of the generated relation."
)]
fn generate(seed: usize) -> (RecordBatch, WriterProperties) {
    let mut state = seed as u64 + 42;
    let mut draw = |n: u64| {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        ((state >> 32) % n) as usize
    };
    let n = [1, 2, 3, 7, 17, 31, 53, 113, 257, 513, 1025, 2051][draw(12)];
    let n = if seed == 99 { 4 } else { n };
    let cut = [7, 31, 64, 256, 2048][draw(5)];
    let (p, s) = [
        (5, 0),
        (9, 2),
        (15, 2),
        (18, 6),
        (19, 4),
        (28, 7),
        (38, 2),
        (38, 20),
    ][draw(8)];
    let (p, s) = if seed == 99 { (38, 0) } else { (p, s) };
    let layout = draw(4);
    let nulls = draw(5);
    let large = draw(4) == 0;
    let mut ks = vec![];
    let mut vs = vec![];
    let mut ds = vec![];
    let mut fs = vec![];
    let mut strings = vec![];
    let mut ts = vec![];
    for i in 0..n {
        let key = match layout {
            0 => i / 9,
            1 => i % 5,
            2 => i,
            _ => draw(7),
        };
        ks.push((seed.is_multiple_of(3) || key % 7 != 2).then_some(key as i64));
        let valid = match nulls {
            0 => false,
            1 => i % 3 != 0,
            2 => key % 2 == 0,
            _ => true,
        };
        let v = draw(39) as i64 - 20;
        vs.push(valid.then_some(v));
        let d = if large {
            (10i128.pow(p as u32) - 1) * i128::from(v.signum())
        } else {
            i128::from(v) * 13
        };
        // Cancellation with an overflowing prefix and an exactly representable total.
        ds.push(if seed == 99 {
            Some(if i < 2 { 9 } else { -9 } * 10i128.pow(37))
        } else {
            valid.then_some(d)
        });
        fs.push((i % 11 != 5).then_some([0., -0., f64::NAN, -2., 3., 0.][draw(6)]));
        strings.push((i % 9 != 3).then_some(["x", "X", "x ", "", "abcdefg", "abcdeFG"][draw(6)]));
        ts.push((i % 9 != 8).then_some((i as i64 - 11) * 12_345_678 - 1));
    }
    let batch = RecordBatch::try_from_iter_with_nullable([
        ("k", Arc::new(Int64Array::from(ks)) as ArrayRef, true),
        (
            "i",
            Arc::new(Int64Array::from_iter_values(0..n as i64)),
            false,
        ),
        ("v", Arc::new(Int64Array::from(vs)), true),
        (
            "d",
            Arc::new(
                Decimal128Array::from(ds)
                    .with_precision_and_scale(p, s)
                    .unwrap(),
            ),
            true,
        ),
        ("f", Arc::new(Float64Array::from(fs)), true),
        ("s", Arc::new(StringArray::from(strings)), true),
        ("ts", Arc::new(TimestampMicrosecondArray::from(ts)), true),
    ])
    .unwrap();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(cut))
        .set_dictionary_enabled(draw(2) == 0)
        .set_statistics_enabled(
            [
                EnabledStatistics::None,
                EnabledStatistics::Chunk,
                EnabledStatistics::Page,
            ][draw(3)],
        )
        .set_statistics_truncate_length(Some(3))
        .build();
    (batch, props)
}

/// Cancellation, final overflow, and a sum between the precision and
/// storage limits, alongside a null-only group and a null key.
pub fn overflow(dir: &Path, scenario: usize, parts: usize) -> (RecordBatch, Vec<PathBuf>) {
    let large = 9 * 10i128.pow(37);
    let [first, second, third, fourth] = match scenario {
        0 => [large, large, -large, -large],
        1 => [large, large, 0, 0],
        2 => [large, -large, -large, large],
        4 => [large / 3 * 2, 0, 0, 0],
        _ => [large, large / 2, 0, 0],
    };
    let batch = RecordBatch::try_from_iter([
        (
            "k",
            Arc::new(Int64Array::from(vec![
                Some(1),
                Some(1),
                Some(1),
                None,
                Some(2),
                Some(1),
                Some(1),
                Some(2),
            ])) as ArrayRef,
        ),
        (
            "d",
            Arc::new(
                Decimal128Array::from(vec![
                    Some(first),
                    None,
                    Some(second),
                    Some(0),
                    None,
                    Some(third),
                    Some(fourth),
                    None,
                ])
                .with_precision_and_scale(38, 2)
                .unwrap(),
            ) as ArrayRef,
        ),
    ])
    .unwrap();
    let files = split(
        &batch,
        dir,
        10 * scenario + parts,
        parts,
        WriterProperties::default(),
    );
    (batch, files)
}

pub const DECIMAL_QUERIES: [&str; 4] = [
    "select sum(d) from t",
    "select avg(d) from t",
    "select k,sum(d) from t group by k",
    "select k,avg(d) from t group by k",
];

/// The limit and the offset of a seed's queries over a slice of the rows.
pub fn window(seed: usize) -> (usize, usize) {
    (seed % 37 + 1, seed % 9)
}

pub fn queries(seed: usize, duck: bool) -> Vec<String> {
    let mut sql = vec![];
    let measures = [
        "sum(d),avg(d),count(d),count(*),cast(round(avg(d),2) as varchar),cast(round(sum(d),2) as varchar)",
        "sum(d*d)",
        "sum(d+d),sum(d)",
        "avg(d)",
        "sum(d)",
        "sum(v),avg(v),count(v),count(*),cast(round(avg(v),2) as varchar),cast(round(sum(v),2) as varchar)",
        "min(f),max(f),count(f)",
        "max(f)",
        "min(s),max(s),count(s)",
        "count(distinct v),count(distinct s),count(*),sum(v)",
        "count(distinct f),count(f),max(f)",
        "count(distinct d),sum(d)",
        "sum(v) a,sum(v) b,cast(round(avg(f),2) as varchar),cast(round(sum(f),2) as varchar)",
        "count(*) filter(where v>0),sum(v) filter(where v<0)",
        "median(v),sum(v)",
        "count(distinct k),count(distinct v) filter(where i%2=0),sum(i)",
        "count(distinct v+1),avg(v),min(v)",
        "sum(d*(1-d))",
        "sum(i),count(*)",
        "count(distinct s)",
    ];
    let keys = [
        "k",
        "s",
        "k,s",
        "f",
        "extract(minute FROM ts)",
        "date_trunc('minute',ts)",
        "k",
    ];
    for (j, m) in measures.iter().enumerate() {
        let key = keys[(seed * 13 + j * 3) % keys.len()];
        let filter = match (seed * 7 + j) % 13 {
            0 => " where i<0",
            1 => " where v is null",
            2 => " where i>=2",
            3 => " where v<9",
            4 => " where s like '%x%'",
            _ => "",
        };
        sql.push(format!("select {m} from t{filter}"));
        sql.push(format!("select {key},{m} from t{filter} group by {key}"));
    }
    let (cap, skip) = window(seed);
    // Without an order SQL leaves the choice of rows to the engine. DuckDB promises the first ones,
    // elsewhere the answer names its rows, and the test checks that they are a legal choice.
    let named = if duck {
        ""
    } else {
        ",string_agg(cast(i as varchar),',')"
    };
    for (sub, named) in [
        ("select * from t", named),
        ("select * from t where v>0 order by i", ""),
        ("select * from t order by i desc", ""),
    ] {
        sql.push(format!(
            "select k,sum(i),count(*){named} from ({sub} limit {cap} offset {skip}) u group by k"
        ));
    }
    sql.push(format!(
        "select sum(i),count(*){named} from (select * from t limit {cap} offset {skip}) u where v>0"
    ));
    for q in [
        "select k,s,count(*),sum(v) from t group by grouping sets ((k),(s),())",
        "select k,first_value(v order by i desc),sum(i) from t group by k",
        "select k,count(distinct s),sum(v),count(v) from t group by k order by 2 desc,k limit 5",
        "select k,sum(d),avg(d),sum(d*d) from t group by k",
        "select f,count(*),count(distinct v) from t group by f",
        "select count(*),count(v),sum(v),avg(v),min(v) from t where i<0",
    ] {
        sql.push(if duck {
            q.replace("first_value(", "first(")
        } else {
            q.to_string()
        });
    }
    assert_eq!(sql.len(), 50);
    if seed.is_multiple_of(4) && duck {
        sql[37] = "select lower(s collate nocase),count(*) from t group by s collate nocase".into();
        sql[39] = "select cast(s as char(2)),count(distinct s),sum(i) from t group by 1".into();
    }
    if seed.is_multiple_of(3) {
        sql[36] = "select count(*),count(null),count(v),sum(1) from t".into();
        sql[38] = "select count(distinct k),count(distinct v),sum(i),avg(v) from t".into();
    }
    if seed.is_multiple_of(5) {
        sql[33] =
            "select s,k,count(distinct v),sum(i),count(*) from t group by s,k having count(*)>1"
                .into();
    }
    if seed == 99 {
        sql[22] = "select count(distinct d),sum(d) from t".into();
    }
    sql
}

pub type Answer = Result<(String, Vec<Vec<String>>), String>;

pub fn compare(id: usize, sql: &str, native: Answer, next: Answer) -> bool {
    if native == next || (native.is_err() && next.is_err()) {
        return true;
    }
    let brief = |answer: Answer| match answer {
        Ok((ty, rows)) => format!("{ty} {} rows {:?}", rows.len(), &rows[..rows.len().min(3)]),
        Err(e) => e.chars().take(240).collect(),
    };
    eprintln!(
        "FAIL {id} {sql} | native {} | next {}",
        brief(native),
        brief(next)
    );
    false
}

/// An in-place refresh with exactly the same byte layout and row count.
pub fn replace(path: &Path, x: i64) {
    let data = RecordBatch::try_from_iter([(
        "x",
        Arc::new(Int64Array::from_iter_values((0..20000).map(|i| x + i % 2))) as ArrayRef,
    )])
    .unwrap();
    let props = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .build();
    let mut writer =
        ArrowWriter::try_new(File::create(path).unwrap(), data.schema(), Some(props)).unwrap();
    writer.write(&data).unwrap();
    writer.close().unwrap();
}

/// All legal scales of one precision, with a half-cent tie, a sum above
/// 2^53, and an empty group. Split the contribution across row groups.
pub fn averages(p: u8, path: &Path) -> (RecordBatch, String) {
    let mut columns = vec![
        (
            "k".to_string(),
            Arc::new(Int64Array::from(vec![7, 7, 7, 7, 7, 7, 8])) as ArrayRef,
        ),
        (
            "tiny".into(),
            Arc::new(Int8Array::from(vec![
                Some(-127),
                Some(0),
                Some(0),
                None,
                None,
                None,
                None,
            ])),
        ),
        (
            "small".into(),
            Arc::new(Int16Array::from(vec![
                Some(32101),
                Some(0),
                Some(0),
                None,
                None,
                None,
                None,
            ])),
        ),
        (
            "medium".into(),
            Arc::new(Int32Array::from(vec![
                Some(i32::MIN),
                Some(1),
                Some(0),
                None,
                None,
                None,
                None,
            ])),
        ),
        (
            "v".into(),
            Arc::new(Int64Array::from(vec![
                Some(9007199254740993),
                Some(0),
                Some(0),
                None,
                None,
                None,
                None,
            ])),
        ),
        (
            "x".into(),
            Arc::new(Float64Array::from(vec![
                Some(0.21),
                Some(0.),
                Some(0.),
                Some(0.),
                Some(0.),
                Some(0.),
                None,
            ])),
        ),
    ];
    for scale in 0..=p {
        let value = if p == 1 {
            7
        } else if p < 16 {
            21
        } else {
            9007199254740993
        };
        let values = Decimal128Array::from(vec![
            Some(value),
            Some(0),
            Some(0),
            Some(0),
            Some(0),
            Some(0),
            None,
        ])
        .with_precision_and_scale(p, scale as i8)
        .unwrap();
        columns.push((format!("d{scale}"), Arc::new(values)));
    }
    let select = columns
        .iter()
        .skip(1)
        .map(|(c, _)| format!("cast(avg({c}) as varchar),cast(round(avg({c}),2) as varchar)"))
        .collect::<Vec<_>>()
        .join(",");
    let batch = RecordBatch::try_from_iter(columns).unwrap();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(3))
        .build();
    let mut writer =
        ArrowWriter::try_new(File::create(path).unwrap(), batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    (batch, select)
}
