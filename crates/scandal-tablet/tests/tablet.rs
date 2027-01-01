#![cfg_attr(
    test,
    allow(
        clippy::cast_possible_truncation,
        clippy::clone_on_ref_ptr,
        clippy::expect_used,
        clippy::panic,
        clippy::tests_outside_test_module,
        clippy::unwrap_used,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
mod common;
use common::*;
use scandal::format::FileFormat;
use scandal::plan::Span;
use scandal::scan::LinkEstimate;
use scandal_tablet::Tablet;
use vortex_array::{
    ExecutionCtx, IntoArray,
    arrays::{ListArray, PrimitiveArray},
    validity::Validity,
};
use vortex_expr::{col, eq, gt, lit};

fn city(i: i64) -> Option<String> {
    (i % 7 != 0).then(|| ["oslo", "rome", "lima", "kyiv"][(i % 4) as usize].to_string())
}

/// 3 groups; ids ascend across groups from 1.
fn sample() -> Vec<Vec<Row>> {
    sample_of(&[4000, 2500, 5000])
}

fn sample_of(sizes: &[usize]) -> Vec<Vec<Row>> {
    let mut id = 0;
    sizes
        .iter()
        .map(|&n| {
            (0..n)
                .map(|_| {
                    id += 1;
                    Row {
                        id,
                        city: city(id),
                        price: if id > 6000 { 9.5 } else { id as f64 * 0.5 },
                        tags: (0..id % 4).map(|t| (id * 10 + t) as i32).collect(),
                    }
                })
                .collect()
        })
        .collect()
}

fn report(name: &str, o: &Outcome, file_len: usize) {
    println!(
        "{name}: rows={} reads={} bytes={} of {file_len}",
        o.rows.len(),
        o.reads,
        o.bytes
    );
}

const ALL: [usize; 4] = [0, 1, 2, 3];

fn expected(rows: impl Iterator<Item = Row>) -> Vec<Vec<Cell>> {
    rows.map(|r| r.cells(&ALL)).collect()
}

#[test]
fn full_scan() {
    let g = sample();
    let data = write(&g, &[]);
    let o = run(&data, None, &ALL).unwrap();
    let session = scandal::session::new_scan_session();
    let open = Tablet.open(Span::trailer(0, data.len() as u64), &session);
    let audited = scandal::audit::file(open, &data, &session).unwrap();
    assert_eq!(audited.len(), o.rows.len());
    report("full scan", &o, data.len());
    assert_eq!(o.rows, expected(g.into_iter().flatten()));
}

fn check(
    name: &str,
    g: &[Vec<Row>],
    data: &[u8],
    filter: Option<vortex_expr::Expression>,
    keep: impl Fn(&Row) -> bool,
) -> Outcome {
    let o = run(data, filter, &ALL).unwrap();
    report(name, &o, data.len());
    assert_eq!(
        o.rows,
        expected(g.iter().flatten().filter(|r| keep(r)).cloned()),
        "{name}"
    );
    o
}

#[test]
fn id_filter_skips_groups() {
    let g = sample();
    let data = write(&g, &[]);
    let o = check(
        "id > 6600",
        &g,
        &data,
        Some(gt(col("id"), lit(6600i64))),
        |r| r.id > 6600,
    );
    // groups 0 and 1 hold ids 1..=6500 and cannot match
    let full = run(&data, None, &ALL).unwrap();
    assert!(
        o.bytes < full.bytes / 2,
        "read {} of {}",
        o.bytes,
        full.bytes
    );
}

#[test]
fn city_equals() {
    let g = sample();
    let data = write(&g, &[]);
    check(
        "city = 'lima'",
        &g,
        &data,
        Some(eq(col("city"), lit("lima"))),
        |r| r.city.as_deref() == Some("lima"),
    );
    check(
        "city = 'nowhere'",
        &g,
        &data,
        Some(eq(col("city"), lit("nowhere"))),
        |_| false,
    );
}

#[test]
fn one_row() {
    let g = sample();
    let data = write(&g, &[]);
    let full = run(&data, None, &ALL).unwrap();
    // One group survives the id zones. The filter must read all of that group's ids (20000 bytes),
    // plus the dictionary, one city page, one price page, offsets and elements. Raw and RLE price pages:
    for id in [5003i64, 6900] {
        let o = check(
            &format!("id = {id}"),
            &g,
            &data,
            Some(eq(col("id"), lit(id))),
            |r| r.id == id,
        );
        assert!(
            o.bytes < full.bytes / 2,
            "read {} of {}",
            o.bytes,
            full.bytes
        );
    }
}

#[test]
fn deletes_remove_rows() {
    let g = sample_of(&[300, 300]);
    let del: Vec<Option<Vec<bool>>> = vec![Some((0..300).map(|i| i % 3 == 0).collect()), None];
    let data = write(&g, &del);
    let o = run(&data, None, &ALL).unwrap();
    report("deletes", &o, data.len());
    assert_eq!(count(&data).unwrap().0, 500);
    let kept = g[0]
        .iter()
        .enumerate()
        .filter(|(i, _)| i % 3 != 0)
        .map(|(_, r)| r.clone())
        .chain(g[1].iter().cloned());
    assert_eq!(o.rows, expected(kept));
    let o = run(&data, Some(gt(col("id"), lit(290i64))), &ALL).unwrap();
    report("deletes + id > 290", &o, data.len());
    let kept = g[0]
        .iter()
        .enumerate()
        .filter(|(i, _)| i % 3 != 0)
        .map(|(_, r)| r.clone())
        .chain(g[1].iter().cloned());
    assert_eq!(o.rows, expected(kept.filter(|r| r.id > 290)));
}

#[test]
fn empty_and_single() {
    let data = write(&[vec![]], &[]);
    let o = run(&data, None, &ALL).unwrap();
    report("zero rows", &o, data.len());
    assert!(o.rows.is_empty());
    let g = sample_of(&[1]);
    let data = write(&g, &[]);
    let o = run(&data, None, &ALL).unwrap();
    report("one row", &o, data.len());
    assert_eq!(o.rows, expected(g.into_iter().flatten()));
}

#[test]
fn link_prices() {
    let groups = sample();
    let data = write(&groups, &[]);
    for link in [
        LinkEstimate {
            latency_ns: 0,
            ..LinkEstimate::LOCAL_DISK
        },
        LinkEstimate::LOCAL_DISK,
        LinkEstimate {
            bytes_per_s: 1_000_000_000,
            latency_ns: 50_000,
        },
        LinkEstimate {
            bytes_per_s: 100_000_000,
            latency_ns: 30_000_000,
        },
    ] {
        println!("{link:?}");
        let miss = run_on(&data, Some(eq(col("city"), lit("nowhere"))), &ALL, link).unwrap();
        report("miss", &miss, data.len());
        assert!(miss.rows.is_empty());
        // The suffix holds the third vocabulary. With no exposed wait,
        // check the other two vocabularies alone. Otherwise read the city
        // streams directly, but never fetch a projected column on a miss.
        let mut expected = vec![
            data.len() - Span::TRAILER_BYTES as usize..data.len(),
            32000..32036,
            134251..134287,
        ];
        if link.latency_ns != 0 {
            expected.extend([32036..40036, 40036..41176, 134287..139287, 139287..140000]);
        }
        let mut actual = miss.spans;
        actual.sort_unstable_by_key(|r| r.start);
        expected.sort_unstable_by_key(|r| r.start);
        assert_eq!(actual, expected);
        let one = run_on(&data, Some(eq(col("id"), lit(5003i64))), &ALL, link).unwrap();
        report("one", &one, data.len());
        assert_eq!(one.rows, [groups[1][1002].cells(&ALL)]);
        // The list reads offsets before elements. Other columns may join a read or land between them.
        let list: Vec<_> = one
            .spans
            .into_iter()
            .map(|s| s.start.max(157160)..s.end.min(182164))
            .filter(|s| !s.is_empty())
            .collect();
        assert_eq!(list, [157160..167164, 167164..182164]);
    }
}

#[test]
fn count_uses_only_the_footer() {
    let data = write(&sample(), &[]);
    assert_eq!(count(&data).unwrap(), (11500, Span::TRAILER_BYTES));
}

#[path = "../../scandal/tests/support/shares.rs"]
mod shares;

#[test]
fn shares_match_source() {
    let gone = |n: usize| Some((0..n).map(|i| i % 3 == 0).collect());
    let data = write(&sample(), &[None, gone(2500), gone(5000)]);
    let plan = || std::sync::Arc::new(scandal_tablet::plan(0, data.len() as u64).unwrap());
    shares::check(
        plan,
        &shares::file(&data),
        &scandal::session::new_scan_session(),
        "id",
        &[0, 1, 2],
        sample()
            .into_iter()
            .flatten()
            .enumerate()
            .filter_map(|(i, r)| {
                let local = if i < 6500 {
                    i.saturating_sub(4000)
                } else {
                    i - 6500
                };
                (i < 4000 || local % 3 != 0)
                    .then(|| (i as u64, vec![r.id.into(), r.city.into(), r.price.into()]))
            }),
    );
}

#[test]
fn lists_match_source() {
    let groups = sample_of(&[13, 7]);
    let data = write(&groups, &[]);
    let session = scandal::session::new_scan_session();
    let plan = scandal_tablet::plan(0, data.len() as u64).unwrap();
    let mut offsets = vec![0u64];
    let mut elements = vec![];
    for row in groups.into_iter().flatten() {
        elements.extend(row.tags);
        offsets.push(elements.len() as u64);
    }
    let source = ListArray::try_new(
        PrimitiveArray::from_iter(elements).into_array(),
        PrimitiveArray::from_iter(offsets).into_array(),
        Validity::NonNullable,
        &mut ExecutionCtx::new(session.clone()),
    )
    .unwrap();
    shares::lists(
        std::sync::Arc::new(plan),
        &data,
        &session,
        "tags",
        source.into_array(),
    );
}
