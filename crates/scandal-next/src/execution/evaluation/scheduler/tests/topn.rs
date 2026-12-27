use super::*;
use crate::scan::{TopN, OrderKey};
use vortex_expr::col;

#[test]
fn winners_keep_boundary_ties_and_leave_offset_to_sort() {
    for workers in 1..=8 {
        for complete in [false, true] {
            let plan = table(vec![ints([3,2,2,0,1,2], &[2,4,6], 0), ints(0..6, &[3,6], 100)]);
            let wanted = Wanted::TopN(TopN {
                keys: vec![OrderKey { expr: col("a").bind(plan.dtype()).unwrap(), descending: false, nulls_first: true }],
                limit: 2, offset: 1, complete, float_order: FloatOrder::TotalOrder,
            });
            let ask = Ask { workers, plan, wanted, rows: None, filter: None, emit: None };
            let mut got = ask.output().unwrap();
            got.sort();
            assert_eq!(got.len(), if complete { 3 } else { 5 });
            assert_eq!(got[0], [Some(0)]);
            assert_eq!(got[1], [Some(1)]);
            assert!(got[2..].iter().all(|r| r == &[Some(2)]));
        }
    }
}

// The ordinary generator supplies the unfiltered columns, nested projection,
// deletes, file groups, address restriction and independent oracle.
#[test]
fn generated_topn() {
    let count = std::env::var("SCANDAL_CASE_COUNT").map_or(64, |s| s.parse().unwrap());
    let session = scandal::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let mut done = 0;
    for seed in 0usize.. {
        if done == count { break }
        let mut state = seed as u64 + 1;
        let mut pick = |n| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            (state >> 32) % n
        };
        let mut case = case(seed, false, &mut pick);
        if !matches!(case.emit, Emit::Project(_)) || case.fails.is_some() { continue }
        let desc = pick(2) == 0;
        let first = pick(2) == 0;
        let multi = pick(2) == 0;
        let complete = pick(2) == 0;
        let limit = [0, 1, 1 + pick(9), 1025, case.n][seed % 5];
        let offset = pick(5);
        let n = if limit == 0 { 0 } else { (limit + offset) as usize };
        let key = |name: &'static str, descending| OrderKey {
            expr: col(name).bind(case.plan.dtype()).unwrap(), descending, nulls_first: first,
        };
        let mut keys = vec![key("x", desc)];
        if multi { keys.push(key("y", !desc)) }
        let query = Query {
            filter: Some(case.filter), rows: case.given, emit: case.emit, ordered: false,
            wanted: Wanted::TopN(TopN { keys, limit, offset, complete, float_order: FloatOrder::TotalOrder }),
        };
        let workers = 1 + done % 8;
        let config = Config {
            workers, reads: 1 + pick(4) as usize, memory: 1024, batch_rows: 1 + pick(31) as usize,
            objects: (0..2).map(|i| Object { name: vec![i], revision: vec![] }).collect(),
            ..Config::new(session.clone())
        };
        let scan = scan::Scan::open(case.plan, query, config).unwrap();
        let mut seats: Vec<_> = (0..workers).map(|_| scan.worker()).collect();
        let mut pending = vec![];
        let mut actual = vec![];
        for turn in 1.. {
            assert!(turn < 10000, "seed {seed}");
            let step = seats[pick(workers as u64) as usize].step(|| turn).unwrap();
            pending.extend(reads(&scan));
            let idle = matches!(step, Progress::Idle);
            match step {
                Progress::Done => break,
                Progress::Output(batch) => {
                    let rows = values(&batch.array, &mut ctx);
                    assert_eq!(rows.len(), batch.rows.len() as usize);
                    actual.extend(batch.positions().into_iter().zip(rows));
                }
                _ => {}
            }
            if idle || !pending.is_empty() && pick(2) == 0 {
                assert!(!pending.is_empty(), "idle at seed {seed}");
                let read = pending.swap_remove(pick(pending.len() as u64) as usize);
                let len = read.span().len;
                read.complete(turn, Ok(vec![0; len as usize].into()));
            }
        }
        let rank = |row: &Vec<Option<i64>>| (
            row[1].is_none() != first, row[1].map(|x| if desc { -x } else { x }),
            multi.then(|| if desc { row[0].unwrap() } else { -row[0].unwrap() }),
        );
        case.rows.sort_by_key(|(_, row)| rank(row));
        let mut take = n.min(case.rows.len());
        if !complete && take > 0 {
            while take < case.rows.len() && rank(&case.rows[take].1) == rank(&case.rows[take - 1].1) {
                take += 1;
            }
        }
        let mut got: Vec<_> = actual.iter().map(|(_, row)| rank(row)).collect();
        got.sort();
        let expected: Vec<_> = case.rows[..take].iter().map(|(_, row)| rank(row)).collect();
        assert_eq!(got, expected, "seed {seed}");
        actual.sort();
        assert!(actual.windows(2).all(|w| w[0].0 != w[1].0));
        assert!(actual.iter().all(|row| case.rows.contains(row)), "seed {seed}");
        done += 1;
    }
}
