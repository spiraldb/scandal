//! One file or table of any format on the cursor and on the older core. The rows and their
//! addresses must agree where a test keeps none, 0.1, 50, 99.9 or 100% of them, alone or with
//! rows that the host selects.
use std::sync::Arc;

use scandal::kernel::RowSet;
use scandal::plan::FieldOrdinal;
use scandal_next::fields::Path;
use scandal_next::plan::{Object, Plan};
use scandal_next::scan::{Config, Engine, Progress, Query, Scan, Wanted};
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::scalar::Scalar;
use vortex_array::VortexSessionExecute;
use vortex_buffer::ByteBuffer;
use vortex_expr::{col, lit, lt};
use vortex_session::VortexSession;

type Out = (Vec<Vec<Scalar>>, RowSet);

fn run(
    engine: Engine, plan: Arc<Plan>, files: &[(Object, impl AsRef<[u8]>)], session: &VortexSession,
    fields: &[usize], below: Option<(&str, i64)>, rows: Option<RowSet>,
) -> Out {
    let filter = below.map(|(key, bound)| {
        let dtype = plan.dtype().as_struct_fields().field(key).unwrap().as_nonnullable();
        lt(col(key.to_owned()), lit(Scalar::from(bound).cast(&dtype).unwrap())).bind(plan.dtype()).unwrap()
    });
    let emit = Path::project(plan.dtype(), fields.iter().map(|&i| FieldOrdinal(i).into()).collect()).unwrap();
    let query = Query { rows, filter, emit, ordered: true, wanted: Wanted::All };
    let config = Config { engine, objects: files.iter().map(|f| f.0.clone()).collect(), ..Config::new(session.clone()) };
    let scan = Scan::open_files(plan, query, config, |why| panic!("the cursor fell back: {why}")).unwrap();
    let (mut worker, mut ctx, mut out, mut places) = (scan.worker(), session.create_execution_ctx(), vec![], vec![]);
    loop {
        match worker.step(|| 0, usize::MAX).unwrap() {
            Progress::Output(batch) => {
                places.push(batch.rows);
                let batch = batch.array.execute::<StructArray>(&mut ctx).unwrap();
                let columns: Vec<_> = (0..fields.len()).map(|i| batch.unmasked_field(i).clone()).collect();
                out.extend((0..batch.as_ref().len()).map(|row|
                    columns.iter().map(|c| c.execute_scalar(row, &mut ctx).unwrap()).collect::<Vec<_>>()));
            }
            Progress::Reads(reads) => for read in reads.into_iter().rev() {
                let span = read.span();
                let start = span.offset as usize;
                let bytes = &files[span.object as usize].1.as_ref()[start..start + span.len as usize];
                read.complete(0, Ok(ByteBuffer::copy_from(bytes)));
            },
            Progress::Continue => {}
            Progress::Idle => panic!("no outstanding reads"),
            Progress::Done => return (out, RowSet::union_all(places)),
        }
    }
}

/// `key` names a column of integers. Its smallest values pass.
pub fn check(plan: impl Fn() -> Arc<Plan>, files: &[(Object, impl AsRef<[u8]>)], session: &VortexSession, key: &str, fields: &[usize]) {
    let ordinal = plan().dtype().as_struct_fields().find(key).unwrap();
    let (keys, places) = run(Engine::Owner, plan(), files, session, &[ordinal], None, None);
    let mut keys: Vec<i64> = keys.iter().filter_map(|row| row[0].as_primitive().as_()).collect();
    keys.sort_unstable();
    let last = *keys.last().expect("a key");
    let at = |share: usize| keys[(keys.len() * share).div_ceil(1000).min(keys.len() - 1)];
    // Each thousandth address, and all but these.
    let end = places.bounds().unwrap().end;
    let few = places.intersect(&RowSet::from_ranges((0..end.min(1 << 20)).step_by(1000).map(|i| i..i + 1).collect::<Vec<_>>()));
    let sets = [None, Some(RowSet::empty()), Some(places.difference(&few)), Some(few)];
    let mut kept = vec![];
    for bound in [None, Some(keys[0]), Some(at(1)), Some(at(500)), Some(at(999)), Some(last + 1)] {
        for (i, rows) in sets.iter().enumerate() {
            let [older, cursor] = [Engine::Owner, Engine::Cursor]
                .map(|engine| run(engine, plan(), files, session, fields, bound.map(|b| (key, b)), rows.clone()));
            assert!(older == cursor, "{key} < {bound:?}, selection {i}: {} rows, {} on the cursor", older.0.len(), cursor.0.len());
            if i == 0 { kept.push(cursor.0.len()) }
        }
    }
    println!("{key}: kept {kept:?} of {}", keys.len());
    assert!(kept[1] == 0 && kept[5] == keys.len());
}

/// A file that its plan calls by number.
pub fn file<T: AsRef<[u8]>>(bytes: T) -> [(Object, T); 1] {
    [(Object { name: b"file".to_vec(), revision: vec![] }, bytes)]
}
