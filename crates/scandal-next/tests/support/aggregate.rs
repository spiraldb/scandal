//! Merge each emitted state as a host would, including across file boundaries.
use std::sync::Arc;

use scandal::kernel::RowSet;
use scandal::plan::{AggRequest, Emit};
use scandal_next::plan::{Object, Plan};
use scandal_next::scan::{Config, Progress, Query, Scan, Stats, Wanted};
use vortex_array::VortexSessionExecute;
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::scalar::Scalar;
use vortex_buffer::ByteBuffer;
use vortex_expr::Expression;
use vortex_session::VortexSession;

pub fn reduce(
    plan: Arc<Plan>,
    session: &VortexSession,
    files: &[impl AsRef<[u8]>],
    requests: Vec<AggRequest>,
    rows: Option<RowSet>,
    filter: Option<Expression>,
) -> (Vec<Scalar>, Stats) {
    let mut states: Vec<_> = requests
        .iter()
        .map(|req| req.func().accumulator(&req.input_dtype()).unwrap())
        .collect();
    let filter = filter.map(|f| f.bind(plan.dtype()).unwrap());
    let query = Query {
        rows,
        filter,
        emit: Emit::scalar_aggregate(requests),
        ordered: true,
        wanted: Wanted::All,
    };
    let objects = (0..files.len())
        .map(|i| Object {
            name: i.to_le_bytes().to_vec(),
            revision: vec![],
        })
        .collect();
    let scan = Scan::open(
        plan,
        query,
        Config {
            objects,
            ..Config::new(session.clone())
        },
    )
    .unwrap();
    let mut worker = scan.worker();
    let mut ctx = session.create_execution_ctx();
    loop {
        match worker.step(|| 0, 3).unwrap() {
            Progress::Output(batch) => {
                assert!(batch.rows.is_empty());
                let array = batch.array.execute::<StructArray>(&mut ctx).unwrap();
                for (i, state) in states.iter_mut().enumerate() {
                    state
                        .combine_partials(
                            &array.unmasked_field(i).execute_scalar(0, &mut ctx).unwrap(),
                        )
                        .unwrap();
                }
            }
            Progress::Reads(reads) => {
                for read in reads.into_iter().rev() {
                    let span = read.span();
                    let file = files[span.object as usize].as_ref();
                    let start = span.offset as usize;
                    read.complete(
                        0,
                        Ok(ByteBuffer::copy_from(
                            &file[start..start + span.len as usize],
                        )),
                    );
                }
            }
            Progress::Continue => {}
            Progress::Idle => panic!("no outstanding reads"),
            Progress::Done => {
                return (
                    states.iter_mut().map(|s| s.finish().unwrap()).collect(),
                    scan.stats(),
                );
            }
        }
    }
}
