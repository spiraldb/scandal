//! Execute the same physical snapshot with the serial frontier.
use std::sync::Arc;
use scandal::plan::{AggRequest, Emit};
use scandal_next::lattice::{Bytes, Lattice, Object, Serial};
use scandal_next::plan::Plan;
use scandal_next::scan::{Query, Wanted};
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_buffer::ByteBuffer;
use vortex_expr::Expression;
use vortex_session::VortexSession;

pub fn reduce(plan: Arc<Plan>, session: &VortexSession, files: &[impl AsRef<[u8]>],
              name: impl Fn(usize) -> Vec<u8>, requests: Vec<AggRequest>, filter: Option<Expression>) -> (Vec<Scalar>, Vec<usize>) {
    let mut states: Vec<_> = requests.iter().map(|r| r.func().accumulator(&r.input_dtype()).unwrap()).collect();
    let filter = filter.map(|f| f.bind(plan.dtype()).unwrap());
    let query = Query { rows: None, filter, emit: Emit::scalar_aggregate(requests), ordered: true, wanted: Wanted::All };
    let mut l = Lattice::new(b"snapshot", plan, query, session.clone()).unwrap();
    l.sources = (0..files.len()).map(|i| Object { name: name(i), revision: vec![] }).collect();
    let mut reads = vec![0; files.len()];
    let out = Serial { clock: &|| 0, pick: Some(&mut |n| n-1), fetch: &mut |name, span| {
        let i = l.sources.iter().position(|o| o.name == name.object && o.revision == name.revision)
            .expect("object outside the test snapshot");
        reads[i] += 1;
        Ok(Bytes(ByteBuffer::copy_from(&files[i].as_ref()[span.bytes.start as usize..span.bytes.end as usize])))
    }}.run(&l).unwrap();
    let mut ctx = ExecutionCtx::new(session.clone());
    for batch in out.batches {
        let batch = batch.unwrap();
        let array = batch.value.downcast_ref::<ArrayRef>().unwrap().clone().execute::<StructArray>(&mut ctx).unwrap();
        for (i, state) in states.iter_mut().enumerate() {
            state.combine_partials(&array.unmasked_field(i).execute_scalar(0,&mut ctx).unwrap()).unwrap();
        }
    }
    (states.iter_mut().map(|s| s.finish().unwrap()).collect(), reads)
}
