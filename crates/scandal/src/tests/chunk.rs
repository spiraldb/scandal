use super::*;
#[test]
fn a_chunk_that_describes_itself() {
    struct Slice;
    impl Codec for Slice {
        type Inputs = Cell<Vec<i64>>;
        type Opened = Vec<i64>;
        fn dtype(&self) -> DType {
            int()
        }
        fn open(&self, part: u32, values: Arc<Vec<i64>>) -> VortexResult<Opening<Self>> {
            let from = part as usize * 100;
            Ok(Step::Ready(values[from..from + 100].to_vec(), 800))
        }
        fn decode(
            &self,
            run: Run<'_, Self::Opened>,
            ctx: &mut ExecutionCtx,
        ) -> VortexResult<ArrayRef> {
            Plain::default().decode(run, ctx)
        }
    }
    let chunk = |start: u64| {
        let bytes = Cell::read(span(2, start, 1000), |bytes| {
            let values: Vec<i64> = bytes
                .as_chunks::<8>()
                .0
                .iter()
                .map(|v| i64::from_le_bytes(*v))
                .collect();
            Ok(Step::Ready(values, 8000))
        });
        let again = bytes.clone();
        Plan::unopened(
            1000,
            int(),
            Cell::read(bytes, move |_| {
                let codec = Arc::new(Slice);
                let page = |part| codec.leaf(part, again.clone());
                Ok(Step::Ready(
                    Arc::new(concat(
                        (0..10).map(|part| Plan::leaf(100, page(part))).collect(),
                    )),
                    8,
                ))
            }),
        )
    };
    let codec = plain();
    let group = |start| {
        structure(vec![
            leaf(&codec, 0, start, 1000),
            leaf(&codec, 1, start, 1000),
            chunk(start),
        ])
    };
    let plan = concat((0..20).map(|g| group(g * 1000)).collect());
    // Nothing survives the filter.
    let (rows, reads) = traced(&open(
        plan,
        Setup {
            filter: Some(lt(col("a"), -1)),
            projection: vec![2],
            ..Default::default()
        },
    ));
    assert!(rows.is_empty());
    let read: u32 = reads
        .iter()
        .filter(|span| span.object == 2)
        .map(|span| span.len)
        .sum();
    assert_eq!(
        read, 0,
        "bytes of an output column read before its filter ran"
    );
}

pub fn traced(scan: &Rig) -> (Vec<Vec<i64>>, Vec<Span>) {
    let reads = RefCell::new(vec![]);
    let rows = drain(scan, |read| {
        reads.borrow_mut().push(read.span());
        false
    })
    .unwrap();
    (rows, reads.into_inner())
}
