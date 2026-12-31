use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use vortex_array::arrays::VarBinViewArray;
use vortex_expr::pack;

#[derive(Clone, Debug)]
struct AsciiLowerEqOpts {
    needle_lower: String,
    eval_calls: Arc<AtomicUsize>,
    eval_rows: Arc<AtomicUsize>,
}

impl PartialEq for AsciiLowerEqOpts {
    fn eq(&self, other: &Self) -> bool {
        self.needle_lower == other.needle_lower
    }
}
impl Eq for AsciiLowerEqOpts {}
impl std::hash::Hash for AsciiLowerEqOpts {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.needle_lower.hash(state);
    }
}
impl std::fmt::Display for AsciiLowerEqOpts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "needle={}", self.needle_lower)
    }
}

#[derive(Clone, Debug)]
struct ClickHouseAsciiLowerEq;

impl ClickHouseAsciiLowerEq {
    fn new_opts(needle: &str) -> (AsciiLowerEqOpts, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let rows = Arc::new(AtomicUsize::new(0));
        (
            AsciiLowerEqOpts {
                needle_lower: needle.to_ascii_lowercase(),
                eval_calls: Arc::clone(&calls),
                eval_rows: Arc::clone(&rows),
            },
            calls,
            rows,
        )
    }
}

impl ScalarFnVTable for ClickHouseAsciiLowerEq {
    type Options = AsciiLowerEqOpts;

    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("clickhouse.ascii_lower_eq");
        *ID
    }

    fn arity(&self, _options: &Self::Options) -> Arity {
        Arity::Exact(1)
    }

    fn child_name(&self, _options: &Self::Options, _child_idx: usize) -> ChildName {
        ChildName::from("input")
    }

    fn return_dtype(&self, _options: &Self::Options, arg_dtypes: &[DType]) -> VortexResult<DType> {
        Ok(DType::Bool(arg_dtypes[0].nullability()))
    }

    fn supports(
        &self,
        _supports: SupportsFn<'_>,
        _options: &Self::Options,
        args: &[DType],
    ) -> bool {
        matches!(args, [DType::Utf8(_)])
    }

    fn execute(
        &self,
        options: &Self::Options,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let input = args.get(0)?;
        let len = args.row_count();
        options.eval_calls.fetch_add(1, Ordering::Relaxed);
        options.eval_rows.fetch_add(len, Ordering::Relaxed);

        let valid_mask = input.validity()?.execute_mask(len, ctx)?;
        let vbv = input.clone().execute::<VarBinViewArray>(ctx)?;
        let mut bits = BitBufferMut::with_capacity(len);
        for idx in 0..len {
            if valid_mask.value(idx) {
                let raw = vbv.bytes_at(idx);
                bits.append(
                    raw.as_slice()
                        .eq_ignore_ascii_case(options.needle_lower.as_bytes()),
                );
            } else {
                bits.append(false);
            }
        }
        Ok(BoolArray::new(bits.freeze(), input.validity()?).into_array())
    }

    fn execute_step(
        &self,
        options: &Self::Options,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ScalarFnExecutionResult> {
        require_input!(args, 0 => AnyColumnar);
        self.execute(options, args, ctx)
            .map(ScalarFnExecutionResult::done)
    }

    fn is_strict(&self, _options: &Self::Options) -> bool {
        true
    }

    fn is_infallible(&self, _options: &Self::Options) -> bool {
        true
    }
}

#[test]
fn clickhouse_ascii_lower_eq_pushes_to_dict_values_and_executes_in_emit_project() -> VortexResult<()>
{
    let values = VarBinViewArray::from_iter(
        [Some("Alpha"), Some("BeTa"), Some("GAMMA"), None],
        DType::Utf8(Nullability::Nullable),
    )
    .into_array();
    let codes = PrimitiveArray::from_iter((0..1024u32).map(|i| i % 4)).into_array();
    let dict = DictArray::try_new(codes, values)?.into_array();
    let table = group(vec![ColumnPlan::resident(dict), ints(0..1024)]);
    let (opts, _, evaluated) = ClickHouseAsciiLowerEq::new_opts("beta");
    let predicate = ClickHouseAsciiLowerEq.new_expr(opts, [col("a")]);
    let (opts, _, _) = ClickHouseAsciiLowerEq::new_opts("alpha");
    let project = pack(
        [
            (
                "is_alpha",
                ClickHouseAsciiLowerEq.new_expr(opts, [col("a")]),
            ),
            ("id", col("b")),
        ],
        Nullability::NonNullable,
    )
    .bind(table.dtype())?;
    let (rows, _) = run(table, Emit::Project(project), Some(predicate), Wanted::All);
    assert_eq!(rows.len(), 256);
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(row[0].as_bool().value(), Some(false));
        assert_eq!(row[1], Scalar::from(4 * i as i64 + 1));
    }
    assert!(evaluated.load(Ordering::Relaxed) < 1024);
    Ok(())
}

#[test]
fn grouped_key_shares_dictionary_values_across_batches() -> VortexResult<()> {
    let values = ColumnPlan::resident(
        VarBinViewArray::from_iter_str(["Alpha", "beta", "ALPHA"]).into_array(),
    );
    let codes =
        ColumnPlan::resident(PrimitiveArray::from_iter((0..12u32).map(|i| i % 3)).into_array());
    let codes = Arc::new(ColumnPlan::concat(codes.dtype().clone(), vec![codes; 8])?);
    let plan = group(vec![Arc::new(ColumnPlan::dict(codes, values)?)]);
    let (opts, _, evaluated) = ClickHouseAsciiLowerEq::new_opts("alpha");
    let key = ClickHouseAsciiLowerEq
        .new_expr(opts, [col("a")])
        .bind(plan.dtype())?;
    let query = Query {
        rows: None,
        filter: None,
        emit: Emit::grouped_aggregate(vec![key], vec![scandal::plan::AggRequest::row_count()])?,
        ordered: false,
        wanted: Wanted::All,
    };
    let out = image::scan(
        plan,
        query,
        &SESSION,
        image::Setup {
            batch: 12,
            ..Default::default()
        },
        |_, _| unreachable!(),
    )?;
    assert!(out.batches.len() > 1);
    let mut totals = [0u64; 2];
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    for batch in out.batches {
        let array = batch.array.execute::<StructArray>(&mut ctx)?;
        for i in 0..array.len() {
            let key = array.unmasked_field(0).execute_scalar(i, &mut ctx)?;
            let count = array.unmasked_field(1).execute_scalar(i, &mut ctx)?;
            totals[usize::from(key.as_bool().value().unwrap())] +=
                count.as_primitive().as_opt::<u64>().flatten().unwrap();
        }
    }
    assert_eq!(totals, [32, 64]);
    assert_eq!(evaluated.load(Ordering::Relaxed), 3);
    Ok(())
}
