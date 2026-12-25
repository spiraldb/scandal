use super::*;
use vortex_array::arrays::DictArray;

struct Codes;
impl Codec for Codes {
    type Inputs = Cell<ArrayRef>;
    type Opened = Arc<ArrayRef>;
    fn dtype(&self) -> DType { int() }
    fn open(&self, _: u32, values: Arc<ArrayRef>) -> VortexResult<Opening<Self>> {
        Ok(Step::Ready(values, 0))
    }
    fn decode(&self, run: Run<'_, Self::Opened>, _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let piece = run.iter().next().unwrap();
        let codes = PrimitiveArray::from_iter(0..piece.mask.len() as u32).into_array();
        Ok(DictArray::try_new(codes, piece.opened.as_ref().clone())?.into_array())
    }
}

#[test]
fn only_the_chosen_form_runs_even_in_a_mixed_column() {
    let plain = Arc::new(Plain::default());
    for (filter, resident, coded) in [(false, false, false), (true, false, true), (false, true, true)] {
        let values = || PrimitiveArray::from_iter(0..4i64).into_array();
        let dict = if resident { Cell::ready(values()) } else {
            Cell::read(span(0, 100, 4), move |_| Ok(Step::Ready(values(), 32)))
        };
        let first = ColumnPlan::forms(4, plain.leaf(0, span(0, 0, 4)), Arc::new(Codes).leaf(0, dict)).unwrap();
        let last = ColumnPlan::leaf(4, plain.leaf(1, span(0, 4, 4)));
        let plan = structure(vec![concat(vec![first, last])]);
        let setup = Setup { projection: vec![0], filter: filter.then(|| lt(col("a"), 6)), ..Setup::default() };
        let scan = open(plan, setup);
        let result = drain(&scan, |read| {
            let at = read.span().offset;
            if coded { at == 0 } else { at >= 800 }
        }).unwrap();
        same(result, (0..if filter { 6 } else { 8 }).map(|i| vec![i]).collect());
        assert_eq!(scan.stats().bytes_read, if resident { 32 } else { 64 });
    }
}

#[test]
fn filter_uses_ready_plain_values_before_fetching_a_dictionary() {
    let values = || PrimitiveArray::from_iter(0..4i64).into_array();
    let dictionary = Cell::read(span(0, 0, 4), move |_| Ok(Step::Ready(values(), 32)));
    let plain = ColumnPlan::array(4, int(), Cell::ready(values()), |a| Ok(a.as_ref().clone()));
    let Shape::Leaf(plain, _) = plain.shape() else { panic!() };
    let field = ColumnPlan::forms(4, plain.clone(), Arc::new(Codes).leaf(0, dictionary)).unwrap();
    let scan = open(structure(vec![field]), Setup {
        projection: vec![0], filter: Some(lt(col("a"), 3)), ..Setup::default()
    });
    same(run(&scan), vec![vec![0], vec![1], vec![2]]);
    assert_eq!(scan.stats().bytes_read, 0);
}

#[test]
fn unused_dictionary_entries_do_not_force_a_read() {
    let values = PrimitiveArray::from_iter(0..100i64).into_array();
    let plain = Arc::new(Plain::default()).leaf(0, span(0, 0, 4));
    let codes = Arc::new(Codes).leaf(0, Cell::ready(values));
    let field = ColumnPlan::forms(4, plain, codes).unwrap();
    let scan = open(structure(vec![field]), Setup { projection: vec![0], ..Setup::default() });
    same(run(&scan), vec![vec![0], vec![1], vec![2], vec![3]]);
    assert_eq!(scan.stats().bytes_read, 0);
}
