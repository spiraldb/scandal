//! What a list in a page reads.
use super::*;
use super::device::tests::{Ask,ints,table};
use crate::plan::Plan;
use crate::scan::{Engine as Kind,Wanted};
use scandal::plan::Emit;
use vortex_array::dtype::{DType,Nullability::NonNullable};
use vortex_expr::{Expression,and,col,gt,lit,lt,pack};
use vortex_functions::expr::list_length;

/// Lists of 0, 3, 2, 3, 0 and 4 elements. Their offsets are in two pages from byte 0 and the elements,
/// which count up from 0, in three pages of 4 from byte 100. The column b counts the rows.
fn plan() -> Arc<Plan> {
    let lists = DType::List(Arc::new(DType::from(vortex_array::dtype::PType::I64)),NonNullable);
    let lists = ColumnPlan::list(lists,ints([0,0,3,5,8,8,12],&[3,7],0),ints(0..12,&[4,8,12],100),None).unwrap();
    table(vec![Arc::new(lists),ints(0..6,&[6],200)])
}

fn run(engine:Kind,workers:usize,emit:Expression,filter:Option<Expression>,wanted:Wanted,late:Option<u64>) -> (Vec<Vec<Option<i64>>>,Vec<u64>) {
    let plan = plan();
    let emit = Emit::Project(pack([("v",emit)],NonNullable).bind(plan.dtype()).unwrap());
    Ask { engine,workers,plan,filter,rows:None,wanted,emit:Some(emit) }.reads(late).unwrap()
}

#[test]
fn a_list_reads_its_offsets_and_then_the_elements_of_the_selected_rows() {
    for workers in [1,3] {
        let run = |emit,filter|run(Kind::Cursor,workers,emit,filter,Wanted::All,None);
        let some = |v:&[i64]|v.iter().copied().map(Some).collect::<Vec<_>>();
        // Both pages of rows need the elements 4 to 7.
        let (rows,reads) = run(col("a"),None);
        assert_eq!(rows,[&[0][..],&[3,0,1,2],&[2,3,4],&[3,5,6,7],&[0],&[4,8,9,10,11]].map(some));
        assert_eq!(reads,[0,6,100,108,116],"{workers}");
        // Nor the first page of offsets.
        let (rows,reads) = run(col("a"),Some(and(gt(col("b"),lit(2i64)),lt(col("b"),lit(5i64)))));
        assert_eq!(rows,[&[3,5,6,7][..],&[0]].map(some));
        assert_eq!(reads,[6,108,200],"{workers}");
        // A length needs no element.
        let (rows,reads) = run(list_length(col("a")),Some(gt(list_length(col("a")),lit(2u64))));
        assert_eq!(rows,[&[3][..],&[3],&[4]].map(some));
        assert_eq!(reads,[0,6],"{workers}");
    }
}

#[test]
fn neighbours_share_the_elements_between_them() {
    // The first page of offsets comes when the second page of rows is done.
    let (rows,reads) = run(Kind::Cursor,1,col("a"),None,Wanted::All,Some(0));
    assert_eq!((rows.len(),reads),(6,vec![0,6,100,108,116]));
}
