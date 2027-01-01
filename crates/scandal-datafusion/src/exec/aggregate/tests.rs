use super::{AggregateEmit, DataType, ScandalAggExpr};
use datafusion::common::Result;
use scandal::plan::{AggRequest, FieldOrdinal};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_expr::col;

#[test]
fn float_reassociation_survives_grouped_sum_and_avg_lowering() -> Result<()> {
    let scope = DType::struct_(
        [
            ("x", DType::Primitive(PType::F64, Nullability::Nullable)),
            ("k", DType::Primitive(PType::I32, Nullability::NonNullable)),
        ],
        Nullability::NonNullable,
    );
    let measures = [
        ScandalAggExpr::Sum {
            col: FieldOrdinal(0),
            data_type: DataType::Float64,
        },
        ScandalAggExpr::AvgPartial {
            expr: col("x"),
            non_null: false,
            sum_data_type: DataType::Float64,
        },
        ScandalAggExpr::AvgSingle {
            expr: col("k"),
            non_null: true,
        },
    ];
    for keys in [vec![], vec![col("k")]] {
        let emit = AggregateEmit::bind(&scope, &measures, &keys)?;
        let flags: Vec<_> = emit
            .aggregates()
            .iter()
            .map(AggRequest::allows_float_reassociation)
            .collect();
        assert_eq!(flags, [true, false, true, false, true]);
    }
    Ok(())
}
