//! Bloom filter probe tests.
use std::sync::Arc;

use parquet::basic::Type as PhysicalType;
use parquet::bloom_filter::Sbbf;
use parquet::schema::types::{ColumnDescriptor, ColumnPath, Type as SchemaType};
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_err};
use vortex_functions::list_contains::{InList, ListContains};

use scandal_next::condition::MembershipClause;
use scandal_next::plan::FloatOrder;
use vortex_array::scalar_fn::builtin::operators::CompareMode as ScalarCompareMode;
use vortex_expr::{ScalarFnExprExt, col, lit};

use super::ParquetBloom;
use crate::metadata::pq_err;

#[test]
fn list_contains_signed_zero_respects_compare_mode_float_order() -> VortexResult<()> {
    let mut sbbf = Sbbf::new_with_ndv_fpp(16, 0.01).map_err(pq_err)?;
    sbbf.insert(&(-0.0_f64));

    let prim_ty = SchemaType::primitive_type_builder("x", PhysicalType::DOUBLE)
        .build()
        .map_err(pq_err)?;
    let col_descr = ColumnDescriptor::new(Arc::new(prim_ty), 0, 0, ColumnPath::from("x"));

    let st_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["x"]),
            vec![DType::Primitive(PType::F64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let list_sc = Scalar::list(
        Arc::new(DType::Primitive(PType::F64, Nullability::NonNullable)),
        vec![Scalar::from(0.0_f64)],
        Nullability::NonNullable,
    );

    for (fo, expect_hit) in [
        (FloatOrder::Ieee754, true),
        (FloatOrder::ZerosEqual, true),
        (FloatOrder::Canonical, true),
        (FloatOrder::TotalOrder, false),
    ] {
        let mode = ScalarCompareMode::new(fo);
        let lc_expr = ListContains
            .new_expr(mode, [lit(list_sc.clone()), col("x")])
            .bind(&st_dt)?;
        let il_expr = InList
            .new_expr(mode, [col("x"), lit(list_sc.clone())])
            .bind(&st_dt)?;

        for expr in [&lc_expr, &il_expr] {
            let clause = MembershipClause::extract_all(expr)
                .pop()
                .ok_or_else(|| vortex_err!("missing membership clause"))?;
            assert_eq!(clause.float_order, fo);
            let res = ParquetBloom::probe_scalar(
                &sbbf,
                &col_descr,
                &clause.literals[0],
                clause.float_order,
            );
            assert_eq!(
                res,
                Some(expect_hit),
                "FloatOrder {fo:?} mismatch on -0.0 vs +0.0"
            );
        }
    }
    Ok(())
}

mod unsupported;
