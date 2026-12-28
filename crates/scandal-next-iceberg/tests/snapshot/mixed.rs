//! Real footers, manifests, and delete files. Object names have no extensions.
use std::sync::Arc;

use arrow_schema::{DataType, Field};
use scandal::plan::{AggRequest, FieldOrdinal, IntegerSum, SumWidth};
use scandal_next::fields::Path;
use scandal_next::plan::{Children, ColumnPlan, FloatOrder, Plan, Span};
use scandal_next::scan::{OrderKey, Query, TopN, Wanted};
use scandal_next_vortex as _;
use serde_json::json;
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::{IntoArray, VortexSessionExecute};
use vortex_arrow::ArrowSessionExt;
use vortex_buffer::{ByteBuffer, ByteBufferMut};
use vortex_error::VortexResult;
use vortex_expr::{col, gt, lit, lt};
use vortex_file::WriteOptionsSessionExt;
use vortex_io::runtime::single::block_on;
use vortex_io::session::{RuntimeSession, RuntimeSessionExt};
use vortex_session::VortexSession;

use super::{Row, Table, image, new_scan_session, object, rows, run_plan};

fn session() -> VortexSession {
    let session = new_scan_session().with::<RuntimeSession>();
    vortex_layout::initialize(&session);
    vortex_file::register_default_encodings(&session);
    session
}

fn fixture(session: &VortexSession, mixed: bool) -> VortexResult<Table> {
    let mut table = Table::default();
    table.data(
        &[(7, Some(1), 11, 2), (9, None, 20, 2)],
        1,
        false,
        false,
        true,
    );
    let values = [3i32, 6, 12];
    let id = table.data(
        &values.map(|x| (i64::from(x), None, 13, 4)),
        2,
        true,
        true,
        false,
    );
    if mixed {
        let array =
            StructArray::from_fields(&[("old", PrimitiveArray::from_iter(values).into_array())])?;
        let bytes = block_on(|handle| async {
            let session = session.clone().with_handle(handle);
            let mut bytes = ByteBufferMut::empty();
            session
                .write_options()
                .disable_editions()
                .write(&mut bytes, array.into_array().to_array_stream())
                .await?;
            Ok::<_, vortex_error::VortexError>(bytes.freeze())
        })?;
        table.objects[id] = bytes.to_vec();
        table.data[id]["data_file"]["file_format"] = json!("VoRtEx");
        table.data[id]["data_file"]["file_size_in_bytes"] = json!(bytes.len());
    }
    table.positions(2, Some(0), &[(0, 1)]);
    table.positions(4, Some(id), &[(id, 1)]);
    Ok(table)
}

#[test]
fn formats_with_renames_defaults_partitions_and_positions() -> VortexResult<()> {
    let session = session();
    let mixed = fixture(&session, true)?;
    let parquet = fixture(&session, false)?;
    let run = |table: &Table, filter| {
        run_plan(
            table,
            table.plan(&session)?,
            session.clone(),
            filter,
            true,
            false,
            None,
        )
    };
    let expected = run(&parquet, None)?.rows;
    assert_eq!(
        expected,
        [(7, Some(1), 11, 2), (3, None, 13, 4), (12, None, 13, 4)]
    );
    assert_eq!(run(&mixed, None)?.rows, expected);
    for filter in [
        lt(col("part"), lit(3i32)),
        lt(col("x"), lit(5i64)),
        gt(col("z"), lit(12i32)),
    ] {
        let result = run(&mixed, Some(filter.clone()))?;
        assert_eq!(result.rows, run(&parquet, Some(filter))?.rows);
        if result.rows.len() == 1 && result.rows[0].3 == 2 {
            assert!(result.reads[1].is_empty());
        }
    }
    let mut bad = fixture(&session, true)?;
    bad.data[1]["data_file"]["file_format"] = json!("missing-reader");
    assert!(
        bad.plan(&session)
            .unwrap_err()
            .to_string()
            .contains("missing-reader")
    );
    Ok(())
}

// A host already has one row and supplies the last row through its own
// byte service. Both the service and the Iceberg plan use local object 0.
fn extra(dtype: &vortex_array::dtype::DType, bytes: bool) -> VortexResult<Arc<Plan>> {
    let x = if bytes {
        ColumnPlan::array(
            1,
            dtype.as_struct_fields().field_by_index(0).unwrap(),
            Span {
                object: 0,
                offset: 0,
                len: 8,
            },
            |b| {
                Ok(PrimitiveArray::from_iter([i64::from_le_bytes(
                    b.as_slice().try_into().unwrap(),
                )])
                .into_array())
            },
        )
    } else {
        ColumnPlan::constant(1, 10i64.into())
    };
    let fields = Children::resident(vec![
        Arc::new(x),
        Arc::new(ColumnPlan::constant(
            1,
            vortex_array::scalar::Scalar::null(dtype.as_struct_fields().field_by_index(1).unwrap()),
        )),
        Arc::new(ColumnPlan::constant(1, 13i32.into())),
        Arc::new(ColumnPlan::constant(1, 5i32.into())),
    ]);
    let plan = Plan::group(1, dtype.clone(), fields)?;
    Ok(Arc::new(if bytes {
        plan.with_objects([(0, object(4))])?
    } else {
        plan
    }))
}

#[test]
fn one_scan_over_snapshot_memory_and_host_bytes() -> VortexResult<()> {
    let session = session();
    let mut table = fixture(&session, true)?;
    let snapshot = table.plan(&session)?;
    let dtype = snapshot.dtype().clone();
    table.objects.push(15i64.to_le_bytes().to_vec());
    let parts = vec![snapshot, extra(&dtype, false)?, extra(&dtype, true)?];
    let combined = Arc::new(Plan::concat(dtype.clone(), parts.clone())?);
    let schema = session.arrow().to_arrow_schema(&dtype)?;
    let target = Field::new("", DataType::Struct(schema.fields().clone()), false);
    let filter = gt(col("x"), lit(4i64));
    let read = |plan, wanted| -> VortexResult<Vec<Row>> {
        let query = Query {
            rows: None,
            filter: Some(filter.bind(&dtype)?),
            emit: Path::project(&dtype, (0..4).map(|i| FieldOrdinal(i).into()).collect())?,
            ordered: true,
            wanted,
        };
        let out = image::scan(
            plan,
            query,
            &session,
            image::Setup {
                workers: 2,
                ..Default::default()
            },
            |o, range| {
                let id = std::str::from_utf8(&o.name)
                    .unwrap()
                    .parse::<usize>()
                    .unwrap();
                Ok(ByteBuffer::copy_from(
                    &table.objects[id][range.start as usize..range.end as usize],
                ))
            },
        )?;
        let mut ctx = session.create_execution_ctx();
        let mut result = vec![];
        for b in out.batches {
            rows(b.array, &target, &mut ctx, &mut result)?;
        }
        Ok(result)
    };
    let mut union = Vec::new();
    for part in parts {
        union.extend(read(part, Wanted::All)?);
    }
    assert_eq!(
        union.iter().map(|r| r.0).collect::<Vec<_>>(),
        [7, 12, 10, 15]
    );
    assert_eq!(read(combined.clone(), Wanted::All)?, union);
    assert_eq!(read(combined.clone(), Wanted::First(3))?, union[..3]);
    let top = Wanted::TopN(TopN {
        keys: vec![OrderKey {
            expr: col("x").bind(&dtype)?,
            descending: true,
            nulls_first: false,
        }],
        limit: 2,
        offset: 0,
        complete: true,
        float_order: FloatOrder::TotalOrder,
    });
    union.sort_by_key(|r| std::cmp::Reverse(r.0));
    // The host orders the winners returned by TopN.
    let mut winners = read(combined.clone(), top)?;
    winners.sort_by_key(|r| std::cmp::Reverse(r.0));
    assert_eq!(winners, union[..2]);
    let sum = AggRequest::top_field(&dtype, FieldOrdinal(0), IntegerSum.bind(SumWidth::Wide))?;
    let (out, _) = image::reduce(
        combined,
        &session,
        &table.objects,
        object,
        vec![sum],
        Some(filter),
    );
    assert_eq!(
        IntegerSum::wide_value(&out[0])?,
        Some(union.iter().map(|r| i128::from(r.0)).sum())
    );
    Ok(())
}

#[test]
fn current_names_require_an_unambiguous_history() -> VortexResult<()> {
    let session = session();
    let mut table = fixture(&session, true)?;
    let mut meta: serde_json::Value = serde_json::from_slice(super::common::TABLE).unwrap();
    meta["properties"] = json!({});
    // The legacy physical name "old" cannot be guessed from the new name x.
    let run = |meta| {
        let plan = table.with_metadata(&session, 10, meta)?;
        run_plan(&table, plan, session.clone(), None, true, false, None)
    };
    assert!(run(meta.clone()).unwrap_err().to_string().contains("old"));
    meta["schemas"][0]["fields"][0]["name"] = json!("old");
    let result = run(meta.clone())?;
    assert_eq!(
        result.rows.iter().map(|r| r.0).collect::<Vec<_>>(),
        [7, 3, 12]
    );
    meta["schemas"]
        .as_array_mut()
        .unwrap()
        .push(json!({"schema-id":0,"fields":[
            {"id":99,"name":"old","type":"long","required":true}
        ]}));
    assert!(run(meta.clone()).unwrap_err().to_string().contains("old"));
    // Embedded IDs take precedence, even when the physical name has been reused.
    table = fixture(&session, false)?;
    table.data.truncate(1);
    table.deletes.clear();
    let plan = table.with_metadata(&session, 10, meta)?;
    let result = run_plan(&table, plan, session, None, true, false, None)?;
    assert_eq!(result.rows.iter().map(|r| r.0).collect::<Vec<_>>(), [7, 9]);
    Ok(())
}

#[path = "../../../scandal-next-tablet/tests/fixture/mod.rs"]
mod tablet;

#[test]
fn embedded_and_table_deletes_share_physical_positions() -> VortexResult<()> {
    let session = session();
    let mut table = Table::default();
    let values = [1, 2, 3, 4];
    table.data(&values.map(|id| (id, None, 13, 2)), 4, false, true, false);
    let rows = values.map(|id| tablet::Row {
        id,
        city: None,
        price: 0.,
        tags: vec![],
    });
    let bytes = tablet::write(&[rows.into()], &[Some(vec![false, true, false, false])]);
    table.data[0]["data_file"]["file_format"] = json!("tablet");
    table.data[0]["data_file"]["file_size_in_bytes"] = json!(bytes.len());
    table.objects[0] = bytes;
    let mut meta: serde_json::Value = serde_json::from_slice(super::common::TABLE).unwrap();
    meta["properties"]["schema.name-mapping.default"] = json!(
        json!([
            {"field-id":1, "names":["id"]}, {"names":["city","price","tags"]}
        ])
        .to_string()
    );
    for expected in [vec![1, 3, 4], vec![1, 4]] {
        let plan = table.with_metadata(&session, 10, meta.clone())?;
        let result = run_plan(
            &table,
            plan.clone(),
            session.clone(),
            None,
            true,
            false,
            None,
        )?;
        assert_eq!(
            result.rows.iter().map(|r| r.0).collect::<Vec<_>>(),
            expected
        );
        let (states, _) = image::reduce(
            plan,
            &session,
            &table.objects,
            object,
            vec![AggRequest::row_count()],
            None,
        );
        assert_eq!(states, vec![(expected.len() as u64).into()]);
        if table.deletes.is_empty() {
            table.vector(0, 2, &[1, 2]);
        }
    }
    Ok(())
}
