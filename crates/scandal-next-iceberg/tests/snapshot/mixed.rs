//! Real footers, manifests, and delete files. Object names have no extensions.
use scandal_next::gather::Gather;
use scandal_next::kernel::RowSet;
use scandal_next::scan::Config;
use std::sync::Arc;
use std::task::Poll;

use arrow_array::{
    Array, Int32Array, Int64Array, RecordBatch, StringArray, StructArray as ArrowStruct,
};
use arrow_ipc::writer::FileWriter;
use arrow_schema::{DataType, Field, Schema};
use scandal_next::fields::Path;
use scandal_next::plan::{AggRequest, FieldOrdinal, IntegerSum, SumWidth};
use scandal_next::plan::{Children, ColumnPlan, FloatOrder, Plan, Span};
use scandal_next::scan::{OrderKey, Query, TopN, Wanted};
use serde_json::json;
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::{IntoArray, VortexSessionExecute};
use vortex_arrow::{ArrowSessionExt, ExecuteArrowExt};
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

    // The entire IPC file fits in the suffix. Its record headers and
    // projected values should need no further reads after the first one.
    let mut ipc = fixture(&session, false)?;
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("old", DataType::Int32, false)])),
        vec![Arc::new(Int32Array::from(vec![3, 6, 12]))],
    )?;
    let mut bytes = Vec::new();
    {
        let mut writer = FileWriter::try_new(&mut bytes, &batch.schema())?;
        writer.write(&batch)?;
        writer.finish()?;
    }
    ipc.data[1]["data_file"]["file_format"] = json!("arrow");
    ipc.data[1]["data_file"]["file_size_in_bytes"] = json!(bytes.len());
    ipc.objects[1] = bytes;
    // The manifest names the delete reader independently of the data reader.
    let delete = RecordBatch::try_from_iter([
        (
            "file_path",
            Arc::new(StringArray::from(vec!["1"])) as arrow_array::ArrayRef,
        ),
        (
            "pos",
            Arc::new(Int64Array::from(vec![1])) as arrow_array::ArrayRef,
        ),
    ])?;
    let mut bytes = Vec::new();
    {
        let mut writer = FileWriter::try_new(&mut bytes, &delete.schema())?;
        writer.write(&delete)?;
        writer.finish()?;
    }
    let entry = &mut ipc.deletes[1]["data_file"];
    entry["file_format"] = json!("ARROW");
    entry["file_size_in_bytes"] = json!(bytes.len());
    let id = entry["file_path"]
        .as_str()
        .unwrap()
        .parse::<usize>()
        .unwrap();
    ipc.objects[id] = bytes;
    let result = run(&ipc, None)?;
    assert_eq!(result.reads[id].len(), 1);
    assert_eq!(result.rows, expected);
    assert_eq!(result.reads[1].len(), 1);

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
fn nested_snapshots_prune_locally_and_addresses_round_trip() -> VortexResult<()> {
    let session = session();
    let mut table = fixture(&session, true)?;
    let snapshot = table.plan(&session)?;
    let dtype = snapshot.dtype().clone();
    table.objects.push(15i64.to_le_bytes().to_vec());
    let join = |parts| Plan::concat(dtype.clone(), parts).map(Arc::new);
    let dense = join(vec![extra(&dtype, false)?, extra(&dtype, true)?])?;
    let pair = join(vec![snapshot.clone(), snapshot.clone()])?;
    let root = join(vec![dense.clone(), pair, dense])?;
    assert_eq!(root.count(&session).physical, 14);
    let fetch = |o: &scandal_next::plan::Object, span: std::ops::Range<u64>| {
        let id = std::str::from_utf8(&o.name)
            .unwrap()
            .parse::<usize>()
            .unwrap();
        // Neither the Vortex file in partition 4 nor its delete file is needed.
        assert_ne!(id, 1);
        assert_ne!(id, 3);
        Ok(ByteBuffer::copy_from(
            &table.objects[id][span.start as usize..span.end as usize],
        ))
    };
    let read = |filter, selected| {
        let query = Query {
            rows: selected,
            filter,
            emit: Path::project(&dtype, vec![FieldOrdinal(0).into()])?,
            ordered: true,
            wanted: Wanted::All,
        };
        image::scan(root.clone(), query, &session, Default::default(), fetch)
    };
    let out = read(Some(lt(col("part"), lit(3i32)).bind(&dtype)?), None)?;
    let positions: Vec<_> = out.batches.iter().flat_map(|b| b.positions()).collect();
    assert_eq!(positions, [2, 2 + snapshot.rows()]);
    let addresses = vec![1, positions[0], positions[1], root.rows() - 1];
    let selected = RowSet::from_indices(addresses.clone())?;
    let out = read(None, Some(selected))?;
    assert_eq!(
        out.batches
            .iter()
            .flat_map(|b| b.positions())
            .collect::<Vec<_>>(),
        addresses
    );
    let gather = Gather::open(root, vec![0], Config::new(session.clone()))?;
    gather.announce(0, addresses.into())?;
    gather.end();
    let mut ctx = session.create_execution_ctx();
    loop {
        let mut progress = gather.turn()?;
        while let Some(read) = gather.next_read(0) {
            let span = read.span();
            let data = fetch(
                read.object().unwrap(),
                span.offset..span.offset + u64::from(span.len),
            );
            read.complete(0, data);
            progress = true;
        }
        if let Poll::Ready(Some(batch)) = gather.pop()? {
            let array = batch.array.execute_arrow(None, &mut ctx)?;
            let root = array.as_any().downcast_ref::<ArrowStruct>().unwrap();
            let x = root
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .unwrap();
            assert_eq!(x.values(), &[15, 7, 7, 15]);
            return Ok(());
        }
        assert!(progress, "stalled gather");
    }
}

#[test]
fn current_names_require_an_unambiguous_history() -> VortexResult<()> {
    let session = session();
    let mut table = fixture(&session, true)?;
    let mut meta: serde_json::Value = serde_json::from_slice(super::common::TABLE).unwrap();
    meta["properties"] = json!({});
    meta["last-column-id"] = json!(4);
    meta["current-schema-id"] = json!(0);
    meta["snapshots"][0]["schema-id"] = json!(0);
    meta["schemas"][0]["schema-id"] = json!(0);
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
    // Drop the original field and reuse its name. The old rows must never
    // be attached to the new field, even when the old schema was removed.
    let mut next = meta["schemas"][0].clone();
    next["schema-id"] = json!(1);
    next["fields"][0]["id"] = json!(5);
    next["fields"][0]["initial-default"] = json!(999);
    meta["last-column-id"] = json!(5);
    meta["current-schema-id"] = json!(1);
    meta["schemas"].as_array_mut().unwrap().push(next);
    for drop_old in [false, true] {
        let mut bad = meta.clone();
        if drop_old {
            bad["schemas"].as_array_mut().unwrap().remove(0);
        }
        let err = run(bad).unwrap_err().to_string();
        assert!(err.contains("schema.name-mapping.default"), "{err}");
    }
    meta["current-schema-id"] = json!(0);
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
    let bytes = tablet::write(&[rows.into()], &[Some(vec![true, false, false, false])]);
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
    for expected in [vec![2, 3, 4], vec![4]] {
        let plan = table.with_metadata(&session, 10, meta.clone())?;
        // The manifest counts records that the file itself hides.
        let count = plan.count(&session);
        let upper = if table.deletes.is_empty() { 4 } else { 1 };
        assert_eq!((count.lower, count.upper), (0, upper));
        let (states, reads) = image::reduce(
            plan.clone(),
            &session,
            &table.objects,
            object,
            vec![AggRequest::row_count()],
            None,
        );
        assert_eq!(states, vec![(expected.len() as u64).into()]);
        assert!(reads[0] > 0, "embedded mask must be resolved");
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
        let min =
            AggRequest::top_field(plan.dtype(), FieldOrdinal(0), Min.bind(Default::default()))?;
        let (states, _) = image::reduce(
            plan,
            &session,
            &table.objects,
            object,
            vec![AggRequest::row_count(), min],
            None,
        );
        assert_eq!(
            states,
            vec![(expected.len() as u64).into(), expected[0].into()]
        );
        if table.deletes.is_empty() {
            table.vector(0, 2, &[0, 1, 2]);
        }
    }
    Ok(())
}

#[test]
fn added_struct_uses_child_defaults_in_each_group() -> VortexResult<()> {
    let session = session();
    let mut table = Table::default();
    table.data(
        &[(7, None, 13, 2), (8, None, 13, 2)],
        1,
        false,
        false,
        false,
    );
    let mut meta: serde_json::Value = serde_json::from_slice(super::common::TABLE).unwrap();
    meta["schemas"][0]["fields"]
        .as_array_mut()
        .unwrap()
        .push(json!({
            "id":5, "name":"s", "required":true, "initial-default":{},
            "type":{"type":"struct", "fields":[
                {"id":6, "name":"k", "type":"int", "required":false},
                {"id":7, "name":"base", "type":"int", "required":true, "initial-default":42}
            ]}
        }));
    let plan = table.with_metadata(&session, 10, meta)?;
    let query = Query {
        rows: None,
        filter: None,
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(4).into()])?,
        ordered: true,
        wanted: Wanted::All,
    };
    let out = image::scan(plan, query, &session, Default::default(), |_, span| {
        Ok(ByteBuffer::copy_from(
            &table.objects[0][span.start as usize..span.end as usize],
        ))
    })?;
    let mut ctx = session.create_execution_ctx();
    let mut values = Vec::new();
    for batch in out.batches {
        let array = batch.array.execute_arrow(None, &mut ctx)?;
        let root = array.as_any().downcast_ref::<ArrowStruct>().unwrap();
        let added = root
            .column(0)
            .as_any()
            .downcast_ref::<ArrowStruct>()
            .unwrap();
        assert_eq!(added.null_count(), 0);
        assert_eq!(added.column(0).null_count(), added.len());
        values.extend_from_slice(
            added
                .column(1)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values(),
        );
    }
    assert_eq!(values, [42, 42]);
    Ok(())
}

#[tokio::test]
async fn lance_native_ids_do_not_override_iceberg_aliases() -> VortexResult<()> {
    let session = session();
    let mut table = Table::default();
    table.data(
        &[(1, None, 13, 2), (2, None, 13, 2)],
        2,
        false,
        false,
        false,
    );
    table.data[0]["data_file"]["file_format"] = json!("lance");
    let mut meta: serde_json::Value = serde_json::from_slice(super::common::TABLE).unwrap();
    meta["properties"]["schema.name-mapping.default"] =
        json!(json!([{"field-id":1,"names":["old"]},{"field-id":2,"names":["y"]}]).to_string());
    meta["schemas"][0]["fields"][1]["type"] = json!("long");
    meta["schemas"][0]["fields"][1]["required"] = json!(true);
    let batch = arrow58::record_batch::RecordBatch::try_from_iter([
        (
            "y",
            Arc::new(arrow58::array::Int64Array::from(vec![100, 200])) as arrow58::array::ArrayRef,
        ),
        (
            "old",
            Arc::new(arrow58::array::Int64Array::from(vec![1, 2])),
        ),
    ])
    .unwrap();
    for first in [0, 1] {
        let mut schema = lance_core::datatypes::Schema::try_from(batch.schema().as_ref()).unwrap();
        schema.fields[0].id = first;
        schema.fields[1].id = first + 1;
        let (store, path) = (
            lance_io::object_store::ObjectStore::memory(),
            "data.lance".into(),
        );
        let mut writer = lance_file::versions::create_writer(
            lance_file::version::ConcreteFileVersion::V2_1,
            store.create(&path).await.unwrap(),
            schema,
            Default::default(),
        )
        .unwrap();
        writer.write_batch(&batch).await.unwrap();
        writer.finish().await.unwrap();
        table.objects[0] = store.read_one_all(&path).await.unwrap().to_vec();
        table.data[0]["data_file"]["file_size_in_bytes"] = json!(table.objects[0].len());
        let plan = table.with_metadata(&session, 10, meta.clone())?;
        let sum = |i| {
            AggRequest::top_field(
                plan.dtype(),
                FieldOrdinal(i),
                IntegerSum.bind(SumWidth::Wide),
            )
        };
        let sums = vec![sum(0)?, sum(1)?];
        let (states, _) = image::reduce(plan, &session, &table.objects, object, sums, None);
        assert_eq!(IntegerSum::wide_value(&states[0])?, Some(3));
        assert_eq!(IntegerSum::wide_value(&states[1])?, Some(300));
    }
    Ok(())
}
