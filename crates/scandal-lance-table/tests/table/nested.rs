use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow58::buffer::OffsetBuffer;
use scandal::fields::Path;
use scandal::scan::{Query, Wanted};
use scandal::session::new_scan_session;
use std::fs;
use std::sync::Arc;
use vortex_array::VortexSessionExecute;
use vortex_arrow::{ArrowSessionExt, ExecuteArrowExt};
use vortex_buffer::ByteBuffer;
use vortex_error::vortex_err;

use arrow58::array::{
    ArrayRef, Int32Array, Int64Array, ListArray, RecordBatchIterator, StructArray,
};
use arrow58::datatypes::Field;
use arrow58::record_batch::RecordBatch;
use lance::Dataset;
use lance::dataset::WriteParams;
use lance_file::version::LanceFileVersion;

use super::{Result, image, listing, scan};

fn structure(children: Vec<(&str, ArrayRef)>, null: usize) -> ArrayRef {
    let (fields, values): (Vec<_>, Vec<_>) = children
        .into_iter()
        .map(|(name, values)| {
            let field = Field::new(name, values.data_type().clone(), true);
            (field, values)
        })
        .unzip();
    Arc::new(StructArray::new(
        fields.into(),
        values,
        Some((0..12).map(|i| i % 6 != null).collect()),
    ))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subfields_follow_ids_across_fragment_files() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().join("evolved.lance");
    let values = |start: i64| Arc::new(Int64Array::from_iter_values(start..start + 12)) as ArrayRef;
    let a = structure(
        vec![
            ("dropped", values(50)),
            ("x", Arc::new(Int32Array::from_iter_values(0..12))),
            ("y", values(100)),
        ],
        1,
    );
    let s = structure(vec![("a", a)], 3);
    let batch =
        RecordBatch::try_from_iter_with_nullable([("id", values(0), false), ("s", s, true)])?;
    let schema = batch.schema();
    let mut dataset = Dataset::write(
        RecordBatchIterator::new([Ok(batch)], schema),
        root.to_str().unwrap(),
        Some(WriteParams {
            max_rows_per_file: 6,
            max_rows_per_group: 6,
            data_storage_version: Some(LanceFileVersion::V2_2),
            ..Default::default()
        }),
    )
    .await?;
    dataset.delete("id IN (2, 8)").await?;
    let mut manifest = dataset.manifest().clone();
    let leaves = &mut manifest.schema.fields[1].children[0].children;
    leaves.remove(0);
    leaves[0].name = "renamed".into();
    leaves[0].logical_type = leaves[1].logical_type.clone();
    let (x, y) = (leaves[0].id, leaves[1].id);
    leaves.reverse();
    manifest.schema.fields.swap(0, 1);

    let result = scan(&root, &manifest, &[y], Some((x, 1)))?;
    assert_eq!(result.columns[0], [104, 105, 106, 110, 111].map(Some));

    // Model an added subfield. The first fragment takes y from a second
    // file with the same parent nulls. The other fragment has no y.
    let fragments = Arc::make_mut(&mut manifest.fragments);
    let mut additional = fragments[1].files[0].clone();
    let ordinal = additional.fields.iter().position(|&id| id == y).unwrap();
    additional.fields = [y].into();
    additional.column_indices = [additional.column_indices[ordinal]].into();
    for fragment in fragments.iter_mut() {
        let file = &mut fragment.files[0];
        Arc::make_mut(&mut file.column_indices)[ordinal] = -1;
    }
    let unrelated = format!("data/{}", fragments[0].files[0].path);
    fragments[0].files.push(additional);

    let only_y = scan(&root, &manifest, &[y], None)?;
    assert!(!only_y.reads.contains_key(&unrelated));

    let result = scan(&root, &manifest, &[x, y], None)?;
    assert_eq!(
        result.columns[0],
        [
            Some(0),
            None,
            None,
            Some(4),
            Some(5),
            Some(6),
            None,
            None,
            Some(10),
            Some(11)
        ]
    );
    assert_eq!(only_y.columns[0], result.columns[1]);
    assert_eq!(
        result.columns[1],
        [
            Some(106),
            None,
            None,
            Some(110),
            Some(111),
            None,
            None,
            None,
            None,
            None
        ]
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn split_list_items_preserve_offsets_and_missing_children() -> Result<()> {
    split_lists([2, 0, 4, 2, 0, 4]).await?;
    let error = split_lists([2, 0, 4, 0, 2, 4]).await.unwrap_err();
    assert!(
        error.to_string().contains("shared offsets or validity"),
        "{error}"
    );
    Ok(())
}

async fn split_lists(lengths: [usize; 6]) -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().join("items.lance");
    let values = |start: i64| Arc::new(Int64Array::from_iter_values(start..start + 12)) as ArrayRef;
    let items = structure(vec![("x", values(0)), ("y", values(100))], 1);
    let list = ListArray::new(
        Arc::new(Field::new("item", items.data_type().clone(), true)),
        OffsetBuffer::from_lengths(lengths),
        items,
        None,
    );
    let batch = RecordBatch::try_from_iter([("records", Arc::new(list) as ArrayRef)])?;
    let dataset = Dataset::write(
        RecordBatchIterator::new([Ok(batch.clone())], batch.schema()),
        root.to_str().unwrap(),
        Some(WriteParams {
            max_rows_per_file: 3,
            max_rows_per_group: 3,
            data_storage_version: Some(LanceFileVersion::V2_2),
            ..Default::default()
        }),
    )
    .await?;
    fs::create_dir_all(root.join("_deletions"))?;
    let mut manifest = dataset.manifest().clone();
    let field = &mut manifest.schema.fields[0];
    let id = field.id;
    let children = &mut field.children[0].children;
    children.reverse();
    let y = children[0].id;
    let fragments = Arc::make_mut(&mut manifest.fragments);
    let mut extra = fragments[1].files[0].clone();
    let ordinal = extra.fields.iter().position(|&id| id == y).unwrap();
    extra.fields = [y].into();
    extra.column_indices = [extra.column_indices[ordinal]].into();
    for fragment in fragments.iter_mut() {
        Arc::make_mut(&mut fragment.files[0].column_indices)[ordinal] = -1;
    }
    fragments[0].files.push(extra);

    let session = new_scan_session();
    let (table, _) = listing(&root, &manifest, &session)?;
    let query = Query {
        rows: None,
        filter: None,
        emit: Path::project(table.plan.dtype(), table.projection(&[id])?)?,
        ordered: true,
        wanted: Wanted::All,
    };
    let answer = image::scan(
        table.plan,
        query,
        &session,
        Default::default(),
        |name, span| {
            let bytes = fs::read(root.join(std::str::from_utf8(&name.name).unwrap()))
                .map_err(|e| vortex_err!("{e}"))?;
            Ok(ByteBuffer::copy_from(
                &bytes[span.start as usize..span.end as usize],
            ))
        },
    )?;
    let mut rows = vec![];
    let mut ctx = session.create_execution_ctx();
    for batch in answer.batches {
        let schema = session.arrow().to_arrow_schema(batch.array.dtype())?;
        let target = arrow_schema::Field::new(
            "",
            arrow_schema::DataType::Struct(schema.fields().clone()),
            false,
        );
        let array = batch.array.execute_arrow(Some(&target), &mut ctx)?;
        for list in array.as_struct().column(0).as_list::<i32>().iter() {
            let list = list.unwrap();
            let items = list.as_struct();
            let col = |i| items.column(i).as_primitive::<Int64Type>();
            rows.push(
                col(0)
                    .iter()
                    .zip(col(1).iter())
                    .enumerate()
                    .map(|(i, pair)| items.is_valid(i).then_some(pair))
                    .collect::<Vec<_>>(),
            );
        }
    }
    let mut index = 0;
    let expected = [2, 0, 4, 2, 0, 4].map(|len| {
        (0..len)
            .map(|_| {
                let i = index;
                index += 1;
                (i % 6 != 1).then_some(((i < 6).then_some(106 + i), Some(i)))
            })
            .collect::<Vec<_>>()
    });
    assert_eq!(rows, expected);
    Ok(())
}

async fn write_struct(root: &std::path::Path, packed: bool) -> Result<Dataset> {
    let x = Int64Array::from_iter((0..12).map(|i| (packed || i != 3).then_some(i)));
    let y = Int64Array::from_iter_values(100..112);
    let s = structure(vec![("x", Arc::new(x)), ("y", Arc::new(y))], 1);
    let mut field = Field::new("s", s.data_type().clone(), true);
    if packed {
        field =
            field.with_metadata([("lance-encoding:packed".to_owned(), "true".to_owned())].into());
    }
    let schema = Arc::new(arrow58::datatypes::Schema::new(vec![field]));
    let batch = RecordBatch::try_new(schema.clone(), vec![s])?;
    let dataset = Dataset::write(
        RecordBatchIterator::new([Ok(batch)], schema),
        root.to_str().unwrap(),
        Some(WriteParams {
            data_storage_version: Some(LanceFileVersion::V2_2),
            ..Default::default()
        }),
    )
    .await?;
    fs::create_dir_all(root.join("_deletions"))?;
    Ok(dataset)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn packed_struct_projects_children() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().join("packed.lance");
    let dataset = write_struct(&root, true).await?;
    let manifest = dataset.manifest();
    let parent = &manifest.schema.fields[0];
    assert!(parent.is_packed_struct());
    let result = scan(&root, manifest, &[parent.children[1].id], None)?;
    assert_eq!(
        result.columns[0],
        (100..112)
            .map(|n| (n % 6 != 5).then_some(n))
            .collect::<Vec<_>>()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn required_child_rejects_stored_nulls() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().join("narrow.lance");
    let dataset = write_struct(&root, false).await?;
    let mut manifest = dataset.manifest().clone();
    let children = &mut manifest.schema.fields[0].children;
    let (x, y) = (children[0].id, children[1].id);
    children[0].nullable = false;
    children[1].nullable = false;
    // y is null only under a null parent. x also has a null in a present parent.
    assert_eq!(scan(&root, &manifest, &[y], None)?.columns[0][1], None);
    assert!(scan(&root, &manifest, &[x], None).is_err());
    manifest.schema.fields[0].nullable = false;
    assert!(scan(&root, &manifest, &[y], None).is_err());
    Ok(())
}
