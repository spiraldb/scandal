use std::sync::Arc;

use arrow58::array::{ArrayRef, Int64Array, RecordBatchIterator, StructArray};
use arrow58::datatypes::Field;
use arrow58::record_batch::RecordBatch;
use lance::Dataset;
use lance::dataset::WriteParams;
use lance_file::version::LanceFileVersion;

use super::{Result, scan};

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
            ("x", values(0)),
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
