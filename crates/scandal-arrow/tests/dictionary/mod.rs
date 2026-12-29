use super::*;
use scandal::plan::{AnyCell, Input, Inputs, Need, Shape, Step};

fn resolve(file: &[u8], cell: &dyn AnyCell, depth: usize, max: &mut usize) -> Input {
    *max = (*max).max(depth);
    let mut inputs = vec![];
    let mut needs = cell.inputs().to_vec();
    loop {
        inputs.extend(needs.iter().map(|need| input(file, need, depth + 1, max)));
        match cell.parse(&Inputs(&inputs)).unwrap() {
            Step::Ready(value, _) => return Input::Value(value),
            Step::More(next) => needs = next,
        }
    }
}

fn input(file: &[u8], need: &Need, depth: usize, max: &mut usize) -> Input {
    match need {
        Need::Bytes(s) => Input::Bytes(ByteBuffer::copy_from(
            &file[s.offset as usize..][..s.len as usize],
        )),
        Need::Value(cell) => resolve(file, cell.as_ref(), depth, max),
    }
}

fn dictionary_cost(groups: &[RecordBatch]) -> (usize, usize) {
    let file = write(groups, None);
    let cell = open(7, file.len() as u64, VortexSession::empty()).unwrap();
    let mut max = 0;
    let Input::Value(root) = resolve(&file, cell.erase().as_ref(), 0, &mut max) else {
        unreachable!()
    };
    let plan = root.downcast_ref::<Arc<scandal::plan::Plan>>().unwrap();
    let group = plan.get(groups.len() - 1).unwrap();
    let field = group.field(0).unwrap();
    let Shape::Dict { codes, values } = field.shape() else {
        panic!("IPC dictionary lost its shape")
    };
    let first = plan.get(0).unwrap().field(0).unwrap();
    let Shape::Dict { values: other, .. } = first.shape() else {
        panic!()
    };
    assert!(Arc::ptr_eq(other, values));
    assert!(codes.dtype().is_unsigned_int());
    let Input::Value(entries) = resolve(
        &file,
        values.refinement().unwrap().erase().as_ref(),
        0,
        &mut max,
    ) else {
        panic!()
    };
    let entries = entries
        .downcast_ref::<Arc<scandal::plan::ColumnPlan>>()
        .unwrap();
    assert!(entries.rows() > 0);
    let Shape::Leaf(leaf) = codes.shape() else {
        unreachable!()
    };
    let inputs: Vec<_> = leaf
        .inputs()
        .iter()
        .map(|n| input(&file, n, 1, &mut max))
        .collect();
    let Step::Ready(_, weight) = leaf.open(&Inputs(&inputs)).unwrap() else {
        unreachable!()
    };
    (max, weight)
}

fn dictionary(values: ArrayRef, key: i8) -> RecordBatch {
    batch(vec![(
        "d",
        Arc::new(DictionaryArray::<Int8Type>::new(
            Int8Array::from(vec![key]),
            values,
        )),
    )])
}

#[test]
fn bounded_delta_depth() {
    let depth = |n: i32| {
        let groups: Vec<_> = (0..n)
            .map(|i| dictionary(Arc::new(Int32Array::from_iter_values(0..=i)), i as i8))
            .collect();
        dictionary_cost(&groups).0
    };
    // At most the dictionary, its values and their validity, however many deltas there are.
    let few = depth(4);
    assert!(few <= 3, "depth {few}");
    assert_eq!(depth(100), few);
}

#[test]
fn shared_view_weight() {
    let group = dictionary(Arc::new(StringViewArray::from(vec!["x".repeat(65536)])), 0);
    let (_, weight) = dictionary_cost(&[group.clone(), group]);
    eprintln!("view key weight {weight}");
    assert_eq!(weight, 1);
}

#[test]
fn extension_on_dictionary_values() {
    let groups: Vec<_> = [vec![-1], vec![-1, -2]]
        .into_iter()
        .enumerate()
        .map(|(i, values)| {
            let group = dictionary(Arc::new(Int32Array::from(values)), i as i8);
            let field = extension(group.schema().field(0).clone());
            RecordBatch::try_new(Arc::new(Schema::new(vec![field])), group.columns().to_vec())
                .unwrap()
        })
        .collect();
    let (out, _, _) = scan(
        &write(&groups, None),
        &groups[0].schema(),
        vec![path(0)],
        Some(eq(col("d"), lit(2i32))),
    );
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].column(0).as_ref(), &Int32Array::from(vec![2]));
}

#[test]
fn signed_key_under_a_null_struct() {
    let dict = DictionaryArray::<Int8Type>::new(
        Int8Array::from(vec![0, 1, 0]),
        Arc::new(StringArray::from(vec!["a", "b"])),
    );
    let parent = StructArray::new(
        vec![Field::new("d", dict.data_type().clone(), false)].into(),
        vec![Arc::new(dict)],
        Some(NullBuffer::from(vec![true, false, true])),
    );
    let data = batch(vec![("s", Arc::new(parent))]);
    let mut file = write(std::slice::from_ref(&data), None);
    // The IPC writer checks every key. A null struct leaves the child bytes unspecified.
    let end = file.len() - 10;
    let len = u32::from_le_bytes(file[end..end + 4].try_into().unwrap()) as usize;
    let footer = root_as_footer(&file[end - len..end]).unwrap();
    let block = footer.recordBatches().unwrap().get(0);
    let start = block.offset() as usize;
    let body = start + block.metaDataLength() as usize;
    let header = root_as_message(&file[start + 8..body]).unwrap();
    let record = header.header_as_record_batch().unwrap();
    let keys = body + record.buffers().unwrap().get(2).offset() as usize;
    assert_eq!(file[keys + 1], 1);
    file[keys + 1] = 0xff;
    let (out, _, _) = scan(
        &file,
        &data.schema(),
        vec![Path::from(&[FieldOrdinal(0), FieldOrdinal(0)][..])],
        None,
    );
    let result = cast(out[0].column(0), &DataType::Utf8).unwrap();
    assert_eq!(
        result.as_ref(),
        &StringArray::from(vec![Some("a"), None, Some("a")])
    );
}
