use super::*;

pub type Row = (Option<i64>, Option<String>);

fn stats(values: &[Option<Value>]) -> Stats {
    let min = values.iter().flatten().min().cloned();
    let mut max = values.iter().flatten().max().cloned();
    let mut cut = false;
    if let Some(Value::Text(text)) = &mut max
        && text.chars().count() > 2
    {
        *text = text.chars().take(2).collect();
        cut = true;
    }
    Stats {
        min,
        max,
        cut,
        nulls: values.iter().filter(|x| x.is_none()).count() as u64,
    }
}

fn encode(values: &[Value]) -> Vec<u8> {
    let mut raw = vec![];
    for value in values {
        match value {
            Value::Number(n) => raw.extend(n.to_le_bytes()),
            Value::Text(text) => {
                raw.extend((text.len() as u32).to_le_bytes());
                raw.extend(text.as_bytes());
            }
        }
    }
    raw.into_iter().map(|b| !b).collect()
}

fn append(file: &mut Vec<u8>, bytes: &[u8], rows: usize) -> Block {
    let block = Block {
        offset: file.len() as u64,
        len: bytes.len() as u32,
        rows: rows as u64,
    };
    file.extend(bytes);
    block
}

pub(super) fn chunk(
    file: &mut Vec<u8>,
    values: Vec<Option<Value>>,
    fill: Value,
    dict: bool,
    indexed: bool,
) -> Chunk {
    let rows = values.len();
    let validity = values.iter().any(Option::is_none).then(|| {
        let mut bits = vec![0u8; rows.div_ceil(8)];
        for (i, v) in values.iter().enumerate() {
            if v.is_some() {
                bits[i / 8] |= 1 << (i % 8);
            }
        }
        append(file, &bits, rows)
    });
    let actual: Vec<_> = values
        .iter()
        .map(|v| v.clone().unwrap_or_else(|| fill.clone()))
        .collect();
    let mut entries = actual.clone();
    entries.sort();
    entries.dedup();
    let dictionary = dict.then(|| append(file, &encode(&entries), entries.len()));
    let offset = file.len() as u64;
    let mut pages = vec![];
    for (page, logical) in actual.chunks(11).zip(values.chunks(11)) {
        let payload = if dict {
            page.iter()
                .flat_map(|v| (!(entries.binary_search(v).unwrap() as u32)).to_le_bytes())
                .collect()
        } else {
            encode(page)
        };
        file.extend((page.len() as u32).to_le_bytes());
        file.extend((payload.len() as u32).to_le_bytes());
        pages.push(Page {
            data: append(file, &payload, page.len()),
            stats: stats(logical),
        });
    }
    let stream = Block {
        offset,
        rows: rows as u64,
        len: file.len() as u32 - offset as u32,
    };
    let index = indexed.then(|| {
        let dictionary = dictionary.map(|data| Page {
            data,
            stats: stats(&entries.into_iter().map(Some).collect::<Vec<_>>()),
        });
        let bytes = serde_json::to_vec(&Index { dictionary, pages }).unwrap();
        append(file, &bytes, rows)
    });
    Chunk {
        stream,
        stats: stats(&values),
        dictionary,
        validity,
        index,
    }
}

pub fn write(rows: &[Row], indexed: bool, deleted: &[u64]) -> [Vec<u8>; 2] {
    let mut file = vec![];
    let mut groups = vec![];
    for (i, group) in rows.chunks(37).enumerate() {
        let ids = group.iter().map(|r| r.0.map(Value::Number)).collect();
        let labels = group.iter().map(|r| r.1.clone().map(Value::Text)).collect();
        groups.push([
            chunk(&mut file, ids, Value::Number(0), i % 2 == 1, indexed),
            chunk(
                &mut file,
                labels,
                Value::Text(String::new()),
                i % 2 == 0,
                indexed,
            ),
        ]);
    }
    let deletes: Vec<_> = deleted.iter().flat_map(|n| n.to_le_bytes()).collect();
    let delete_bytes = (!deletes.is_empty()).then_some(deletes.len() as u32);
    let footer = serde_json::to_vec(&Footer {
        groups,
        delete_bytes,
    })
    .unwrap();
    file.extend(&footer);
    file.extend((footer.len() as u64).to_le_bytes());
    [file, deletes]
}
