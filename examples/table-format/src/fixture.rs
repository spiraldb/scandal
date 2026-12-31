use std::fs::{self, File};
use std::path::Path;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use vortex_error::{VortexResult, vortex_err};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Orders {
    Plain,
    Bounds,
    Deletes,
    Note,
}

impl Orders {
    pub fn write(self) -> VortexResult<tempfile::TempDir> {
        let temp = tempfile::tempdir()?;
        let dir = temp.path();
        write_parquet(
            &dir.join("part-0.parquet"),
            &[20260313, 20260313, 20260313],
            &["ada", "ben", "cid"],
            &[10, 25, 40],
            None,
        )?;
        write_parquet(
            &dir.join("part-1.parquet"),
            &[20260314, 20260314, 20260314],
            &["dan", "eva", "fay"],
            &[15, 30, 50],
            (self == Self::Note).then_some(&[Some("rush"), Some("gift"), Some("vip")]),
        )?;
        let mut manifest = String::from(
            r#"{
  "columns": [
    { "name": "day", "type": "i64" },
    { "name": "customer", "type": "utf8" },
    { "name": "amount", "type": "i64" }"#,
        );
        if self == Self::Note {
            manifest.push_str(
                r#",
    { "name": "note", "type": "utf8?" }"#,
            );
        }
        manifest.push_str("\n  ],\n  \"files\": [\n");
        for (id, day) in [20260313, 20260314].into_iter().enumerate() {
            if id == 1 {
                manifest.push_str(",\n");
            }
            if id == 1 && self >= Self::Deletes {
                fs::write(dir.join("part-1.del"), "1\n")?;
                manifest.push_str(
                    r#"    {
      "path": "part-1.parquet",
      "rows": 3,
      "min_day": 20260314,
      "max_day": 20260314,
      "deletes": { "path": "part-1.del", "count": 1 }
    }"#,
                );
            } else {
                manifest.push_str(&format!(r#"    {{ "path": "part-{id}.parquet", "rows": 3"#));
                if self >= Self::Bounds {
                    manifest.push_str(&format!(r#", "min_day": {day}, "max_day": {day}"#));
                }
                manifest.push_str(" }");
            }
        }
        manifest.push_str("\n  ]\n}\n");
        fs::write(dir.join("manifest.json"), manifest)?;
        Ok(temp)
    }
}

fn write_parquet(
    path: &Path,
    days: &[i64],
    customers: &[&str],
    amounts: &[i64],
    notes: Option<&[Option<&str>]>,
) -> VortexResult<()> {
    let mut fields = vec![
        Field::new("day", DataType::Int64, false),
        Field::new("customer", DataType::Utf8, false),
        Field::new("amount", DataType::Int64, false),
    ];
    let mut arrays: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(days.to_vec())),
        Arc::new(StringArray::from(customers.to_vec())),
        Arc::new(Int64Array::from(amounts.to_vec())),
    ];
    if let Some(notes) = notes {
        fields.push(Field::new("note", DataType::Utf8, true));
        arrays.push(Arc::new(StringArray::from(notes.to_vec())));
    }
    let schema = Arc::new(Schema::new(fields));
    let batch =
        RecordBatch::try_new(Arc::clone(&schema), arrays).map_err(|e| vortex_err!("batch: {e}"))?;
    let file = File::create(path)?;
    let mut writer =
        ArrowWriter::try_new(file, schema, None).map_err(|e| vortex_err!("parquet: {e}"))?;
    writer
        .write(&batch)
        .map_err(|e| vortex_err!("parquet: {e}"))?;
    writer.close().map_err(|e| vortex_err!("parquet: {e}"))?;
    Ok(())
}
