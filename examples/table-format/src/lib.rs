//! Mini reads the same manifest structure at each step. The fixtures supply
//! progressively more information about the files.
mod bounds;
mod deletes;
mod evolution;
mod fixture;
mod host;
mod table;

pub use fixture::Orders;
pub use host::scan;
pub use scandal::format::Cardinality::Exact;
pub use scandal::plan::{col, eq, lit};
pub use vortex_error::VortexResult;

use serde::Deserialize;
use vortex_array::dtype::{DType, FieldName, Nullability, PType, StructFields};
use vortex_error::vortex_bail;

#[derive(Debug, Deserialize)]
struct Manifest {
    columns: Vec<ColumnSpec>,
    files: Vec<FileEntry>,
}

#[derive(Debug, Deserialize)]
struct ColumnSpec {
    name: String,
    #[serde(rename = "type")]
    kind: String,
}

#[derive(Debug, Deserialize)]
struct DeleteSpec {
    path: String,
    count: u64,
}

#[derive(Debug, Deserialize)]
struct FileEntry {
    path: String,
    rows: u64,
    min_day: Option<i64>,
    max_day: Option<i64>,
    deletes: Option<DeleteSpec>,
}

fn schema(columns: &[ColumnSpec]) -> VortexResult<DType> {
    let mut names: Vec<FieldName> = Vec::with_capacity(columns.len());
    let mut types = Vec::with_capacity(columns.len());
    for col in columns {
        let (base, null) = match col.kind.strip_suffix('?') {
            Some(base) => (base, Nullability::Nullable),
            None => (col.kind.as_str(), Nullability::NonNullable),
        };
        let dtype = match base {
            "i64" => DType::Primitive(PType::I64, null),
            "utf8" => DType::Utf8(null),
            other => vortex_bail!("unsupported column type {other}"),
        };
        names.push(col.name.as_str().into());
        types.push(dtype);
    }
    Ok(DType::Struct(
        StructFields::try_new(names.into(), types)?,
        Nullability::NonNullable,
    ))
}
