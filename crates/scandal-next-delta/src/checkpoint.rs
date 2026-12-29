//! Checkpoint actions are independent structs. A required field of each
//! action witnesses its presence in the row group's footer statistics.
use std::collections::BTreeMap;
use std::sync::Arc;

use scandal::plan::FieldOrdinal;
use scandal_next::format::Formats;
use scandal_next::plan::{Cell, ColumnPlan, Evidence, Plan, Shape, Span, Step};
use serde_json::{Map, Value};
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_session::VortexSession;

pub(crate) fn read(
    object: u32,
    size: u64,
    formats: &Formats,
    session: &VortexSession,
    sidecar: bool,
) -> VortexResult<Cell<Vec<Value>>> {
    let file = formats
        .named("parquet")?
        .open(Span::trailer(object, size), session);
    let index = Cell::read(file.clone(), move |file| {
        let index = Checkpoint::project(&file, sidecar)?;
        let weight = size_of_val(index.columns.as_slice());
        Ok(Step::Ready(index, weight))
    });
    let session = session.clone();
    Ok(Cell::indexed(index, file, move |index, arrays| {
        if arrays.len() == 0 && !index.columns.is_empty() {
            return Ok(Step::More(index.columns.clone()));
        }
        let arrays = arrays.collect::<Vec<_>>();
        let mut ctx = ExecutionCtx::new(session.clone());
        let mut actions = Vec::new();
        for (name, rows, action) in &index.actions {
            for row in 0..*rows {
                let value = action.value(row, &arrays, &mut ctx)?;
                if !value.is_null() {
                    actions.push(Value::Object(Map::from_iter([(name.to_string(), value)])));
                }
            }
        }
        let weight = arrays.iter().map(|a| a.nbytes() as usize).sum::<usize>()
            + size_of_val(actions.as_slice());
        Ok(Step::Ready(actions, weight))
    })
    .keyed::<Checkpoint>(object, size, usize::from(sidecar)))
}

#[derive(Default)]
struct Checkpoint {
    columns: Vec<Cell<ArrayRef>>,
    actions: Vec<(&'static str, usize, Field)>,
}

enum Field {
    Column(usize),
    Struct {
        valid: Option<usize>,
        fields: Vec<(String, Field)>,
    },
}

// A checkpoint is already reconciled. Tombstones, transactions and writer
// features do not contribute to the set of visible files.
const ACTIONS: &[(&str, &[&str])] = &[
    (
        "add",
        &["path", "size", "partitionValues", "stats", "deletionVector"],
    ),
    (
        "metaData",
        &[
            "schemaString",
            "configuration",
            "partitionColumns",
            "format",
        ],
    ),
    ("protocol", &["minReaderVersion", "readerFeatures"]),
    ("sidecar", &["path", "sizeInBytes"]),
    ("checkpointMetadata", &["version"]),
];

struct Groups<'a> {
    file: &'a Plan,
    ends: &'a [u64],
    nulls: BTreeMap<Vec<FieldOrdinal>, Option<Vec<Option<u64>>>>,
}

impl Groups<'_> {
    // Use only resident evidence. Asking for a page index would itself
    // introduce a dependency before the checkpoint columns could be read.
    fn nulls(&mut self, group: usize, path: &[FieldOrdinal]) -> Option<u64> {
        let counts = self.nulls.entry(path.to_vec()).or_insert_with(|| {
            self.file.evidence().iter().find_map(|e| {
                let Evidence::Zones(zones) = e else {
                    return None;
                };
                let cell = zones(path)?;
                let table = cell.resident()?;
                if table.row_ends().as_ref() != self.ends {
                    return None;
                }
                Some(table.null_counts()?.to_vec())
            })
        });
        counts.as_ref()?[group]
    }

    fn absent(&mut self, group: usize, path: &[FieldOrdinal]) -> bool {
        let start = group.checked_sub(1).map_or(0, |i| self.ends[i]);
        self.nulls(group, path) == Some(self.ends[group] - start)
    }
}

impl Checkpoint {
    fn project(file: &Plan, sidecar: bool) -> VortexResult<Self> {
        let Shape::Concat { row_ends, .. } = file.shape() else {
            vortex_bail!("expected Parquet checkpoint groups");
        };
        let mut groups = Groups {
            file,
            ends: row_ends,
            nulls: BTreeMap::new(),
        };
        let mut index = Self::default();
        let schema = file.dtype().as_struct_fields();
        for &(name, fields) in ACTIONS {
            if sidecar && name != "add" {
                continue;
            }
            let Some(root) = schema.find(name) else {
                continue;
            };
            let dtype = schema
                .field_by_index(root)
                .ok_or_else(|| vortex_err!("missing {name}"))?;
            let children = dtype
                .as_struct_fields_opt()
                .ok_or_else(|| vortex_err!("invalid checkpoint action {name}"))?;
            let witness = children
                .find(fields[0])
                .ok_or_else(|| vortex_err!("missing {name}.{}", fields[0]))?;
            let path = |i| [FieldOrdinal(root), FieldOrdinal(i)];
            for group in 0..row_ends.len() {
                if groups.absent(group, &path(witness)) {
                    continue;
                }
                let action = file.get(group)?.field(root)?;
                let mut selected = Vec::new();
                for &field in fields {
                    let mut child = children.find(field);
                    if field == "partitionValues" && child.is_none() {
                        child = children.find("partitionValues_parsed");
                    }
                    if field == "stats"
                        && let Some(parsed) = children.find("stats_parsed")
                    {
                        // Both encodings may occur in one group. The same
                        // number of nulls as add.path proves complete JSON.
                        if child.is_none_or(|i| groups.absent(group, &path(i))) {
                            child = Some(parsed);
                        } else if let Some(i) = child
                            && let (Some(empty), Some(no_stats)) = (
                                groups.nulls(group, &path(witness)),
                                groups.nulls(group, &path(i)),
                            )
                            && no_stats > empty
                        {
                            selected.push(parsed);
                        }
                    }
                    let Some(i) = child else { continue };
                    if field == "deletionVector"
                        && let Some(storage) = children
                            .field_by_index(i)
                            .and_then(|ty| ty.as_struct_fields_opt()?.find("storageType"))
                        && groups.absent(
                            group,
                            &[FieldOrdinal(root), FieldOrdinal(i), FieldOrdinal(storage)],
                        )
                    {
                        continue;
                    }
                    selected.push(i);
                }
                let projection = index.field(&action, Some(&selected), name == "metaData")?;
                index
                    .actions
                    .push((name, usize::try_from(action.rows())?, projection));
            }
        }
        Ok(index)
    }

    fn column(&mut self, plan: &ColumnPlan) -> VortexResult<usize> {
        let slot = self.columns.len();
        self.columns.push(plan.array_value()?);
        Ok(slot)
    }

    fn field(
        &mut self,
        plan: &ColumnPlan,
        select: Option<&[usize]>,
        metadata: bool,
    ) -> VortexResult<Field> {
        let Some(schema) = plan.dtype().as_struct_fields_opt() else {
            return Ok(Field::Column(self.column(plan)?));
        };
        let (plan, valid) = match plan.shape() {
            Shape::Validity { child, valid } => (child.as_ref(), Some(self.column(valid)?)),
            _ => (plan, None),
        };
        let mut fields = Vec::new();
        for (i, name) in schema.names().iter().enumerate() {
            if select.is_some_and(|s| !s.contains(&i)) {
                continue;
            }
            let child = plan.field(i)?;
            let field = if metadata && name.as_ref() == "format" {
                let provider = child
                    .dtype()
                    .as_struct_fields_opt()
                    .and_then(|s| s.find("provider"))
                    .ok_or_else(|| vortex_err!("missing checkpoint provider"))?;
                self.field(&child, Some(&[provider]), false)?
            } else {
                self.field(&child, None, false)?
            };
            fields.push((name.to_string(), field));
        }
        Ok(Field::Struct { valid, fields })
    }
}

impl Field {
    fn value(
        &self,
        row: usize,
        arrays: &[Arc<ArrayRef>],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Value> {
        match self {
            Self::Column(i) => json(&arrays[*i].execute_scalar(row, ctx)?),
            Self::Struct { valid, fields } => {
                if let Some(i) = valid
                    && arrays[*i].execute_scalar(row, ctx)?.as_bool().value() != Some(true)
                {
                    return Ok(Value::Null);
                }
                let mut value = Map::new();
                for (name, child) in fields {
                    value.insert(name.clone(), child.value(row, arrays, ctx)?);
                }
                Ok(Value::Object(value))
            }
        }
    }
}

fn json(s: &Scalar) -> VortexResult<Value> {
    if s.is_null() {
        return Ok(Value::Null);
    }
    Ok(match s.dtype() {
        DType::Utf8(_) => Value::from(s.as_utf8().value().map(|s| s.as_str())),
        DType::Bool(_) => Value::from(s.as_bool().value()),
        DType::Primitive(..) if s.dtype().is_int() => Value::from(s.as_primitive().as_::<i64>()),
        DType::Primitive(..) => {
            let n = s
                .as_primitive()
                .as_::<f64>()
                .ok_or_else(|| vortex_err!("invalid checkpoint float"))?;
            if n.is_finite() {
                Value::from(n)
            } else {
                Value::String(n.to_string())
            }
        }
        DType::List(..) => Value::Array(
            s.as_list()
                .elements()
                .unwrap_or_default()
                .iter()
                .map(json)
                .collect::<VortexResult<_>>()?,
        ),
        DType::Map(..) => {
            let mut object = Map::new();
            for (key, val) in s.as_map().entries() {
                let name = key
                    .as_utf8_opt()
                    .and_then(|v| v.value())
                    .ok_or_else(|| vortex_err!("invalid checkpoint map key"))?;
                object.insert(name.to_string(), json(&val)?);
            }
            Value::Object(object)
        }
        // Delta dates and timestamps are stored as epoch days and microseconds.
        DType::Extension(_) => json(&s.as_extension().to_storage_scalar())?,
        DType::Decimal(dtype, _) => {
            let n = s
                .as_decimal()
                .decimal_value()
                .and_then(|v| v.cast::<i128>())
                .ok_or_else(|| vortex_err!("unsupported checkpoint decimal"))?;
            let scale = usize::try_from(dtype.scale())?;
            let mut digits = format!("{:0width$}", n.unsigned_abs(), width = scale + 1);
            if scale > 0 {
                digits.insert(digits.len() - scale, '.');
            }
            if n < 0 {
                digits.insert(0, '-');
            }
            Value::String(digits)
        }
        dtype => vortex_bail!("unsupported checkpoint value {dtype}"),
    })
}
