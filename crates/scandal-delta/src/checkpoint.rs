//! Checkpoint actions are independent structs. A required field of each
//! action witnesses its presence in the row group's footer statistics.
use std::collections::BTreeMap;
use std::sync::Arc;

use scandal::format::Formats;
use scandal::plan::{Cell, ColumnPlan, FieldOrdinal, Indexed, Plan, Shape, Span, Step};
use serde_json::{Map, Value};
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_session::VortexSession;

use crate::schema::Parsed;

pub(crate) struct Action {
    pub value: Value,
    pub parsed: Option<Arc<Parsed>>,
}

impl From<Value> for Action {
    fn from(value: Value) -> Self {
        Self {
            value,
            parsed: None,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum Projection {
    Checkpoint,
    Sidecar,
    Configuration,
}

pub(crate) fn configuration(
    object: u32,
    size: u64,
    formats: &Formats,
    session: &VortexSession,
) -> VortexResult<Cell<Vec<Value>>> {
    let input = read(object, size, formats, session, Projection::Configuration)?;
    Ok(Cell::read(input, |batch| {
        Ok(Step::Ready(
            batch.iter().map(|a| a.value.clone()).collect(),
            0,
        ))
    }))
}

pub(crate) fn read(
    object: u32,
    size: u64,
    formats: &Formats,
    session: &VortexSession,
    projection: Projection,
) -> VortexResult<Cell<Vec<Action>>> {
    let checkpoint = Indexed::new(
        Span::trailer(object, size),
        formats.named("parquet")?,
        session,
        projection,
        |file, &projection, _| {
            Cell::read(file, move |plan| {
                let index = Checkpoint::project(&plan, projection)?;
                let weight = size_of_val(index.columns.as_slice());
                Ok(Step::Ready(index, weight))
            })
        },
    );
    Ok(checkpoint.read((), |index, _, arrays, session| {
        if arrays.len() == 0 && !index.columns.is_empty() {
            return Ok(Step::More(index.columns.clone()));
        }
        #[cfg(test)]
        DECODES.set(DECODES.get() + 1);
        let arrays = arrays.collect::<Vec<_>>();
        let mut ctx = ExecutionCtx::new(session.clone());
        let mut actions = Vec::new();
        let mut stats_bytes = 0usize;
        for (name, rows, action) in &index.actions {
            for row in 0..*rows {
                let mut parsed = None;
                let mut value = action.value(row, &arrays, &mut ctx, &mut parsed)?;
                if *name == "add" {
                    stats_bytes =
                        stats_bytes.saturating_add(Parsed::take_stats(&mut value, &mut parsed));
                }
                if !value.is_null() {
                    actions.push(Action {
                        value: Value::Object(Map::from_iter([(name.to_string(), value)])),
                        parsed: parsed.map(Arc::new),
                    });
                }
            }
        }
        let weight = arrays
            .iter()
            .map(|a| usize::try_from(a.nbytes()).unwrap_or(usize::MAX))
            .fold(stats_bytes, usize::saturating_add)
            .saturating_add(size_of_val(actions.as_slice()));
        Ok(Step::Ready(actions, weight))
    }))
}

#[cfg(test)]
thread_local! { static DECODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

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
    // Use only resident statistics. Asking for a page index would itself
    // introduce a dependency before the checkpoint columns could be read.
    fn nulls(&mut self, group: usize, path: &[FieldOrdinal]) -> Option<u64> {
        let counts = self.nulls.entry(path.to_vec()).or_insert_with(|| {
            self.file.zone_sources().find_map(|zones| {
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
    fn project(file: &Plan, projection: Projection) -> VortexResult<Self> {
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
            if (projection == Projection::Sidecar && name != "add")
                || (projection == Projection::Configuration && name != "metaData")
            {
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
                    if projection == Projection::Configuration && field != "configuration" {
                        continue;
                    }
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
                            && !matches!(
                                (groups.nulls(group, &path(witness)), groups.nulls(group, &path(i))),
                                (Some(empty), Some(no_stats)) if empty == no_stats
                            )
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
            fields.push((name.as_ref().to_owned(), field));
        }
        Ok(Field::Struct { valid, fields })
    }
}

impl Field {
    fn typed(
        &self,
        group: &str,
        row: usize,
        arrays: &[Arc<ArrayRef>],
        ctx: &mut ExecutionCtx,
        out: &mut Parsed,
        path: &mut Vec<String>,
    ) -> VortexResult<()> {
        let Self::Struct { valid, fields } = self else {
            vortex_bail!("invalid Delta checkpoint {group}")
        };
        if let Some(i) = valid
            && arrays[*i].execute_scalar(row, ctx)?.as_bool().value() != Some(true)
        {
            return Ok(());
        }
        for (name, child) in fields {
            match child {
                Self::Column(i) => {
                    let value = arrays[*i].execute_scalar(row, ctx)?;
                    if !value.is_null() {
                        out.insert(group, path, name, value);
                    }
                }
                Self::Struct { .. } if group == "stats_parsed" => {
                    child.typed(name, row, arrays, ctx, out, path)?
                }
                Self::Struct { .. } => {
                    path.push(name.clone());
                    child.typed(group, row, arrays, ctx, out, path)?;
                    path.pop();
                }
            }
        }
        Ok(())
    }

    fn value(
        &self,
        row: usize,
        arrays: &[Arc<ArrayRef>],
        ctx: &mut ExecutionCtx,
        parsed: &mut Option<Parsed>,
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
                    if matches!(name.as_str(), "partitionValues_parsed" | "stats_parsed") {
                        child.typed(
                            name,
                            row,
                            arrays,
                            ctx,
                            parsed.get_or_insert_with(Parsed::default),
                            &mut vec![],
                        )?;
                    } else {
                        value.insert(name.clone(), child.value(row, arrays, ctx, parsed)?);
                    }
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
        dtype => vortex_bail!("unsupported checkpoint value {dtype}"),
    })
}

#[cfg(test)]
mod tests;
