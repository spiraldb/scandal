//! Aggregate-based statistics are a length-prefixed stream in postorder.
//! Index the framing, leaving values and field types untouched.
use super::*;
use prost::encoding::decode_varint;
use vortex_array::aggregate_fn::{AggregateFnId, AggregateFnRef};
use vortex_array::flatbuffers::dtype as ty;
use vortex_array::scalar::ScalarValue;

pub(super) struct Partials {
    functions: Vec<Option<AggregateFnRef>>,
    fields: Vec<Entry>,
}

enum Entry {
    Missing,
    Value { id: usize, offset: usize },
    Children(Vec<Entry>),
}

// Vortex omits a leaf containing a variant. Structs have entries of
// their own only when nullable, after their descendants.
fn variant(t: ty::DType<'_>) -> bool {
    if let Some(s) = t.type__as_struct_() {
        return s.dtypes().is_some_and(|v| v.iter().any(variant));
    }
    if let Some(m) = t.type__as_map() {
        return m.key_type().is_some_and(variant) || m.value_type().is_some_and(variant);
    }
    t.type__as_variant().is_some()
        || t.type__as_list()
            .and_then(|v| v.element_type())
            .is_some_and(variant)
        || t.type__as_fixed_size_list()
            .and_then(|v| v.element_type())
            .is_some_and(variant)
        || t.type__as_extension()
            .and_then(|v| v.storage_dtype())
            .is_some_and(variant)
}

fn entry(t: ty::DType<'_>, next: &mut usize, offsets: &[usize]) -> Entry {
    if let Some(s) = t.type__as_struct_() {
        let children = s
            .dtypes()
            .into_iter()
            .flat_map(|v| v.iter())
            .map(|child| entry(child, next, offsets))
            .collect();
        // A nullable struct masks its descendants. Only the struct's
        // own partials describe logical rows.
        if !s.nullable() {
            return Entry::Children(children);
        }
    } else if variant(t) {
        return Entry::Missing;
    }
    let id = *next;
    *next += 1;
    match offsets.get(id) {
        Some(&offset) => Entry::Value { id, offset },
        None => Entry::Missing,
    }
}

fn take<'a>(bytes: &mut &'a [u8]) -> Option<&'a [u8]> {
    let len = usize::try_from(decode_varint(bytes).ok()?).ok()?;
    let (value, rest) = bytes.split_at_checked(len)?;
    *bytes = rest;
    Some(value)
}

impl Partials {
    pub(super) fn index(
        table: fb::FileStatistics<'_>,
        schema: ty::DType<'_>,
        session: &VortexSession,
    ) -> Option<Self> {
        let functions = table
            .aggregate_specs()
            .into_iter()
            .flat_map(|v| v.iter())
            .map(|s| {
                AggregateFnRef::from_parts(
                    AggregateFnId::new(s.id()),
                    s.options().map(|v| v.bytes()).unwrap_or_default(),
                    session,
                )
            })
            .collect::<VortexResult<Vec<_>>>()
            .ok()?;
        let sets = table.aggregate_sets()?;
        let raw = table.partials().map(|p| p.bytes()).unwrap_or_default();
        let mut bytes = raw;
        let mut offsets = Vec::new();
        for set in table.entry_sets()? {
            offsets.push(raw.len() - bytes.len());
            if usize::from(set) >= sets.len() {
                return None;
            }
            for spec in sets.get(usize::from(set)).specs() {
                functions.get(usize::from(spec))?;
                take(&mut bytes)?;
            }
        }
        let root = schema.type__as_struct_()?;
        let mut next = 0;
        let fields = root
            .dtypes()?
            .iter()
            .map(|field| entry(field, &mut next, &offsets))
            .collect();
        (bytes.is_empty() && next + usize::from(root.nullable()) == offsets.len())
            .then_some(Self { functions, fields })
    }

    pub(super) fn decode(
        &self,
        table: fb::FileStatistics<'_>,
        path: &[FieldOrdinal],
        dtype: &DType,
        session: &VortexSession,
    ) -> Option<AggregateStats> {
        let (first, rest) = path.split_first()?;
        let mut entry = self.fields.get(first.0)?;
        for field in rest {
            let Entry::Children(children) = entry else {
                return None;
            };
            entry = children.get(field.0)?;
        }
        let Entry::Value { id, offset } = *entry else {
            return None;
        };
        let set = table
            .aggregate_sets()?
            .get(usize::from(table.entry_sets()?.get(id)));
        let mut bytes = &table.partials().map(|v| v.bytes()).unwrap_or_default()[offset..];
        let mut values = vec![];
        for spec in set.specs() {
            let raw = take(&mut bytes)?;
            let Some(f) = &self.functions[usize::from(spec)] else {
                continue;
            };
            let state = f.state_dtype(dtype)?;
            let value = ScalarValue::from_proto_bytes(raw, &state, session).ok()?;
            let partial = Scalar::try_new(state, value).ok()?;
            values.push(AggregateStat::try_from_partial(f.clone(), partial, dtype).ok()?);
        }
        Some(AggregateStats::new(values))
    }
}
