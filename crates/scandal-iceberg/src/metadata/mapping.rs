//! Iceberg's explicit, case-sensitive name mapping for imported data files.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use serde::{Deserialize, Deserializer, de::Error};
use serde_json::Value;
use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

#[derive(Clone, Debug, Default, Deserialize)]
pub(super) struct Properties {
    #[serde(
        default,
        rename = "schema.name-mapping.default",
        deserialize_with = "mapping"
    )]
    pub mapping: Option<Arc<NameMapping>>,
}

fn mapping<'de, D: Deserializer<'de>>(input: D) -> Result<Option<Arc<NameMapping>>, D::Error> {
    let json = String::deserialize(input)?;
    NameMapping::parse(&json)
        .map(|mapping| Some(Arc::new(mapping)))
        .map_err(D::Error::custom)
}

#[derive(Deserialize)]
struct MappedField {
    #[serde(rename = "field-id")]
    id: Option<i32>,
    names: Vec<String>,
    #[serde(default)]
    fields: Vec<MappedField>,
}

/// Case-sensitive physical aliases. Dots are literal characters within a name.
#[derive(Clone, Debug, Default)]
pub struct NameMapping {
    names: BTreeMap<String, Arc<Binding>>,
    child_ids: BTreeMap<i32, Vec<i32>>,
}

#[derive(Debug)]
struct Binding {
    id: Option<i32>,
    children: NameMapping,
}

// Iceberg numbers struct fields, list elements, map keys and map values in
// one namespace. Names, on the other hand, are local to their parent.
fn visit_children<'a>(
    parent: i32,
    ty: &'a Value,
    visit: &mut impl FnMut(i32, &'a str, i32) -> Option<()>,
) -> Option<()> {
    let mut child = |name, id: &Value, ty| {
        let id = i32::try_from(id.as_i64()?).ok().filter(|&id| id > 0)?;
        visit(parent, name, id)?;
        visit_children(id, ty, visit)
    };
    match ty["type"].as_str() {
        Some("struct") => {
            for f in ty["fields"].as_array()? {
                child(f["name"].as_str()?, &f["id"], &f["type"])?;
            }
        }
        Some("list") => child("element", &ty["element-id"], &ty["element"])?,
        Some("map") => {
            child("key", &ty["key-id"], &ty["key"])?;
            child("value", &ty["value-id"], &ty["value"])?;
        }
        _ if ty.is_string() => {}
        _ => return None,
    }
    Some(())
}

impl super::TableMetadata {
    // The parser checked schema IDs for uniqueness. Prove that every schema
    // and allocated field ID is present before trusting current names.
    fn stable_names(&self) -> Option<()> {
        let last = self.last_column_id?;
        let mut by_id = BTreeMap::new();
        let mut by_name = BTreeMap::new();
        let mut record = |parent, name, id| {
            let path = (parent, name);
            (id <= last
                && *by_id.entry(id).or_insert(path) == path
                && *by_name.entry(path).or_insert(id) == id)
                .then_some(())
        };
        for schema in &self.schemas {
            if usize::try_from(schema.schema_id).ok()? >= self.schemas.len() {
                return None;
            }
            for f in &schema.fields {
                record(0, f.name.as_str(), f.id)?;
                visit_children(f.id, &f.field_type, &mut record)?;
            }
        }
        (by_id.len() == usize::try_from(last).ok()?).then_some(())
    }
}

impl NameMapping {
    pub(super) fn for_files(
        table: &super::TableMetadata,
        schema: &super::Schema,
    ) -> VortexResult<Arc<Self>> {
        let mut mapping = table.properties.mapping.clone().unwrap_or_default();
        let current = table.properties.mapping.is_none() && table.stable_names().is_some();
        for field in &schema.fields {
            if current {
                Arc::make_mut(&mut mapping).names.insert(
                    field.name.clone(),
                    Arc::new(Binding {
                        id: Some(field.id),
                        children: Self::default(),
                    }),
                );
            }
            if field.field_type.is_object() {
                let mut ids = Vec::new();
                visit_children(field.id, &field.field_type, &mut |_, _, id| {
                    ids.push(id);
                    Some(())
                })
                .ok_or_else(|| vortex_err!("invalid nested Iceberg field {}", field.name))?;
                Arc::make_mut(&mut mapping).child_ids.insert(field.id, ids);
            }
        }
        Ok(mapping)
    }

    /// A matching root ID and logical type do not prove child identity.
    /// Remapping a root as a unit requires its descendants in schema order.
    pub fn check_children(&self, root: i32, physical: &[Option<i32>]) -> VortexResult<()> {
        if let Some(expected) = self.child_ids.get(&root)
            && !expected
                .iter()
                .copied()
                .map(Some)
                .eq(physical.iter().copied())
        {
            vortex_bail!("nested Iceberg field IDs disagree for field {root}");
        }
        Ok(())
    }

    /// Parse the JSON array stored in `schema.name-mapping.default`.
    pub fn parse(json: &str) -> VortexResult<Self> {
        let fields = serde_json::from_str(json)
            .map_err(|e| vortex_err!("invalid Iceberg name mapping: {e}"))?;
        Self::build(fields, &mut BTreeSet::new())
    }

    fn build(fields: Vec<MappedField>, ids: &mut BTreeSet<i32>) -> VortexResult<Self> {
        let mut mapping = Self::default();
        for field in fields {
            if let Some(id) = field.id
                && (id <= 0 || !ids.insert(id))
            {
                vortex_bail!("invalid or duplicate Iceberg mapped field ID {id}");
            }
            let binding = Arc::new(Binding {
                id: field.id,
                children: Self::build(field.fields, ids)?,
            });
            for name in field.names {
                if mapping
                    .names
                    .insert(name.clone(), Arc::clone(&binding))
                    .is_some()
                {
                    vortex_bail!("ambiguous Iceberg name mapping for {name}");
                }
            }
        }
        Ok(mapping)
    }

    pub fn field_id(&self, name: &str) -> Option<i32> {
        self.names.get(name)?.id
    }
    pub fn children(&self, name: &str) -> Option<&Self> {
        Some(&self.names.get(name)?.children)
    }

    pub fn physical_ids(
        mapping: Option<&Self>,
        dtype: &DType,
        embedded: Option<Vec<Option<i32>>>,
        has_identity: impl Fn(i32) -> bool,
    ) -> VortexResult<Vec<Option<i32>>> {
        let fields = dtype
            .as_struct_fields_opt()
            .ok_or_else(|| vortex_err!("expected a physical Iceberg struct"))?;
        let mut ids = embedded.unwrap_or_else(|| vec![None; fields.nfields()]);
        if ids.len() != fields.nfields() {
            vortex_bail!("Iceberg physical field ID count mismatch");
        }
        for (i, id) in ids.iter_mut().enumerate() {
            if let Some(embedded) = *id {
                if embedded <= 0 {
                    vortex_bail!(
                        "invalid embedded Iceberg field ID {embedded} for {}",
                        fields.names()[i]
                    );
                }
                continue;
            }
            let name = &fields.names()[i];
            let binding = mapping
                .and_then(|m| m.names.get(name.as_ref()))
                .ok_or_else(|| {
                    vortex_err!(
                        "missing Iceberg field ID for {name}, provide schema.name-mapping.default"
                    )
                })?;
            // A mapped name with no field-id explicitly identifies an ignored extra.
            let Some(mapped) = binding.id else {
                continue;
            };
            // Only embedded IDs outrank identity partition values. A name
            // mapping cannot shadow a partition constant with the same ID.
            if has_identity(mapped) {
                continue;
            }
            // The top-level FieldSource contract cannot certify child identities.
            if fields
                .field_by_index(i)
                .is_some_and(|dtype| dtype.is_nested())
            {
                vortex_bail!("cannot establish nested Iceberg field IDs for {name}");
            }
            *id = Some(mapped);
        }
        Ok(ids)
    }
}
