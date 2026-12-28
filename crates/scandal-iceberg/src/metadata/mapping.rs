//! Iceberg's explicit, case-sensitive name mapping for imported data files.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use serde::{Deserialize, Deserializer, de::Error};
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
    changed_children: BTreeSet<i32>,
}

#[derive(Debug)]
struct Binding {
    id: Option<i32>,
    children: NameMapping,
}

impl NameMapping {
    // A file plan supplies root IDs. If a child was dropped and another took
    // its name and type, an identical DType cannot establish its identity.
    pub(super) fn for_files(
        explicit: Option<&Arc<Self>>,
        schema: &super::Schema,
        schemas: &[super::Schema],
    ) -> Arc<Self> {
        let mut mapping = explicit
            .cloned()
            .unwrap_or_else(|| Arc::new(Self::current(schema, schemas)));
        for field in schema.fields.iter().filter(|f| f.field_type.is_object()) {
            if schemas
                .iter()
                .flat_map(|s| &s.fields)
                .any(|old| old.id == field.id && old.field_type != field.field_type)
            {
                Arc::make_mut(&mut mapping)
                    .changed_children
                    .insert(field.id);
            }
        }
        mapping
    }

    // A reused name cannot identify an ID-less file. Omit it, like an old
    // name lost to a rename, so physical_ids requires an explicit mapping.
    fn current(schema: &super::Schema, schemas: &[super::Schema]) -> Self {
        let mut ids = BTreeMap::new();
        for field in schemas.iter().flat_map(|s| &s.fields) {
            let id = ids.entry(&field.name).or_insert(Some(field.id));
            if *id != Some(field.id) {
                *id = None;
            }
        }
        let names = schema
            .fields
            .iter()
            .filter_map(|f| {
                let id = (*ids.get(&f.name)?)?;
                Some((
                    f.name.clone(),
                    Arc::new(Binding {
                        id: Some(id),
                        children: Self::default(),
                    }),
                ))
            })
            .collect();
        Self {
            names,
            ..Self::default()
        }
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
                if mapping.is_some_and(|m| m.changed_children.contains(&embedded)) {
                    vortex_bail!(
                        "cannot establish evolved nested Iceberg field IDs for {}",
                        fields.names()[i]
                    );
                }
                continue;
            }
            let name = &fields.names()[i];
            let binding = mapping
                .and_then(|m| m.names.get(name.as_ref()))
                .ok_or_else(|| {
                    vortex_err!("missing Iceberg field ID or explicit name mapping for {name}")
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
