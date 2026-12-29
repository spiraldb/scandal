//! Iceberg's explicit, case-sensitive name mapping for imported data files.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use scandal::plan::{Names, Plan, SchemaEvolution};
use serde::{Deserialize, Deserializer, de::Error};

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
    names: BTreeMap<i32, BTreeMap<String, Option<i32>>>,
}

impl super::Field {
    fn visit(
        &self,
        parent: i32,
        record: &mut impl FnMut(i32, String, i32) -> Option<()>,
    ) -> Option<()> {
        record(parent, self.name.clone(), self.id)?;
        for child in self.children().ok()? {
            child.visit(self.id, record)?;
        }
        Some(())
    }
}

impl super::TableMetadata {
    // The parser checked schema IDs for uniqueness. Prove that every schema
    // and allocated field ID is present before trusting current names.
    fn stable_names(&self) -> Option<NameMapping> {
        let last = self.last_column_id?;
        let mut by_id = BTreeMap::new();
        let mut by_name = BTreeMap::new();
        let mut record = |parent, name: String, id| {
            let path = (parent, name);
            (id <= last
                && *by_id.entry(id).or_insert_with(|| path.clone()) == path
                && *by_name.entry(path).or_insert(id) == id)
                .then_some(())
        };
        for schema in &self.schemas {
            if usize::try_from(schema.schema_id).ok()? >= self.schemas.len() {
                return None;
            }
            for f in &schema.fields {
                f.visit(0, &mut record)?;
            }
        }
        if by_id.len() != usize::try_from(last).ok()? {
            return None;
        }
        let mut mapping = NameMapping::default();
        for ((parent, name), id) in by_name {
            mapping
                .names
                .entry(parent)
                .or_default()
                .insert(name, Some(id));
        }
        Some(mapping)
    }
}

impl NameMapping {
    pub(super) fn for_files(table: &super::TableMetadata) -> Arc<Self> {
        table
            .properties
            .mapping
            .clone()
            .unwrap_or_else(|| Arc::new(table.stable_names().unwrap_or_default()))
    }

    pub(crate) fn bind(
        &self,
        file: &Arc<Plan>,
        table: &SchemaEvolution,
    ) -> VortexResult<Arc<Plan>> {
        table.bind_with(file, Names::Exact, &[], |parent, name, id| {
            self.physical_id(parent.unwrap_or_default(), name, id, |id| {
                table.missing_default(id).is_some()
            })
        })
    }

    pub(super) fn physical_id(
        &self,
        parent: i32,
        name: &str,
        embedded: Option<i32>,
        has_identity: impl Fn(i32) -> bool,
    ) -> VortexResult<Option<i32>> {
        if let Some(id) = embedded {
            if id <= 0 {
                vortex_bail!("invalid embedded Iceberg field ID {id} for {name}")
            }
            return Ok(Some(id));
        }
        let id = self
            .names
            .get(&parent)
            .and_then(|fields| fields.get(name))
            .ok_or_else(|| {
                vortex_err!(
                    "missing Iceberg field ID for {name}, provide schema.name-mapping.default"
                )
            })?;
        // Only an embedded ID outranks an identity partition.
        Ok(id.filter(|&i| !has_identity(i)))
    }

    /// Parse the JSON array stored in `schema.name-mapping.default`.
    pub fn parse(json: &str) -> VortexResult<Self> {
        let fields = serde_json::from_str(json)
            .map_err(|e| vortex_err!("invalid Iceberg name mapping: {e}"))?;
        let mut mapping = Self::default();
        mapping.add(0, fields, &mut BTreeSet::new())?;
        Ok(mapping)
    }

    fn add(
        &mut self,
        parent: i32,
        fields: Vec<MappedField>,
        ids: &mut BTreeSet<i32>,
    ) -> VortexResult<()> {
        for field in fields {
            if let Some(id) = field.id {
                if id <= 0 || !ids.insert(id) {
                    vortex_bail!("invalid or duplicate Iceberg mapped field ID {id}")
                }
                self.add(id, field.fields, ids)?;
            }
            for name in field.names {
                if self
                    .names
                    .entry(parent)
                    .or_default()
                    .insert(name.clone(), field.id)
                    .is_some()
                {
                    vortex_bail!("ambiguous Iceberg name mapping for {name}");
                }
            }
        }
        Ok(())
    }
}
