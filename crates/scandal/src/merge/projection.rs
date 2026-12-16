//! The same physical slots and output schema apply to every window, including
//! windows that pass through without ever decoding their keys.

use vortex_array::ArrayRef;
use vortex_array::dtype::{DType, FieldNames};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::kernel::CompositeKeySpec;
use crate::plan::{ColumnSelection, Field, FieldMask, FieldMaskOps, FieldOrdinal};

use super::key::MergeKey;

#[derive(Debug)]
pub(super) struct MergeProjection {
    pub keys: Vec<FieldOrdinal>,
    pub key_mask: ColumnSelection,
    key_types: Vec<DType>,
    pub encoding_slots: Vec<usize>,
    pub payload: Vec<FieldOrdinal>,
    pub payload_mask: ColumnSelection,
    pub payload_positions: Vec<usize>,
    pub key_positions: Vec<usize>,
    pub projected_keys: Vec<(usize, usize)>,
    pub names: Option<FieldNames>,
    pub dtypes: Vec<DType>,
    pub struct_nullable: bool,
    pub full: bool,
    pub uniform: bool,
}

impl MergeProjection {
    pub fn new(leading: FieldOrdinal, spec: Option<&CompositeKeySpec>) -> Self {
        let mut keys = vec![leading];
        let mut encoding_slots = Vec::new();
        if let Some(spec) = spec {
            for column in spec.columns() {
                let slot = keys
                    .iter()
                    .position(|&id| id == column.field)
                    .unwrap_or_else(|| {
                        keys.push(column.field);
                        keys.len() - 1
                    });
                encoding_slots.push(slot);
            }
        }
        Self {
            key_mask: ColumnSelection::from_indices(keys.clone()),
            key_types: Vec::new(),
            keys,
            encoding_slots,
            payload: Vec::new(),
            payload_mask: ColumnSelection::from_indices(Vec::new()),
            payload_positions: Vec::new(),
            key_positions: Vec::new(),
            projected_keys: Vec::new(),
            names: None,
            dtypes: Vec::new(),
            struct_nullable: false,
            full: true,
            uniform: true,
        }
    }

    pub fn bind<'a, K: MergeKey>(
        &mut self,
        mask: &ColumnSelection,
        mut schemas: impl Iterator<Item = &'a DType>,
    ) -> VortexResult<()> {
        let Some(first) = schemas.next() else {
            return Ok(());
        };
        let output = Self::resolve(mask, first)?;
        let fields = first.as_struct_fields_opt();
        for &id in &self.keys {
            let dtype = Self::field(first, id)?;
            if !K::accepts_dtype(&dtype) {
                vortex_bail!(
                    "Merge key field {} has type {dtype}, incompatible with {}",
                    id.0,
                    std::any::type_name::<K>()
                );
            }
            self.key_types.push(dtype);
        }
        let mut names = Vec::new();
        for (pos, &id) in output.iter().enumerate() {
            self.dtypes.push(Self::field(first, id)?);
            if let Some(fields) = fields {
                names.push(
                    fields
                        .field_name(id.0)
                        .cloned()
                        .ok_or_else(|| vortex_err!("Missing merge field name at index {}", id.0))?,
                );
            }
            if let Some(slot) = self.keys.iter().position(|&key| key == id) {
                self.projected_keys.push((slot, pos));
                self.key_positions.push(pos);
            } else {
                self.payload.push(id);
                self.payload_positions.push(pos);
            }
        }
        self.names = fields.map(|_| names.into_iter().collect());
        self.payload_mask = ColumnSelection::from_indices(self.payload.clone());

        for schema in std::iter::once(first).chain(schemas) {
            FieldMaskOps::check_names(schema)?;
            let other = schema.as_struct_fields_opt();
            if fields.is_some() != other.is_some() {
                vortex_bail!("Cannot merge scalar and struct runs");
            }
            let width = other.map_or(1, |sf| sf.nfields());
            if mask.is_all() && width != output.len() {
                vortex_bail!("Inconsistent merge field count");
            }
            self.full &= width == output.len();
            self.uniform &= first.is_nullable() == schema.is_nullable();
            // Parent validity has its own winner mask. Child validity, including
            // that of a scalar root, is encoded by the output dtype itself.
            self.struct_nullable |= other.is_some() && schema.is_nullable();
            for &id in self.keys.iter().chain(&self.payload) {
                if fields.and_then(|sf| sf.field_name(id.0))
                    != other.and_then(|sf| sf.field_name(id.0))
                    || Self::field(first, id)? != Self::field(schema, id)?
                {
                    vortex_bail!("Inconsistent merge field {} in run schema {schema}", id.0);
                }
            }
        }
        Ok(())
    }

    pub fn validate_keys(&self, columns: &[Vec<ArrayRef>], rows: u64) -> VortexResult<()> {
        for (slot, chunks) in columns.iter().enumerate() {
            Self::validate_chunks(self.keys[slot], &self.key_types[slot], chunks, rows)?;
        }
        Ok(())
    }

    pub fn validate_payload(
        &self,
        slot: usize,
        chunks: &[ArrayRef],
        rows: u64,
    ) -> VortexResult<()> {
        let dtype = &self.dtypes[self.payload_positions[slot]];
        Self::validate_chunks(self.payload[slot], dtype, chunks, rows)
    }

    fn validate_chunks(
        field: FieldOrdinal,
        dtype: &DType,
        chunks: &[ArrayRef],
        rows: u64,
    ) -> VortexResult<()> {
        let expected = usize::try_from(rows)
            .map_err(|_| vortex_err!("Merge window exceeds addressable rows"))?;
        let mut decoded = 0_usize;
        for chunk in chunks {
            if chunk.dtype() != dtype {
                vortex_bail!(
                    "Merge field {} decoded as {}, expected {dtype}",
                    field.0,
                    chunk.dtype()
                );
            }
            decoded = decoded
                .checked_add(chunk.len())
                .ok_or_else(|| vortex_err!("Merge column length overflow"))?;
        }
        if decoded != expected {
            vortex_bail!("Merge field {} must cover all {expected} rows", field.0);
        }
        Ok(())
    }

    fn field(dtype: &DType, id: FieldOrdinal) -> VortexResult<DType> {
        match dtype {
            DType::Struct(fields, _) => fields.field_by_index(id.0),
            _ if id.0 == 0 => Some(dtype.clone()),
            _ => None,
        }
        .ok_or_else(|| vortex_err!("Missing merge field {}", id.0))
    }

    fn resolve(mask: &ColumnSelection, dtype: &DType) -> VortexResult<Vec<FieldOrdinal>> {
        let fields = dtype.as_struct_fields_opt();
        let ids = if let Some(ids) = mask.indices() {
            ids.to_vec()
        } else if let Some(paths) = mask.field_masks() {
            let mut ids = Vec::with_capacity(paths.len());
            for path in paths {
                let (FieldMask::Exact(path) | FieldMask::Prefix(path)) = path else {
                    vortex_bail!("Unexpected wildcard in merge field selection");
                };
                let [Field::Name(name)] = path.parts() else {
                    vortex_bail!("Merge requires whole top-level fields");
                };
                let index = fields
                    .and_then(|sf| sf.find(name))
                    .ok_or_else(|| vortex_err!("Missing merge field {name}"))?;
                ids.push(FieldOrdinal(index));
            }
            ids.sort_unstable();
            ids.dedup();
            ids
        } else {
            (0..fields.map_or(1, |sf| sf.nfields()))
                .map(FieldOrdinal)
                .collect()
        };
        if fields.is_none() && ids != [FieldOrdinal(0)] {
            vortex_bail!("Scalar merge must project its only field");
        }
        Ok(ids)
    }
}
