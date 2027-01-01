//! Physical leaves and Arrow to Vortex schema conversion.
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::errors::ParquetError;
use parquet::file::metadata::ParquetMetaData;
use parquet::schema::types::{SchemaDescPtr, Type as SchemaType};
use scandal::plan::FieldOrdinal;
use std::ops::Range;
use std::sync::{Arc, OnceLock};
use vortex_array::dtype::{DType, FieldName, MapDType, Nullability, StructFields};
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexError, VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

/// Converts a `ParquetError` into a `VortexError`.
#[inline]
pub(crate) fn pq_err(err: ParquetError) -> VortexError {
    vortex_err!("{err}")
}

/// Converts an Arrow [`Field`] into a Vortex [`DType`], preserving registered extension plugins
/// (`arrow.uuid`, `arrow.json`, `arrow.parquet.variant`) while recursively supporting plain
/// `DataType::FixedSizeBinary(N)` (`-> DType::Binary`) and `DataType::Map` (`-> DType::Map`)
/// even when nested inside `Struct`, `List`, `FixedSizeList`, or `Map`.
pub(crate) fn arrow_field_to_vortex_dtype(
    field: &Field,
    session: &VortexSession,
) -> VortexResult<DType> {
    let nullability: Nullability = field.is_nullable().into();
    if let Some(name) = field.extension_type_name() {
        return match session.arrow().from_arrow_field(field) {
            // Unknown fixed-width extensions still have readable binary storage.
            Err(_)
                if name != "arrow.uuid"
                    && matches!(field.data_type(), DataType::FixedSizeBinary(_)) =>
            {
                Ok(DType::Binary(nullability))
            }
            result => result,
        };
    }

    match field.data_type() {
        DataType::FixedSizeBinary(_) => Ok(DType::Binary(nullability)),
        DataType::Struct(fields) => {
            let mut names: Vec<FieldName> = Vec::with_capacity(fields.len());
            let mut dtypes: Vec<DType> = Vec::with_capacity(fields.len());
            for f in fields {
                names.push(f.name().as_str().into());
                dtypes.push(arrow_field_to_vortex_dtype(f.as_ref(), session)?);
            }
            Ok(DType::Struct(
                StructFields::new(names.into_iter().collect(), dtypes),
                nullability,
            ))
        }
        DataType::List(elem)
        | DataType::LargeList(elem)
        | DataType::ListView(elem)
        | DataType::LargeListView(elem) => Ok(DType::List(
            Arc::new(arrow_field_to_vortex_dtype(elem.as_ref(), session)?),
            nullability,
        )),
        DataType::FixedSizeList(elem, size) => {
            let sz = u32::try_from(*size)
                .map_err(|e| vortex_err!("Invalid FixedSizeList size {size}: {e}"))?;
            Ok(DType::FixedSizeList(
                Arc::new(arrow_field_to_vortex_dtype(elem.as_ref(), session)?),
                sz,
                nullability,
            ))
        }
        DataType::Map(entries, keys_sorted) => {
            vortex_ensure!(
                !entries.is_nullable(),
                "Arrow Map entries field must be non-nullable"
            );
            let DataType::Struct(fields) = entries.data_type() else {
                vortex_bail!(
                    "Arrow Map entries field must have Struct type, got {:?}",
                    entries.data_type()
                );
            };
            vortex_ensure!(
                fields.len() == 2,
                "Arrow Map entries struct must contain 2 fields, got {}",
                fields.len()
            );
            vortex_ensure!(
                !fields[0].is_nullable(),
                "Arrow Map key field must be non-nullable"
            );
            let key_dt = arrow_field_to_vortex_dtype(fields[0].as_ref(), session)?;
            let val_dt = arrow_field_to_vortex_dtype(fields[1].as_ref(), session)?;
            Ok(DType::Map(
                MapDType::try_new(key_dt, val_dt, *keys_sorted)?,
                nullability,
            ))
        }
        DataType::Dictionary(_, value_type) => arrow_field_to_vortex_dtype(
            &Field::new(
                field.name(),
                value_type.as_ref().clone(),
                field.is_nullable(),
            ),
            session,
        ),
        DataType::RunEndEncoded(_, values_field) => arrow_field_to_vortex_dtype(
            &Field::new(
                field.name(),
                values_field.data_type().clone(),
                field.is_nullable(),
            ),
            session,
        ),
        _ => session.arrow().from_arrow_field(field),
    }
}

/// Converts a top-level Arrow [`Schema`] into a non-nullable Vortex [`DType::Struct`].
pub fn arrow_schema_to_vortex_dtype(
    schema: &Schema,
    session: &VortexSession,
) -> VortexResult<DType> {
    let fields = schema.fields();
    let mut names: Vec<FieldName> = Vec::with_capacity(fields.len());
    let mut dtypes: Vec<DType> = Vec::with_capacity(fields.len());
    for f in fields {
        names.push(f.name().as_str().into());
        dtypes.push(arrow_field_to_vortex_dtype(f.as_ref(), session)?);
    }
    Ok(DType::Struct(
        StructFields::new(names.into_iter().collect(), dtypes),
        Nullability::NonNullable,
    ))
}

/// Precomputed $O(1)$ mapping between top-level Arrow/Parquet root fields (`FieldOrdinal`) and
/// contiguous physical leaf column ranges `[leaf_start..leaf_end)` in `SchemaDescriptor`.
#[derive(Clone, Debug)]
pub struct ParquetSchemaMap {
    pub(crate) signed_decimal_bytes: bool,
    parquet_schema: SchemaDescPtr,
    arrow_schema: SchemaRef,
    plain_dtype: Option<OnceLock<VortexResult<DType>>>,
    root_leaf_ranges: Arc<[Range<usize>]>,
}

impl ParquetSchemaMap {
    // PARQUET-1655. Older Arrow releases can identify themselves by the
    // independent parquet-cpp version (e.g. 1.5.1-SNAPSHOT for PyArrow 3).
    pub(crate) fn writer_compares_signed_bytes(metadata: &ParquetMetaData) -> bool {
        let Some(version) = metadata.file_metadata().created_by().and_then(|writer| {
            writer
                .strip_prefix("parquet-cpp version ")
                .or_else(|| writer.strip_prefix("parquet-cpp-arrow version "))
        }) else {
            return false;
        };
        let mut parts = version.split(['.', '-', '+', ' ']).map(str::parse::<u32>);
        matches!(parts.next(), Some(Ok(0..=3)))
            && matches!(parts.next(), Some(Ok(_)))
            && matches!(parts.next(), Some(Ok(_)))
    }

    /// Builds an $O(1)$ root-to-leaf column map from `ParquetMetaData`.
    pub fn try_new(
        metadata: &Arc<ParquetMetaData>,
        options: ArrowReaderOptions,
    ) -> VortexResult<Self> {
        let arrow_meta =
            ArrowReaderMetadata::try_new(Arc::clone(metadata), options).map_err(pq_err)?;
        let arrow_schema = Arc::clone(arrow_meta.schema());

        let parquet_schema = metadata.file_metadata().schema_descr();
        let root_fields = parquet_schema.root_schema().get_fields();
        let mut root_leaf_ranges = Vec::with_capacity(root_fields.len());

        let mut cursor = 0usize;
        for root_type in root_fields {
            let count = Self::count_leaves(root_type);
            let end = cursor.saturating_add(count);
            root_leaf_ranges.push(cursor..end);
            cursor = end;
        }

        if cursor != parquet_schema.num_columns() {
            vortex_bail!(
                "Parquet schema leaf count mismatch: counted {cursor}, descriptor has {}",
                parquet_schema.num_columns()
            );
        }

        let plain = arrow_schema
            .flattened_fields()
            .iter()
            .all(|field| field.extension_type_name().is_none());
        Ok(Self {
            signed_decimal_bytes: Self::writer_compares_signed_bytes(metadata),
            parquet_schema: metadata.file_metadata().schema_descr_ptr(),
            arrow_schema,
            plain_dtype: plain.then(OnceLock::new),
            root_leaf_ranges: Arc::from(root_leaf_ranges),
        })
    }

    pub(crate) fn parquet_schema(&self) -> &SchemaDescPtr {
        &self.parquet_schema
    }

    pub(crate) fn plain(&self) -> bool {
        self.plain_dtype.is_some()
    }

    pub(crate) fn for_writer(self: &Arc<Self>, metadata: &ParquetMetaData) -> Arc<Self> {
        let signed_decimal_bytes = Self::writer_compares_signed_bytes(metadata);
        if signed_decimal_bytes == self.signed_decimal_bytes {
            Arc::clone(self)
        } else {
            Arc::new(Self {
                signed_decimal_bytes,
                ..(**self).clone()
            })
        }
    }

    fn count_leaves(tp: &SchemaType) -> usize {
        if tp.is_primitive() {
            1
        } else {
            tp.get_fields().iter().map(|f| Self::count_leaves(f)).sum()
        }
    }

    /// Returns the Arrow `SchemaRef` (preserving `arrow.parquet.variant`, `arrow.uuid`, `arrow.json`).
    #[must_use]
    pub fn arrow_schema(&self) -> &SchemaRef {
        &self.arrow_schema
    }

    /// Extension importers belong to the binding. Only plain schemas have
    /// the same interpretation in every session.
    pub fn vortex_dtype(&self, session: &VortexSession) -> VortexResult<DType> {
        let convert = || arrow_schema_to_vortex_dtype(&self.arrow_schema, session);
        if let Some(dtype) = &self.plain_dtype {
            dtype.get_or_init(convert).clone()
        } else {
            convert()
        }
    }

    /// Returns the contiguous Parquet leaf column indices `[start..end)` for top-level `field`.
    #[must_use]
    pub fn leaf_range(&self, field: FieldOrdinal) -> Option<Range<usize>> {
        self.root_leaf_ranges.get(field.0).cloned()
    }
}
