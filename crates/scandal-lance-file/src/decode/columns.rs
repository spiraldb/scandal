//! Lower projected fields to Lance schedulers in physical column order.

use arrow58::datatypes::DataType;
use futures::future::BoxFuture;
use lance_core::datatypes::{Field, validate_fixed_size_list_dimensions};
use lance_encoding::{
    compression::DefaultDecompressionStrategy,
    decoder::{
        ColumnInfo, FilterExpression, PageEncoding, SchedulerContext, StructuralFieldScheduler,
        StructuralSchedulingJob,
    },
    encodings::logical::{
        fixed_size_list::StructuralFixedSizeListScheduler, list::StructuralListScheduler,
        map::StructuralMapScheduler, primitive::StructuralPrimitiveFieldScheduler,
        r#struct::StructuralStructScheduler,
    },
    format::{metadata::page_layout::Layout, pb23::value_plane::Codec},
};
use scandal::plan::RowSet;
use std::{ops::Range, sync::Arc};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::external;

type Scheduler = Box<dyn StructuralFieldScheduler>;

pub(super) struct Columns(std::vec::IntoIter<Arc<ColumnInfo>>);

impl Columns {
    pub(super) fn project(
        fields: &[Field],
        infos: Vec<Arc<ColumnInfo>>,
    ) -> VortexResult<Vec<Scheduler>> {
        let mut columns = Self(infos.into_iter());
        let children = fields
            .iter()
            .map(|field| columns.field(field))
            .collect::<VortexResult<_>>()?;
        vortex_ensure!(columns.0.len() == 0, "Unused Lance physical columns");
        Ok(children)
    }

    // A blob descriptor can also be stored as ordinary struct children.
    fn blob_page(&self, field: &Field) -> bool {
        field.is_blob()
            && self.0.as_slice().first().is_some_and(|column| {
                column.page_infos.iter().any(|page| {
                    matches!(&page.encoding, PageEncoding::Structural(layout)
                    if matches!(&layout.layout, Some(Layout::BlobLayout(_))))
                })
            })
    }

    fn field(&mut self, field: &Field) -> VortexResult<Scheduler> {
        let dtype = field.data_type();
        validate_fixed_size_list_dimensions(&field.name, &dtype).map_err(external)?;
        match dtype {
            DataType::Struct(fields) if !field.is_packed_struct() && !self.blob_page(field) => {
                let children = field
                    .children
                    .iter()
                    .map(|child| self.field(child))
                    .collect::<VortexResult<_>>()?;
                Ok(Box::new(StructuralStructScheduler::new(children, fields)))
            }
            DataType::List(_) | DataType::LargeList(_) => {
                Ok(Box::new(StructuralListScheduler::new(self.child(field)?)))
            }
            DataType::FixedSizeList(inner, dimension)
                if matches!(inner.data_type(), DataType::Struct(_)) =>
            {
                Ok(Box::new(StructuralFixedSizeListScheduler::new(
                    self.child(field)?,
                    dimension,
                )))
            }
            DataType::Map(_, sorted) => {
                vortex_ensure!(!sorted, "Lance sorted map keys are unsupported");
                Ok(Box::new(StructuralMapScheduler::new(self.child(field)?)))
            }
            _ => {
                let column = self
                    .0
                    .next()
                    .ok_or_else(|| vortex_err!("Missing Lance column for {}", field.name))?;
                let indexed = IndexedGuard::pages(&column)?;
                // Enabling Lance's FullZip cache eagerly reads an entire index,
                // even for a whole page. Request just the required endpoints
                // regardless of Scandal's capacity for required page metadata.
                let cache_repetition_index = false;
                let inner = StructuralPrimitiveFieldScheduler::try_new_lazy(
                    column,
                    Arc::new(DefaultDecompressionStrategy {}),
                    cache_repetition_index,
                    field,
                )
                .map_err(external)?;
                if indexed.is_empty() {
                    Ok(Box::new(inner))
                } else {
                    Ok(Box::new(IndexedGuard { inner, indexed }))
                }
            }
        }
    }

    fn child(&mut self, field: &Field) -> VortexResult<Scheduler> {
        let [child] = field.children.as_slice() else {
            return Err(vortex_err!(
                "Expected a single child for Lance field {}",
                field.name
            ));
        };
        self.field(child)
    }
}

// Lance 14 spawns Tokio tasks for indexed sparse dictionaries. Check at
// initialize so parent schedulers have already mapped the selected ranges
// into leaf coordinates (notably for fixed-size lists of structs).
#[derive(Debug)]
struct IndexedGuard {
    inner: StructuralPrimitiveFieldScheduler,
    indexed: RowSet,
}

impl IndexedGuard {
    fn pages(column: &ColumnInfo) -> VortexResult<RowSet> {
        let mut indexed = Vec::new();
        let mut start = 0u64;
        for page in column.page_infos.iter() {
            let end = start
                .checked_add(page.num_rows)
                .ok_or_else(|| vortex_err!("Lance page row count overflow"))?;
            if let PageEncoding::Planar(layout) = &page.encoding
                && layout.sparse().is_some()
                && matches!(
                    layout.values.as_ref().and_then(|v| v.codec.as_ref()),
                    Some(Codec::Indexed(_))
                )
            {
                indexed.push(start..end);
            }
            start = end;
        }
        Ok(RowSet::from_ranges(indexed))
    }
}

impl StructuralFieldScheduler for IndexedGuard {
    fn initialize<'a>(
        &'a mut self,
        ranges: Option<&'a [Range<u64>]>,
        filter: &'a FilterExpression,
        context: &'a SchedulerContext,
    ) -> BoxFuture<'a, lance_core::Result<()>> {
        if ranges.is_none_or(|ranges| {
            ranges
                .iter()
                .any(|r| self.indexed.overlaps_range(r.clone()))
        }) {
            return Box::pin(async {
                Err(lance_core::Error::not_supported(
                    "Lance v2.3 indexed sparse dictionaries require Tokio",
                ))
            });
        }
        self.inner.initialize(ranges, filter, context)
    }

    fn schedule_ranges<'a>(
        &'a self,
        ranges: &[Range<u64>],
        filter: &FilterExpression,
    ) -> lance_core::Result<Box<dyn StructuralSchedulingJob + 'a>> {
        self.inner.schedule_ranges(ranges, filter)
    }
}
