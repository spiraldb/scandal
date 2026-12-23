//! Drive the v2.0 logical page decoder directly. Its messages contain a
//! decoder tree, with each child identified by a path from the root.

use std::{ops::Range, sync::Arc};

use arrow58::{datatypes::DataType, record_batch::RecordBatch};
use futures::stream;
use lance_core::{
    cache::LanceCache,
    datatypes::{Field, Schema},
};
use lance_encoding::{
    EncodingsIo,
    decoder::{
        ColumnInfo, DecodeBatchScheduler, DecoderConfig, DecoderPlugins, FilterExpression,
        MessageType, PageEncoding,
    },
    format::pb::{
        self, array_encoding::ArrayEncoding, column_encoding::ColumnEncoding, nullable::Nullability,
    },
};
use scandal::{io::DecodePlan, plan::IoContext};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::{decode::collect, external};

// Lance 14 starts runtime tasks inside several physical schedulers (binary,
// dictionary, packed struct) and the logical list scheduler. Check every
// branch before scheduling, including the validity and nested value streams.
fn supported(encoding: &pb::ArrayEncoding) -> bool {
    match &encoding.array_encoding {
        Some(
            ArrayEncoding::Flat(_)
            | ArrayEncoding::Bitpacked(_)
            | ArrayEncoding::BitpackedForNonNeg(_),
        ) => true,
        Some(ArrayEncoding::Nullable(nullable)) => match &nullable.nullability {
            Some(Nullability::NoNulls(data)) => data.values.as_deref().is_some_and(supported),
            Some(Nullability::SomeNulls(data)) => {
                data.validity.as_deref().is_some_and(supported)
                    && data.values.as_deref().is_some_and(supported)
            }
            Some(Nullability::AllNulls(_)) => true,
            None => false,
        },
        Some(ArrayEncoding::FixedSizeList(list)) => list.items.as_deref().is_some_and(supported),
        Some(ArrayEncoding::FixedSizeBinary(binary)) => {
            binary.bytes.as_deref().is_some_and(supported)
        }
        _ => false,
    }
}

fn primitive(dtype: &DataType) -> bool {
    match dtype {
        DataType::FixedSizeList(inner, _) => primitive(inner.data_type()),
        DataType::Boolean | DataType::Null | DataType::FixedSizeBinary(_) => true,
        _ => dtype.is_primitive(),
    }
}

fn validate(
    field: &Field,
    columns: &mut std::slice::Iter<'_, Arc<ColumnInfo>>,
) -> VortexResult<()> {
    let column = columns
        .next()
        .ok_or_else(|| vortex_err!("Missing Lance v2.0 column for {}", field.name))?;
    let dtype = field.data_type();
    let header = matches!(dtype, DataType::Struct(_));
    vortex_ensure!(
        (header
            || primitive(&dtype)
            || matches!(
                dtype,
                DataType::Binary | DataType::LargeBinary | DataType::Utf8 | DataType::LargeUtf8
            ))
            && matches!(
                column.encoding.column_encoding,
                Some(ColumnEncoding::Values(_))
            )
            && !column.page_infos.is_empty()
            && (!header || column.page_infos.len() == 1),
        "Unsupported Lance v2.0 column for field {}",
        field.name
    );
    for page in column.page_infos.iter() {
        let PageEncoding::Legacy(encoding) = &page.encoding else {
            return Err(vortex_err!("Expected Lance v2.0 page for {}", field.name));
        };
        let valid = if header {
            matches!(encoding.array_encoding, Some(ArrayEncoding::Struct(_)))
        } else {
            supported(encoding)
        };
        vortex_ensure!(
            valid,
            "Unsupported Lance v2.0 page encoding for field {}",
            field.name
        );
    }
    if header {
        for child in &field.children {
            validate(child, columns)?;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn decode(
    schema: &Schema,
    infos: Vec<Arc<ColumnInfo>>,
    ranges: &[Range<u64>],
    rows: u64,
    reads: Arc<dyn EncodingsIo>,
    cache: Arc<LanceCache>,
    io: &mut IoContext<'_>,
    plan: DecodePlan,
) -> VortexResult<Vec<RecordBatch>> {
    let mut columns = infos.iter();
    for field in &schema.fields {
        validate(field, &mut columns)?;
    }
    vortex_ensure!(
        !infos.is_empty() && columns.len() == 0,
        "Unexpected Lance v2.0 column count"
    );
    // Lance creates a synthetic struct header for the selection. Its v2.0
    // scheduler requires a single header page. Physical ranges stay absolute.
    vortex_ensure!(
        (1..=u64::from(u32::MAX)).contains(&rows),
        "Lance v2.0 requires 1 to u32::MAX selected rows"
    );
    let indices = (0..u32::try_from(infos.len())?).collect::<Vec<_>>();
    let filter = FilterExpression::no_filter();
    let mut scheduler = DecodeBatchScheduler::try_new(
        schema,
        &indices,
        &infos,
        &vec![],
        rows,
        Arc::new(DecoderPlugins {}),
        Arc::clone(&reads),
        cache,
        &filter,
        &DecoderConfig {
            cache_repetition_index: false,
            validate_on_decode: true,
            inline_scheduling: Some(true),
        },
    )
    .await
    .map_err(external)?;
    let messages = scheduler
        .schedule_ranges_to_vec(ranges, &filter, reads, None)
        .map_err(external)?;
    let mut decoders = messages.into_iter().flat_map(|message| message.decoders);
    let Some(MessageType::DecoderReady(first)) = decoders.next() else {
        return Err(vortex_err!("Missing Lance v2.0 root decoder"));
    };
    let mut root = first.decoder;
    vortex_ensure!(
        first.path.is_empty() && root.num_rows() == rows,
        "Invalid Lance v2.0 root decoder"
    );
    for message in decoders {
        let MessageType::DecoderReady(child) = message else {
            return Err(vortex_err!("Expected Lance v2.0 child decoder"));
        };
        vortex_ensure!(!child.path.is_empty(), "Duplicate Lance v2.0 root decoder");
        root.accept_child(child).map_err(external)?;
    }

    let size = u64::from(plan.batch_rows());
    let tasks = stream::try_unfold((root, size), |(mut root, size)| async move {
        let count = size.min(root.rows_left());
        if count == 0 {
            return Ok(None);
        }
        // wait_for_loaded takes the last required zero-based row index.
        root.wait_for_loaded(root.rows_drained() + count - 1)
            .await
            .map_err(external)?;
        // A fixed-width physical stream may still produce Utf8 or Binary
        // with i32 offsets. Bound concatenation across page boundaries.
        let limit = root
            .max_rows_to_drain(count, i32::MAX as u64)
            .map_err(external)?;
        vortex_ensure!(
            limit.rows > 0,
            "Lance v2.0 row exceeds Arrow offset capacity"
        );
        let task = root.drain(limit.rows).map_err(external)?;
        Ok(Some((task, (root, size))))
    });
    collect(tasks, io, plan).await
}

#[cfg(test)]
mod tests {
    use std::{num::NonZeroU32, sync::Arc};

    use arrow58::{
        array::AsArray,
        datatypes::{DataType, Field, Schema as ArrowSchema, UInt8Type},
    };
    use bytes::Bytes;
    use futures::FutureExt;
    use lance_core::{cache::LanceCache, datatypes::Schema};
    use lance_encoding::{
        BufferScheduler,
        decoder::{ColumnInfo, PageEncoding, PageInfo},
        format::{
            ProtobufUtils as Encoding,
            pb::{self, column_encoding::ColumnEncoding},
        },
    };
    use scandal::{
        io::{IoLimits, IoScheduler},
        plan::IoContext,
    };
    use vortex_error::{VortexResult, vortex_err};

    use super::{decode, supported};
    use crate::{external, schema_dtype};

    #[test]
    fn sparse_selection_above_u32_uses_one_root_header() -> VortexResult<()> {
        let schema = Schema::try_from(&ArrowSchema::new(vec![Field::new(
            "n",
            DataType::UInt8,
            true,
        )]))
        .map_err(external)?;
        // The prefix has no buffers. Only the last four values need storage.
        let prefix = u64::from(u32::MAX);
        let pages = [
            PageInfo {
                num_rows: prefix,
                priority: 0,
                encoding: PageEncoding::Legacy(Encoding::basic_all_null_encoding()),
                buffer_offsets_and_sizes: Arc::new([]),
            },
            PageInfo {
                num_rows: 4,
                priority: 0,
                encoding: PageEncoding::Legacy(Encoding::basic_no_null_encoding(
                    Encoding::flat_encoding(8, 0, None),
                )),
                buffer_offsets_and_sizes: Arc::new([(0, 4)]),
            },
        ];
        let column = ColumnInfo::new(
            0,
            Arc::new(pages),
            vec![],
            pb::ColumnEncoding {
                column_encoding: Some(ColumnEncoding::Values(())),
            },
        );
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let scope = scheduler.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
        let plan = io.plan_decodes(2, &schema_dtype(&schema)?, NonZeroU32::MAX);
        let batches = decode(
            &schema,
            vec![Arc::new(column)],
            &[prefix + 1..prefix + 2, prefix + 3..prefix + 4],
            2,
            Arc::new(BufferScheduler::new(Bytes::from_static(&[10, 11, 12, 13]))),
            Arc::new(LanceCache::no_cache()),
            &mut io,
            plan,
        )
        .now_or_never()
        .ok_or_else(|| vortex_err!("Expected in-memory decode to finish immediately"))??;
        assert_eq!(
            batches[0]
                .column(0)
                .as_primitive::<UInt8Type>()
                .values()
                .as_ref(),
            &[11, 13]
        );
        Ok(())
    }

    #[test]
    fn checks_nested_value_and_validity_schedulers() {
        let flat = Encoding::flat_encoding(8, 0, None);
        let validity = Encoding::flat_encoding(1, 1, None);
        let binary = Encoding::binary(flat.clone(), flat.clone(), 0);
        let dictionary = Encoding::dict_encoding(flat.clone(), flat.clone(), 1);
        let nested = |mask, values| {
            Encoding::basic_some_null_encoding(mask, Encoding::fsl_encoding(4, values, false))
        };
        assert!(supported(&nested(validity.clone(), flat.clone())));
        assert!(!supported(&nested(validity, dictionary)));
        assert!(!supported(&nested(binary, flat)));
    }
}
