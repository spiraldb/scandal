//! Only the trailer, offset directory and schema are mandatory at open.
//! Column messages are independent dependencies of the fields that use them.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use lance_core::datatypes::{Field, Schema};
use lance_encoding::{
    decoder::{ColumnInfo, PageEncoding},
    encoder::EncodedBatch,
};
use lance_file::{
    datatypes::{Fields, FieldsWithMeta},
    format::{MAGIC, pb},
    reader::EncodedBatchReaderExt,
    version::ConcreteFileVersion,
    versions::physical_column_count,
};
use prost::Message;
use scandal::{format::FooterLayout, io::ObjectId, plan::IoContext};
use std::{ops::Range, sync::Arc};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::{external, io::fetch};

pub(crate) const LAYOUT: FooterLayout = FooterLayout::Transfer { minimum: 40 };

#[derive(Debug)]
pub(crate) struct Directory {
    pub version: ConcreteFileVersion,
    pub rows: u64,
    pub data_end: u64,
    pub columns: Vec<Range<u64>>,
    tail_start: u64,
    tail: Bytes,
}

fn descriptor(buf: &mut Bytes, bounds: Range<u64>) -> VortexResult<Range<u64>> {
    vortex_ensure!(buf.len() >= 16, "Truncated Lance descriptor");
    let start = buf.get_u64_le();
    let size = buf.get_u64_le();
    vortex_ensure!(
        start >= bounds.start && start <= bounds.end && size <= bounds.end - start,
        "Invalid Lance buffer {start}+{size} in {bounds:?}"
    );
    Ok(start..start + size)
}

impl Directory {
    #[cfg(test)]
    pub(crate) fn without_tail(&self) -> Self {
        Self {
            version: self.version,
            rows: self.rows,
            data_end: self.data_end,
            columns: self.columns.clone(),
            tail_start: self.tail_start + self.tail.len() as u64,
            tail: Bytes::new(),
        }
    }

    pub async fn open(id: ObjectId, io: &mut IoContext<'_>) -> VortexResult<(Self, Schema)> {
        let tail = io
            .read_footer_tail(id, LAYOUT, None, None)
            .await?
            .into_bytes();
        let size = io
            .scheduler()
            .object_len(id)
            .ok_or_else(|| vortex_err!("Missing Lance file length"))?;
        vortex_ensure!(
            tail.len() >= 40 && size >= tail.len() as u64,
            "Truncated Lance footer"
        );
        let mut trailer = tail.slice(tail.len() - 40..);
        let data_end = trailer.get_u64_le();
        let cmo = trailer.get_u64_le();
        let gbo = trailer.get_u64_le();
        let globals = trailer.get_u32_le();
        let count = trailer.get_u32_le();
        let version =
            ConcreteFileVersion::from_footer_numbers(trailer.get_u16_le(), trailer.get_u16_le())
                .map_err(external)?;
        vortex_ensure!(
            trailer.as_ref() == MAGIC && version != ConcreteFileVersion::V1,
            "Expected Lance v2 file"
        );
        vortex_ensure!(
            data_end <= cmo
                && cmo <= gbo
                && gbo <= size - 40
                && u64::from(count) * 16 == gbo - cmo
                && globals != 0
                && u64::from(globals) * 16 == size - 40 - gbo,
            "Invalid Lance offset directory or missing schema"
        );

        let mut directory = Self {
            version,
            rows: 0,
            data_end,
            columns: vec![],
            tail_start: size - tail.len() as u64,
            tail,
        };
        let mut offsets = directory.read(id, io, cmo..gbo + 16).await?;
        for _ in 0..count {
            directory
                .columns
                .push(descriptor(&mut offsets, data_end..cmo)?);
        }
        let schema_range = descriptor(&mut offsets, 0..data_end)?;
        let file = pb::FileDescriptor::decode(directory.read(id, io, schema_range).await?)
            .map_err(external)?;
        directory.rows = file.length;
        let schema = file
            .schema
            .ok_or_else(|| vortex_err!("Missing Lance schema"))?;
        let schema = Schema::try_from(FieldsWithMeta {
            fields: Fields(schema.fields),
            metadata: schema.metadata,
        })
        .map_err(external)?;
        // Retain only column metadata already covered by the opening read.
        let start = directory.tail_start.max(data_end).min(cmo);
        directory.tail = if start < cmo {
            Bytes::copy_from_slice(
                &directory.tail[usize::try_from(start - directory.tail_start)?
                    ..usize::try_from(cmo - directory.tail_start)?],
            )
        } else {
            Bytes::new()
        };
        directory.tail_start = start;
        Ok((directory, schema))
    }

    async fn read(
        &self,
        id: ObjectId,
        io: &mut IoContext<'_>,
        range: Range<u64>,
    ) -> VortexResult<Bytes> {
        if range.start >= self.tail_start {
            vortex_ensure!(
                range.end <= self.tail_start + self.tail.len() as u64,
                "Invalid Lance tail range"
            );
            return Ok(self.tail.slice(
                usize::try_from(range.start - self.tail_start)?
                    ..usize::try_from(range.end - self.tail_start)?,
            ));
        }
        Ok(fetch(io, id, range.end, &[range]).await?.remove(0))
    }

    pub async fn load(
        &self,
        id: ObjectId,
        io: &mut IoContext<'_>,
        indices: &[u32],
        schema: &Schema,
    ) -> VortexResult<Vec<Arc<ColumnInfo>>> {
        let ranges = indices
            .iter()
            .map(|&index| {
                self.columns
                    .get(index as usize)
                    .cloned()
                    .ok_or_else(|| vortex_err!("Invalid Lance column {index}"))
            })
            .collect::<VortexResult<Vec<_>>>()?;
        let missing = ranges
            .iter()
            .filter(|r| r.start < self.tail_start)
            .cloned()
            .collect::<Vec<_>>();
        let mut fetched = fetch(io, id, self.tail_start + self.tail.len() as u64, &missing)
            .await?
            .into_iter();
        // Lance's exact per-version grammar validators are private. Give its
        // public mini-file parser a compact directory containing just the
        // requested metadata. Page offsets still address the original file.
        let mut bytes = BytesMut::new();
        let mut offsets = BytesMut::new();
        for range in ranges {
            let message = if range.start < self.tail_start {
                fetched
                    .next()
                    .ok_or_else(|| vortex_err!("Missing Lance metadata"))?
            } else {
                self.read(id, io, range).await?
            };
            offsets.put_u64_le(bytes.len() as u64);
            offsets.put_u64_le(message.len() as u64);
            bytes.extend_from_slice(&message);
        }
        let cmo = bytes.len() as u64;
        bytes.extend_from_slice(&offsets);
        let gbo = bytes.len() as u64;
        bytes.put_u64_le(0);
        bytes.put_u64_le(cmo);
        bytes.put_u64_le(gbo);
        bytes.put_u32_le(0);
        bytes.put_u32_le(u32::try_from(indices.len())?);
        let (major, minor) = self.version.to_embedded_footer_numbers();
        bytes.put_u16_le(major);
        bytes.put_u16_le(minor);
        bytes.extend_from_slice(MAGIC);
        let schema = schema.clone();
        let rows = self.rows;
        let version = self.version;
        io.compute(move |_| {
            let batch =
                EncodedBatch::try_from_mini_lance(bytes.freeze(), &schema).map_err(external)?;
            Self::check_rows(version, &schema.fields[0], &batch.page_table, rows)?;
            Ok(batch.page_table)
        })
        .await
    }

    // Struct children share their parent's row domain. Stop at list
    // boundaries, where child columns can count elements instead of rows.
    fn check_rows(
        version: ConcreteFileVersion,
        field: &Field,
        columns: &[Arc<ColumnInfo>],
        rows: u64,
    ) -> VortexResult<()> {
        let first = columns
            .first()
            .ok_or_else(|| vortex_err!("Missing Lance field metadata"))?;
        let split_struct =
            field.logical_type.is_struct() && !field.is_packed_struct() && !field.is_blob();
        let header = version == ConcreteFileVersion::V2_0;
        if header || !split_struct {
            let actual = first.page_infos.iter().try_fold(0u64, |total, page| {
                let mut len = page.num_rows;
                if let PageEncoding::Planar(layout) = &page.encoding
                    && let Some(sparse) = layout.sparse()
                {
                    len = sparse.row_count_and_scale(len).map_err(external)?.0;
                }
                total
                    .checked_add(len)
                    .ok_or_else(|| vortex_err!("Lance column length overflow"))
            })?;
            vortex_ensure!(
                actual == rows,
                "Lance column has {actual} rows, expected {rows}"
            );
        }
        if split_struct {
            let mut start = usize::from(header);
            for child in &field.children {
                let end = start + physical_column_count(version, child);
                let group = columns
                    .get(start..end)
                    .ok_or_else(|| vortex_err!("Missing Lance struct child"))?;
                Self::check_rows(version, child, group, rows)?;
                start = end;
            }
        }
        Ok(())
    }
}
