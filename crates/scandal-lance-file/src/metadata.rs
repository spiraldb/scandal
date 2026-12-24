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
use scandal::{
    format::{FetchDecode, FooterLayout, ResidentBytes, RetainedTail},
    io::{FetchPriority, ObjectId, ReadTarget},
    plan::IoContext,
};
use std::{
    ops::{ControlFlow, Range},
    sync::Arc,
};
use vortex_array::{ExecutionCtx, buffer::BufferHandle};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::external;

pub(crate) const LAYOUT: FooterLayout = FooterLayout::Transfer { minimum: 40 };

#[derive(Debug)]
pub(crate) struct Directory {
    pub version: ConcreteFileVersion,
    pub rows: u64,
    pub data_end: u64,
    pub columns: Vec<Range<u64>>,
    size: u64,
    column_end: u64,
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
            size: self.size,
            column_end: self.column_end,
            tail: Bytes::new(),
        }
    }

    pub async fn open(id: ObjectId, io: &mut IoContext<'_>) -> VortexResult<(Self, Schema)> {
        let retain = io
            .scheduler()
            .budget()
            .is_none_or(|b| b.allows_file_retention());
        let tail = io
            .read_footer_tail(id, LAYOUT, None, None)
            .await?
            .into_bytes();
        let size = io
            .scheduler()
            .object_len(id)
            .ok_or_else(|| vortex_err!("Missing Lance file length"))?;
        io.discover(move |_| Opening::start(id, size, tail, retain))
            .await
    }

    fn opening_tail(&self, id: ObjectId) -> RetainedTail {
        RetainedTail::new(id, self.size - self.tail.len() as u64, self.tail.clone())
    }

    pub async fn load(
        self: &Arc<Self>,
        id: ObjectId,
        io: &mut IoContext<'_>,
        field: Arc<crate::Field>,
    ) -> VortexResult<Vec<Arc<ColumnInfo>>> {
        let directory = Arc::clone(self);
        io.resolve_decode(move |_| ColumnRead::new(directory, id, field))
            .await
    }
}

enum Section {
    Offsets { count: u32 },
    Schema,
}

struct Opening {
    directory: Directory,
    id: ObjectId,
    retain: bool,
    section: Section,
    range: Range<u64>,
    targets: Option<ReadTarget>,
}

impl Opening {
    fn start(
        id: ObjectId,
        size: u64,
        tail: Bytes,
        retain: bool,
    ) -> VortexResult<ControlFlow<(Directory, Schema), Self>> {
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

        let directory = Directory {
            version,
            rows: 0,
            data_end,
            columns: vec![],
            size,
            column_end: cmo,
            tail,
        };
        Self::request(
            directory,
            id,
            retain,
            Section::Offsets { count },
            cmo..gbo + 16,
        )
    }

    fn request(
        directory: Directory,
        id: ObjectId,
        retain: bool,
        section: Section,
        range: Range<u64>,
    ) -> VortexResult<ControlFlow<(Directory, Schema), Self>> {
        let targets = directory.opening_tail(id).missing(range.clone())?;
        Ok(ControlFlow::Continue(Self {
            directory,
            id,
            retain,
            section,
            range,
            targets,
        }))
    }
}

impl FetchDecode for Opening {
    type Output = ControlFlow<(Directory, Schema), Self>;

    fn extent(&self) -> Option<(ObjectId, u64)> {
        Some((self.id, self.directory.size))
    }

    fn targets(&self) -> &[ReadTarget] {
        self.targets.as_slice()
    }

    fn decode(
        self,
        buffers: Vec<BufferHandle>,
        _: &ResidentBytes<'_>,
        _: &mut ExecutionCtx,
    ) -> VortexResult<Self::Output> {
        let Self {
            mut directory,
            id,
            retain,
            section,
            range,
            ..
        } = self;
        let tail = directory.opening_tail(id);
        let mut bytes = tail.resolve(range.clone(), &mut buffers.into_iter())?;
        if let Section::Offsets { count } = section {
            let cmo = range.start;
            for _ in 0..count {
                directory
                    .columns
                    .push(descriptor(&mut bytes, directory.data_end..cmo)?);
            }
            let schema = descriptor(&mut bytes, 0..directory.data_end)?;
            return Self::request(directory, id, retain, Section::Schema, schema);
        }
        let file = pb::FileDescriptor::decode(bytes).map_err(external)?;
        directory.rows = file.length;
        let schema = file
            .schema
            .ok_or_else(|| vortex_err!("Missing Lance schema"))?;
        let schema = Schema::try_from(FieldsWithMeta {
            fields: Fields(schema.fields),
            metadata: schema.metadata,
        })
        .map_err(external)?;
        // Retain only the detached part of the opening transfer containing column
        // messages when the host budget allows file-lifetime retention.
        let start = tail.start().max(directory.data_end);
        directory.tail = if retain && start < directory.column_end {
            Bytes::copy_from_slice(
                &tail.resolve(start..directory.column_end, &mut std::iter::empty())?,
            )
        } else {
            Bytes::new()
        };
        Ok(ControlFlow::Break((directory, schema)))
    }
}

struct ColumnRead {
    directory: Arc<Directory>,
    id: ObjectId,
    tail: RetainedTail,
    ranges: Vec<Range<u64>>,
    targets: Vec<ReadTarget>,
    field: Arc<crate::Field>,
}

impl ColumnRead {
    fn new(
        directory: Arc<Directory>,
        id: ObjectId,
        field: Arc<crate::Field>,
    ) -> VortexResult<Self> {
        let tail = RetainedTail::new(
            id,
            directory.column_end - directory.tail.len() as u64,
            directory.tail.clone(),
        );
        let ranges = field
            .indices
            .iter()
            .map(|&index| {
                directory
                    .columns
                    .get(index as usize)
                    .cloned()
                    .ok_or_else(|| vortex_err!("Invalid Lance column {index}"))
            })
            .collect::<VortexResult<Vec<_>>>()?;
        let targets = ranges
            .iter()
            .cloned()
            .filter_map(|range| tail.missing(range).transpose())
            .collect::<VortexResult<Vec<_>>>()?;
        Ok(Self {
            directory,
            id,
            tail,
            ranges,
            targets,
            field,
        })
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

impl FetchDecode for ColumnRead {
    type Output = Vec<Arc<ColumnInfo>>;

    fn targets(&self) -> &[ReadTarget] {
        &self.targets
    }

    fn extent(&self) -> Option<(ObjectId, u64)> {
        Some((self.id, self.directory.size))
    }

    fn priority(&self) -> FetchPriority {
        FetchPriority::Normal
    }

    fn decode(
        self,
        buffers: Vec<BufferHandle>,
        _: &ResidentBytes<'_>,
        _: &mut ExecutionCtx,
    ) -> VortexResult<Self::Output> {
        let mut buffers = buffers.into_iter();
        // Lance's exact per-version grammar validators are private. Give its
        // public mini-file parser a compact directory containing just the
        // requested metadata. Page offsets still address the original file.
        let mut bytes = BytesMut::new();
        let mut offsets = BytesMut::new();
        for range in self.ranges {
            let message = self.tail.resolve(range, &mut buffers)?;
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
        bytes.put_u32_le(u32::try_from(self.field.indices.len())?);
        let (major, minor) = self.directory.version.to_embedded_footer_numbers();
        bytes.put_u16_le(major);
        bytes.put_u16_le(minor);
        bytes.extend_from_slice(MAGIC);
        let schema = &self.field.schema;
        let batch = EncodedBatch::try_from_mini_lance(bytes.freeze(), schema).map_err(external)?;
        Self::check_rows(
            self.directory.version,
            &schema.fields[0],
            &batch.page_table,
            self.directory.rows,
        )?;
        Ok(batch.page_table)
    }
}
