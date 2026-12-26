//! parquet-rs 60.2 file/metadata/thrift::convert_stats retains fields
//! 7 and 8 only for byte arrays. For numbers it sets exact = present,
//! even for an explicit false. Read just these flags from the same footer.

use thrift::protocol::{TCompactInputProtocol, TInputProtocol, TType};

#[derive(Clone, Copy, Default)]
pub(crate) struct Precision {
    pub min: bool,
    pub max: bool,
}

impl Precision {
    pub fn footer(tail: &[u8]) -> Option<Vec<Vec<Self>>> {
        let end = tail.len().checked_sub(8)?;
        let size = u32::from_le_bytes(tail[end..end + 4].try_into().ok()?) as usize;
        let mut input = TCompactInputProtocol::new(&tail[end.checked_sub(size)?..end]);
        // parquet.thrift FileMetaData.row_groups -> RowGroup.columns ->
        // ColumnChunk.meta_data -> ColumnMetaData.statistics.
        let mut groups = vec![];
        fields(&mut input, |p, id, ty| match (id, ty) {
            (4, TType::List) => list(p, |p| {
                let mut columns = vec![];
                fields(p, |p, id, ty| match (id, ty) {
                    (1, TType::List) => list(p, |p| {
                        let mut flags = Self::default();
                        flags.chunk(p)?;
                        columns.push(flags);
                        Ok(())
                    }),
                    _ => p.skip(ty),
                })?;
                groups.push(columns);
                Ok(())
            }),
            _ => p.skip(ty),
        }).ok()?;
        Some(groups)
    }

    fn chunk(&mut self, p: &mut dyn TInputProtocol) -> thrift::Result<()> {
        fields(p, |p, id, ty| match (id, ty) {
            (3, TType::Struct) => fields(p, |p, id, ty| match (id, ty) {
                (12, TType::Struct) => fields(p, |p, id, ty| match (id, ty) {
                    (7, TType::Bool) => { self.max = p.read_bool()?; Ok(()) }
                    (8, TType::Bool) => { self.min = p.read_bool()?; Ok(()) }
                    _ => p.skip(ty),
                }),
                _ => p.skip(ty),
            }),
            _ => p.skip(ty),
        })
    }
}

fn fields(p: &mut dyn TInputProtocol, mut read: impl FnMut(&mut dyn TInputProtocol, i16, TType) -> thrift::Result<()>) -> thrift::Result<()> {
    p.read_struct_begin()?;
    loop {
        let field = p.read_field_begin()?;
        let Some(id) = field.id else { break };
        read(p, id, field.field_type)?;
        p.read_field_end()?;
    }
    p.read_struct_end()
}

fn list(p: &mut dyn TInputProtocol, mut read: impl FnMut(&mut dyn TInputProtocol) -> thrift::Result<()>) -> thrift::Result<()> {
    let list = p.read_list_begin()?;
    for _ in 0..list.size { read(p)? }
    p.read_list_end()
}
