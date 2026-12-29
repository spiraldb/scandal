//! Physical row offsets local to one fragment.
use lance_table::format::{DeletionFile, DeletionFileType};
use roaring::{RoaringBitmap, RoaringTreemap};
use scandal_next::format::Formats;
use scandal_next::kernel::RowSet;
use scandal_next::plan::{Cell, Shape, Span, Step};
use vortex_array::ExecutionCtx;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, PType};
use vortex_error::{VortexResult, vortex_ensure};
use vortex_session::VortexSession;

fn set<T>(bitmap: RoaringBitmap) -> VortexResult<Step<RowSet, T>> {
    let set = RowSet::from_roaring(RoaringTreemap::from_bitmaps([(0, bitmap)]))?;
    let weight = set.memory_bytes();
    Ok(Step::Ready(set, weight))
}

pub fn cell(
    file: &DeletionFile,
    tail: Span,
    formats: &Formats,
    session: &VortexSession,
) -> VortexResult<Cell<RowSet>> {
    let span = Span {
        offset: 0,
        len: u32::try_from(tail.offset + u64::from(tail.len))?,
        ..tail
    };
    let offsets = match file.file_type {
        DeletionFileType::Bitmap => Cell::read(span, |bytes| {
            set(RoaringBitmap::deserialize_from(&bytes[..])?)
        }),
        DeletionFileType::Array => {
            // Every offset is required. Supply the full file as the suffix
            // so the column can borrow its payload from the opened plan.
            let plan = formats.named("arrow")?.open(span, session);
            let session = session.clone();
            Cell::indexed(plan.clone(), plan, move |plan, mut arrays| {
                let Some(array) = arrays.next() else {
                    let fields = plan.dtype().as_struct_fields();
                    vortex_ensure!(
                        plan.is_dense()
                            && fields.nfields() == 1
                            && matches!(
                                fields.field("row_id"),
                                Some(DType::Primitive(PType::U32, _))
                            )
                            && matches!(plan.shape(), Shape::Concat {row_ends, ..} if row_ends.len() <= 1),
                        "invalid Lance deletion file"
                    );
                    // The IPC reader omits empty batches from the row directory.
                    if plan.rows() == 0 {
                        return set(RoaringBitmap::new());
                    }
                    return Ok(Step::More(vec![plan.get(0)?.field(0)?.array_value()?]));
                };
                let mut ctx = ExecutionCtx::new(session.clone());
                vortex_ensure!(array.all_valid(&mut ctx)?, "null Lance deletion offset");
                let array = array.as_ref().clone().execute::<PrimitiveArray>(&mut ctx)?;
                set(array.as_slice::<u32>().iter().copied().collect())
            })
        }
    };
    Ok(offsets.keyed_range::<DeletionFile>(
        span,
        usize::from(matches!(file.file_type, DeletionFileType::Array)),
    ))
}

pub fn checked(offsets: Cell<RowSet>, count: Option<usize>, rows: u64) -> Cell<RowSet> {
    Cell::read(offsets, move |set| {
        vortex_ensure!(
            set.bounds().is_none_or(|r| r.end <= rows)
                && count.is_none_or(|n| n as u64 == set.len()),
            "invalid Lance deletion offsets"
        );
        Ok(Step::Ready(set.as_ref().clone(), 0))
    })
}
