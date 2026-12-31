//! Parquet linked to the ScanDAL core, with an exporter to flat integer, byte and dictionary vectors.
#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::panic,
        reason = "Exporter tests assert exact encodings"
    )
)]
mod export;
use export::Values;
use scandal::format::Formats;
use scandal_c::*;
use std::ptr::null_mut;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

#[unsafe(no_mangle)]
pub extern "C" fn scandal_iceblood_formats_default() -> *mut scandal_formats {
    guard(|| owned(Formats::new().file(scandal_parquet::Parquet)))
}

pub struct Vectors {
    batch: Vec<Values>,
    failed: bool,
}
impl Vectors {
    fn column(
        &mut self,
        i: usize,
        read: impl FnOnce(&Values) -> VortexResult<()>,
    ) -> VortexResult<bool> {
        vortex_ensure!(!self.failed, "failed export");
        self.failed = true;
        read(
            self.batch
                .get(i)
                .ok_or_else(|| vortex_err!("invalid batch column"))?,
        )?;
        self.failed = false;
        Ok(true)
    }
}

/// # Safety
/// Transfer a live owned batch once and provide a separate optional error slot.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_iceblood_vectors_export(
    batch: *mut scandal_batch,
    columns: usize,
    dictionaries: bool,
    err: *mut *mut scandal_error,
) -> *mut Vectors {
    // SAFETY: same ownership contract, with no known source columns.
    unsafe { ibq_vectors(None, batch, columns, dictionaries, err) }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn ibq_vectors(
    request: Option<&crate::Builder>,
    batch: *mut scandal_batch,
    columns: usize,
    dictionaries: bool,
    err: *mut *mut scandal_error,
) -> *mut Vectors {
    // SAFETY: take consumes the batch before any fallible conversion.
    unsafe {
        call(err, null_mut(), || {
            let (batch, mut ctx) = take(batch).into_parts();
            let batch = export::batch(batch.array, columns, dictionaries, request, &mut ctx)?;
            Ok(owned(Vectors {
                batch,
                failed: false,
            }))
        })
    }
}

#[repr(C)]
#[derive(Default)]
pub struct Column {
    kind: u32,
    values: *const u8,
    offsets: *const u64,
    bytes: u64,
}

/// # Safety
/// Borrow the vectors exclusively and supply separate writable output slots.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_iceblood_column(
    h: *mut Vectors,
    i: usize,
    out: *mut Column,
    err: *mut *mut scandal_error,
) -> bool {
    // SAFETY: the view borrows live buffers from the vectors.
    unsafe {
        call(err, false, || {
            get_mut(h).column(i, |a| {
                let view = match a {
                    Values::Omitted => Column::default(),
                    Values::Bytes(data, offsets) | Values::Dictionary(data, offsets, _) => Column {
                        kind: if matches!(a, Values::Dictionary(..)) {
                            3
                        } else {
                            2
                        },
                        values: data.as_ptr(),
                        offsets: offsets.as_ptr(),
                        bytes: data.len() as u64,
                    },
                    Values::NullableBytes(data, offsets) => Column {
                        kind: 5,
                        values: data.as_ptr(),
                        offsets: offsets.as_ptr(),
                        bytes: data.len() as u64,
                    },
                    Values::Narrow(kind, data, valid) => Column {
                        kind: *kind,
                        values: data.as_ptr(),
                        offsets: valid.as_ref().map_or(std::ptr::null(), |v| v.as_ptr()),
                        bytes: data.len() as u64,
                    },
                    Values::UInt(data) => Column {
                        kind: 4,
                        values: data.as_ptr().cast(),
                        offsets: std::ptr::null(),
                        bytes: data.len() as u64 * 8,
                    },
                    Values::Nullable(data, valid) => Column {
                        kind: 1,
                        values: data.as_ptr().cast(),
                        offsets: valid.as_ptr(),
                        bytes: data.len() as u64 * 8,
                    },
                    Values::Int(data) => Column {
                        kind: 1,
                        values: data.as_ptr().cast(),
                        offsets: std::ptr::null(),
                        bytes: data.len() as u64 * 8,
                    },
                };
                out.write(view);
                Ok(())
            })
        })
    }
}

/// # Safety
/// Return an owned vector handle once or pass null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_iceblood_release(h: *mut Vectors) {
    // SAFETY: the host relinquishes the owner and all views.
    guard(|| {
        if !h.is_null() {
            drop(unsafe { Box::from_raw(h) })
        }
    })
}
