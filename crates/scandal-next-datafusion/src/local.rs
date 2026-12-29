#[cfg(unix)]
use core::ffi::{c_int, c_void};
use std::fs::File;
use std::io;
#[cfg(not(any(unix, windows)))]
use std::io::{Read, Seek, SeekFrom};
#[cfg(unix)]
use std::os::fd::AsRawFd;
#[cfg(windows)]
use std::os::windows::fs::FileExt;
use std::sync::Arc;
use vortex_buffer::{Alignment, ByteBuffer, ByteBufferMut};
use vortex_error::{SharedVortexResult, vortex_err};
pub(crate) struct LocalFileDriver;
impl LocalFileDriver {
    /// Read into one aligned allocation without moving the file cursor.
    /// The borrow covers the entire synchronous transfer, even if its
    /// caller is an asynchronous adapter with a cancellable future.
    pub fn read_at(
        file: &File,
        offset: u64,
        length: usize,
        align: Alignment,
    ) -> SharedVortexResult<ByteBuffer> {
        read_exact_positional_aligned(file, length, align, offset)
    }
}

/// Zero-memset aligned positional `pread` on Unix: allocates `ByteBufferMut::with_capacity_aligned`
/// without zero-filling and drives POSIX `pread` directly into `spare_capacity_mut()` in an
/// `EINTR` / partial-read loop, calling `set_len(length)` strictly after all `0..length` bytes
/// have been initialized by the kernel.
#[cfg(unix)]
fn read_exact_positional_aligned(
    file: &File,
    length: usize,
    align: Alignment,
    offset: u64,
) -> SharedVortexResult<ByteBuffer> {
    unsafe extern "C" {
        fn pread(fd: c_int, buf: *mut c_void, count: usize, offset: i64) -> isize;
    }

    if length == 0 {
        return Ok(ByteBufferMut::empty_aligned(align).freeze());
    }
    let mut buf = ByteBufferMut::with_capacity_aligned(length, align);
    let spare = buf.spare_capacity_mut();
    if spare.len() < length {
        return Err(Arc::new(vortex_err!(
            "ByteBufferMut::with_capacity_aligned allocated {} < {length} bytes",
            spare.len()
        )));
    }
    let base_ptr = spare.as_mut_ptr().cast::<u8>();
    let mut done = 0usize;

    while done < length {
        let cur_off = offset
            .checked_add(u64::try_from(done).unwrap_or(0))
            .and_then(|o| i64::try_from(o).ok())
            .ok_or_else(|| {
                Arc::new(vortex_err!(
                    "LocalFileDriver pread offset overflow at {offset} + {done}"
                ))
            })?;
        // SAFETY: `done < length <= spare.len()`, the file is borrowed through the syscall,
        // and `base_ptr.add(done)` points to `length - done` valid writable uninitialized bytes
        // exclusively owned by `buf`.
        let rc = unsafe {
            pread(
                file.as_raw_fd(),
                base_ptr.add(done).cast::<c_void>(),
                length - done,
                cur_off,
            )
        };
        if rc > 0 {
            #[expect(clippy::cast_sign_loss, reason = "checked rc > 0")]
            let n = rc as usize;
            if n > length - done {
                return Err(Arc::new(vortex_err!(
                    "LocalFileDriver pread returned {n} > requested {}",
                    length - done
                )));
            }
            done += n;
        } else if rc == 0 {
            return Err(Arc::new(vortex_err!(
                "LocalFileDriver unexpected EOF at offset {} (read {done}/{length} bytes)",
                offset.saturating_add(u64::try_from(done).unwrap_or(0))
            )));
        } else {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(Arc::new(vortex_err!(
                "LocalFileDriver pread failed at offset {}: {err}",
                offset.saturating_add(u64::try_from(done).unwrap_or(0))
            )));
        }
    }

    // SAFETY: The loop exited cleanly with `done == length`, guaranteeing the kernel initialized
    // every byte in `0..length` inside `buf`'s aligned allocation.
    unsafe { buf.set_len(length) };
    Ok(buf.freeze())
}

#[cfg(not(unix))]
fn read_exact_positional_aligned(
    file: &File,
    length: usize,
    align: Alignment,
    mut offset: u64,
) -> SharedVortexResult<ByteBuffer> {
    let mut buf = ByteBufferMut::zeroed_aligned(length, align);
    let mut dst = buf.as_mut_slice();
    #[cfg(windows)]
    {
        while !dst.is_empty() {
            let n = file
                .seek_read(dst, offset)
                .map_err(|e| Arc::new(vortex_err!("LocalFileDriver seek_read failed: {e}")))?;
            if n == 0 {
                return Err(Arc::new(vortex_err!(
                    "LocalFileDriver unexpected EOF at {offset}"
                )));
            }
            dst = &mut dst[n..];
            offset = offset.saturating_add(n as u64);
        }
    }
    #[cfg(not(windows))]
    {
        let mut f = file
            .try_clone()
            .map_err(|e| Arc::new(vortex_err!("LocalFileDriver try_clone failed: {e}")))?;
        f.seek(SeekFrom::Start(offset))
            .map_err(|e| Arc::new(vortex_err!("LocalFileDriver seek failed: {e}")))?;
        f.read_exact(dst)
            .map_err(|e| Arc::new(vortex_err!("LocalFileDriver read_exact failed: {e}")))?;
    }
    Ok(buf.freeze())
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use tempfile::tempfile;
    use vortex_buffer::Alignment;

    use super::LocalFileDriver;

    #[test]
    fn local_file_driver_exact_aligned_suffix_empty_and_eof()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut file = tempfile()?;
        let payload: Vec<u8> = (0..16_384_usize)
            .map(|i| u8::try_from((i.wrapping_mul(37).wrapping_add(11)) & 0xFF).unwrap_or(0))
            .collect();
        file.write_all(&payload)?;
        let align = Alignment::new(64);
        for (offset, len) in [(137, 4096), (500, 0), (16320, 64)] {
            let buf = LocalFileDriver::read_at(&file, offset as u64, len, align)?;
            assert_eq!(buf.as_slice(), &payload[offset..offset + len]);
            assert!(buf.is_aligned(align));
        }
        assert!(LocalFileDriver::read_at(&file, 16320, 65, align).is_err());
        Ok(())
    }
}
