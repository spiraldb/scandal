use std::io::Write;
use tempfile::tempfile;
use vortex_buffer::{Alignment, BufferAllocatorRef};

use crate::local::LocalFileDriver;

#[test]
fn local_file_driver_exact_aligned_suffix_empty_and_eof() -> Result<(), Box<dyn std::error::Error>>
{
    let mut file = tempfile()?;
    let payload: Vec<u8> = (0..16_384_usize)
        .map(|i| u8::try_from((i.wrapping_mul(37).wrapping_add(11)) & 0xFF).unwrap_or(0))
        .collect();
    file.write_all(&payload)?;
    let align = Alignment::new(64);
    for (offset, len) in [(137, 4096), (500, 0), (16320, 64)] {
        let buf = LocalFileDriver::read_at(
            &file,
            offset as u64,
            len,
            align,
            BufferAllocatorRef::static_ref().clone(),
        )?;
        assert_eq!(buf.as_slice(), &payload[offset..offset + len]);
        assert!(buf.is_aligned(align));
    }
    assert!(
        LocalFileDriver::read_at(
            &file,
            16320,
            65,
            align,
            BufferAllocatorRef::static_ref().clone()
        )
        .is_err()
    );
    Ok(())
}
