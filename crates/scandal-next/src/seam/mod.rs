//! The engine's types on the seam of the core, and what a host opens a scan with.
use std::ops::Range;

use scandal_next_core::seam::{Buffer, Kinds};
use vortex_buffer::{Alignment, ByteBuffer};
use vortex_error::VortexError;

mod load;
pub use crate::plan::Object;
pub(crate) use load::Bind;
pub use load::{Load, load};
pub use scandal_next_core::seam as core;

#[derive(Clone, Copy, Debug)]
pub struct ScanTypes;

impl Kinds for ScanTypes {
    type Error = VortexError;
    type Bytes = Bytes;
}

#[derive(Clone)]
pub struct Bytes(pub ByteBuffer, pub f64);

impl Bytes {
    /// The bytes as a recipe takes them. What a scheduler claims of their alignment ends here: whether
    /// a span is the whole of a read or a slice of one depends on how reads were joined, and no
    /// reader may see that. A format that needs alignment asks the buffer for it.
    pub(crate) fn input(self) -> crate::plan::Input {
        crate::plan::Input::Bytes(self.0.aligned(Alignment::none()))
    }
}

impl Buffer for Bytes {
    fn len(&self) -> usize {
        self.0.len()
    }

    fn slice(&self, range: Range<usize>) -> Self {
        Self(self.0.slice_unaligned(range), self.1)
    }

    fn concat(parts: &[Self]) -> Self {
        if let [one] = parts {
            return one.clone();
        }
        let mut out = Vec::with_capacity(parts.iter().map(Self::len).sum());
        for part in parts {
            out.extend_from_slice(&part.0)
        }
        Self(out.into(), parts.iter().map(|b| b.1).sum())
    }
}

#[cfg(test)]
#[test]
fn landed_slices_share_storage() {
    let bytes = Bytes(ByteBuffer::from(vec![1, 2, 3, 4]), 0.);
    let cut = bytes.slice(1..3);
    assert_eq!(cut.0.as_ptr(), bytes.0[1..].as_ptr());
    assert_eq!(
        Bytes::concat(&[cut, bytes]).0.as_slice(),
        &[2, 3, 1, 2, 3, 4]
    );
}
