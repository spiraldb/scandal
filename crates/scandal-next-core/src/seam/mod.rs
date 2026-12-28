//! What a cursor, its host and the device that reads for it exchange.
use std::ops::Range;

/// Why a scan ended early. The first is the format's or the device's. The rest are the core's.
#[derive(Clone, Debug)]
pub enum Failure<E> {
    Format(E),
    /// All work ended with rows open.
    Lost(Range<u64>),
    Cancelled,
}
