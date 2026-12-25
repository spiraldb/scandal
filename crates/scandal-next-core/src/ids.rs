/// A scan at a bank.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct ScanId(pub(crate) u32);

/// A caller that can be woken. The shell chooses the number, one per sleeper at a bank.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Who(pub u64);

/// Bytes `start..end` of an object. The object number stands for one revision of one file.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Span {
    pub object: u32,
    pub start: u64,
    pub end: u64,
}

impl Span {
    pub fn new(object: u32, start: u64, end: u64) -> Self {
        Span { object, start, end }
    }

    /// The number of bytes.
    pub fn len(&self) -> u64 {
        self.end.saturating_sub(self.start)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Whether `other` lies inside this span.
    pub fn contains(&self, other: &Span) -> bool {
        self.object == other.object && self.start <= other.start && other.end <= self.end
    }
}
