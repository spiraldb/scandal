//! Names of things: ids with a generation, the table that gives them, spans of bytes.

use alloc::vec::Vec;
use core::fmt::Debug;

/// A job in one owner. An id whose job is gone finds nothing, also when its place is used again.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct JobId(pub(crate) Id);

/// A read that was issued by one owner.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct FlightId(pub(crate) Id);

/// Bytes that some job waits for, inside one owner.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub(crate) struct RunId(pub(crate) Id);

/// A scan at a bank.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct ScanId(pub(crate) u32);

/// A caller that can be woken. The shell chooses the number, one per sleeper at a bank.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Who(pub u64);

/// The identity of a shared value. The shell gives one name per allocation that the format shares,
/// so two occurrences of one plan node have two names unless the format hands out one value for both.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Name(pub u64);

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

/// A place in a [`Slab`] and the generation that filled it.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub(crate) struct Id {
    pub(crate) index: u32,
    pub(crate) generation: u32,
}

/// A table whose ids stay wrong for good once their entry is taken out.
#[derive(Clone, Debug)]
pub(crate) struct Slab<T> {
    slots: Vec<(u32, Option<T>)>,
    free: Vec<u32>,
    len: usize,
}

impl<T> Slab<T> {
    pub(crate) fn new() -> Self {
        Slab { slots: Vec::new(), free: Vec::new(), len: 0 }
    }

    pub(crate) fn insert(&mut self, value: T) -> Id {
        self.len += 1;
        if let Some(index) = self.free.pop() {
            let slot = &mut self.slots[index as usize];
            slot.1 = Some(value);
            return Id { index, generation: slot.0 };
        }
        self.slots.push((0, Some(value)));
        Id { index: u32::try_from(self.slots.len() - 1).unwrap_or(u32::MAX), generation: 0 }
    }

    pub(crate) fn get(&self, id: Id) -> Option<&T> {
        let (generation, value) = self.slots.get(id.index as usize)?;
        if *generation == id.generation { value.as_ref() } else { None }
    }

    pub(crate) fn get_mut(&mut self, id: Id) -> Option<&mut T> {
        let (generation, value) = self.slots.get_mut(id.index as usize)?;
        if *generation == id.generation { value.as_mut() } else { None }
    }

    /// Takes the entry out. Its id finds nothing from now on.
    pub(crate) fn remove(&mut self, id: Id) -> Option<T> {
        let (generation, value) = self.slots.get_mut(id.index as usize)?;
        if *generation != id.generation || value.is_none() {
            return None;
        }
        *generation = generation.wrapping_add(1);
        self.free.push(id.index);
        self.len -= 1;
        value.take()
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (Id, &T)> {
        self.slots.iter().enumerate().filter_map(|(index, (generation, value))| {
            let index = u32::try_from(index).unwrap_or(u32::MAX);
            value.as_ref().map(|value| (Id { index, generation: *generation }, value))
        })
    }

    pub(crate) fn iter_mut(&mut self) -> impl Iterator<Item = (Id, &mut T)> {
        self.slots.iter_mut().enumerate().filter_map(|(index, (generation, value))| {
            let index = u32::try_from(index).unwrap_or(u32::MAX);
            value.as_mut().map(|value| (Id { index, generation: *generation }, value))
        })
    }

    /// Takes every entry out, in order of place. Their ids find nothing from now on.
    pub(crate) fn drain(&mut self) -> impl Iterator<Item = T> + '_ {
        self.len = 0;
        let free = &mut self.free;
        self.slots.iter_mut().enumerate().filter_map(move |(index, (generation, value))| {
            let value = value.take()?;
            *generation = generation.wrapping_add(1);
            free.push(u32::try_from(index).unwrap_or(u32::MAX));
            Some(value)
        })
    }
}
