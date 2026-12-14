//! Diagnostic page decodes on the current compute thread.
//!
//! Scope one capture to one file and worker. A page offset identifies a page
//! only within that file. Cache hits do not decode. An unindexed fallback
//! makes attribution incomplete and must be reported separately.

use std::cell::RefCell;

#[derive(Clone, Copy, Debug)]
pub enum PageDecode {
    Indexed {
        offset: u64,
        dictionary: bool,
        stored_bytes: usize,
        body_bytes: usize,
        /// Bytes produced by the codec, excluding uncompressed V2 levels.
        codec_bytes: Option<usize>,
    },
    Fallback,
}

thread_local! {
    static EVENTS: RefCell<Option<Vec<PageDecode>>> = const { RefCell::new(None) };
}

pub(crate) fn record(event: PageDecode) {
    EVENTS.with_borrow_mut(|events| {
        if let Some(events) = events {
            events.push(event);
        }
    });
}

/// Capture synchronous decodes during this call. Nested captures retain
/// their own events and restore the outer capture, including after unwind.
pub fn capture<T>(run: impl FnOnce() -> T) -> (T, Vec<PageDecode>) {
    struct Restore(Option<Vec<PageDecode>>);
    impl Drop for Restore {
        fn drop(&mut self) {
            EVENTS.set(self.0.take());
        }
    }
    let _restore = Restore(EVENTS.replace(Some(Vec::new())));
    let value = run();
    (value, EVENTS.take().unwrap_or_default())
}
