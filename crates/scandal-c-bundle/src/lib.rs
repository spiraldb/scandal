//! Link the public C symbols, default readers and Arrow exporter in one library.
pub use scandal_c::*;
pub use scandal_c_arrow::*;

#[unsafe(no_mangle)]
pub extern "C" fn scandal_formats_default() -> *mut scandal_formats {
    guard(|| {
        let formats = ::scandal_formats::defaults();
        formats
            .functions()
            .map_or(std::ptr::null_mut(), |_| owned(formats))
    })
}
