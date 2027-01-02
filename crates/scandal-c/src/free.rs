use crate::ffi::*;
macro_rules! release {
    ($name:ident, $ty:ty) => {
        #[unsafe(no_mangle)]
        pub unsafe extern "C" fn $name(ptr: *mut $ty) {
            guard(|| {
                if !ptr.is_null() {
                    // SAFETY: the host returns one owned handle of this type.
                    drop(unsafe { Box::from_raw(ptr) });
                }
            })
        }
    };
}
release!(scandal_error_free, scandal_error);
release!(scandal_message_free, scandal_message);
release!(scandal_session_free, scandal_session);
release!(scandal_buffer_pool_free, scandal_buffer_pool);
release!(scandal_host_free, scandal_host);
release!(scandal_memory_free, scandal_memory);
release!(scandal_store_free, scandal_store);
release!(scandal_formats_free, scandal_formats);
release!(scandal_format_free, scandal_format);
release!(scandal_file_free, scandal_file);
release!(scandal_load_free, scandal_load);
release!(scandal_estimate_free, scandal_estimate);
release!(scandal_plan_free, scandal_plan);
release!(scandal_dynamic_free, scandal_dynamic);
release!(scandal_join_keys_free, scandal_join_keys);
release!(scandal_scan_free, scandal_scan);
release!(scandal_worker_free, scandal_worker);
#[cfg(feature = "gather")]
release!(scandal_gather_free, scandal_gather);
#[cfg(feature = "gather")]
release!(scandal_gather_delivery_free, scandal_gather_delivery);
release!(scandal_stats_free, scandal_stats);
release!(scandal_read_free, scandal_read);
release!(scandal_batch_free, scandal_batch);
release!(scandal_merger_free, scandal_merger);
release!(scandal_source_free, scandal_source);
release!(scandal_table_free, scandal_table);
release!(scandal_lookup_free, scandal_lookup);
