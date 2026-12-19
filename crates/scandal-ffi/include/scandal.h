// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

#ifndef SCANDAL_H
#define SCANDAL_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Forward declarations for the Arrow C Data Interface. */
#ifndef ARROW_C_DATA_INTERFACE
struct ArrowSchema;
struct ArrowArray;
#endif

#ifndef ARROW_C_STREAM_INTERFACE
struct ArrowArrayStream;
#endif

/** Status code returned by all scandal_* C ABI functions. */
typedef enum ScandalStatus {
    SCANDAL_OK = 0,
    SCANDAL_INVALID_ARG = 1,
    SCANDAL_IO = 2,
    SCANDAL_FORMAT = 3,
    SCANDAL_NOT_FOUND = 4,
    SCANDAL_INTERNAL = 5,
    SCANDAL_PANIC = 6,
} ScandalStatus;

/**
 * Error details populated via out-parameter on failure.
 * Callers must free non-NULL `message` pointers with `scandal_error_free`.
 */
typedef struct ScandalError {
    ScandalStatus code;
    char *message;
} ScandalError;

/** Frees `err->message` if non-NULL and resets `err`. */
void scandal_error_free(ScandalError *err);

/**
 * Custom C-callback table bridging a host VFS or object store into `HostIoDriver`.
 * `read_range_fn` and `file_size_fn` must be thread-safe and return 0 on success.
 */
typedef struct ScandalIoCallbacks {
    void *ctx;
    int32_t (*read_range_fn)(
        void *ctx,
        const char *path,
        uint64_t offset,
        size_t len,
        uint8_t *out_buf);
    int32_t (*file_size_fn)(
        void *ctx,
        const char *path,
        uint64_t *out_size);
    void (*drop_ctx_fn)(void *ctx);
} ScandalIoCallbacks;

/** Opaque handle types. */
typedef struct ScandalRuntime ScandalRuntime;
typedef struct ScandalTable ScandalTable;
typedef struct ScandalSplits ScandalSplits;
typedef struct ScandalProbe ScandalProbe;

/** Creates a new runtime using the built-in LocalFileDriver. */
ScandalStatus scandal_runtime_new(
    uint64_t memory_budget_bytes,
    uint64_t max_in_flight_bytes,
    size_t max_concurrent_ops,
    ScandalRuntime **out_runtime,
    ScandalError *out_err);

/**
 * Creates a new runtime using custom C I/O callbacks.
 *
 * Ownership of `callbacks.ctx` transfers to the returned `ScandalRuntime` (and `drop_ctx_fn`
 * will be invoked when `scandal_runtime_free` runs) if and only if this function returns
 * `SCANDAL_OK`. On any error return, `drop_ctx_fn` is NOT invoked and the caller retains
 * ownership of `callbacks.ctx`.
 */
ScandalStatus scandal_runtime_with_io_callbacks(
    uint64_t memory_budget_bytes,
    uint64_t max_in_flight_bytes,
    size_t max_concurrent_ops,
    ScandalIoCallbacks callbacks,
    ScandalRuntime **out_runtime,
    ScandalError *out_err);

/** Frees a ScandalRuntime. */
void scandal_runtime_free(ScandalRuntime *runtime);

/** Registers a local file path with the runtime and returns its ObjectId. */
ScandalStatus scandal_register_local_file(
    ScandalRuntime *runtime,
    const char *path,
    uint64_t *out_object_id,
    ScandalError *out_err);

/** Opens a Vortex file and returns an opaque ScandalTable*. */
ScandalStatus scandal_open_vortex_file(
    ScandalRuntime *runtime,
    const char *path,
    ScandalTable **out_table,
    ScandalError *out_err);

/** Opens a Parquet file and returns an opaque ScandalTable*. */
ScandalStatus scandal_open_parquet_file(
    ScandalRuntime *runtime,
    const char *path,
    ScandalTable **out_table,
    ScandalError *out_err);

/** Exports the table's Arrow schema into a caller-provided ArrowSchema. */
ScandalStatus scandal_table_schema(
    const ScandalTable *table,
    struct ArrowSchema *out_schema,
    ScandalError *out_err);

/** Frees a ScandalTable. */
void scandal_table_free(ScandalTable *table);

/** Computes up to `num_splits` balanced splits for `table`. */
ScandalStatus scandal_table_split(
    const ScandalTable *table,
    size_t num_splits,
    ScandalSplits **out_splits,
    ScandalError *out_err);

/** Returns the number of splits in `splits` (0 if NULL). */
size_t scandal_splits_len(const ScandalSplits *splits);

/** Frees a ScandalSplits. */
void scandal_splits_free(ScandalSplits *splits);

/**
 * Fixed-width row-order guarantee requested for a scan.
 * Stored as `uint32_t` in `ScandalScanOptions` to avoid compiler-dependent C enum widths
 * and ensure invalid values are safely rejected with `SCANDAL_INVALID_ARG`.
 */
typedef uint32_t ScandalScanOrder;
enum {
    SCANDAL_SCAN_UNORDERED = 0,
    SCANDAL_SCAN_ROW_ORDERED = 1,
    SCANDAL_SCAN_REVERSE_ROW_ORDERED = 2,
};

/**
 * Optional scan configuration for `scandal_scan_open_with_options` and
 * `scandal_scan_open_split_with_options`.
 *
 * Prefer `scandal_scan_options_default()` over zero-initialization, since `limit = 0`
 * means "emit 0 rows" while `limit = -1` means "no row limit".
 */
typedef struct ScandalScanOptions {
    ScandalScanOrder order;
    int64_t limit;
    size_t num_workers;
} ScandalScanOptions;

/**
 * Returns default `ScandalScanOptions` (`order = SCANDAL_SCAN_UNORDERED`,
 * `limit = -1`, `num_workers = 0`).
 */
ScandalScanOptions scandal_scan_options_default(void);

/**
 * Opens a full-table scan and populates `out_stream` (Arrow C Stream Interface).
 * Pass `num_cols = 0` (with `projected_cols = NULL`) for all columns; `limit < 0` for no limit.
 */
ScandalStatus scandal_scan_open(
    ScandalRuntime *runtime,
    const ScandalTable *table,
    const char *const *projected_cols,
    size_t num_cols,
    int64_t limit,
    struct ArrowArrayStream *out_stream,
    ScandalError *out_err);

/**
 * Opens a full-table scan with explicit `ScandalScanOptions`.
 * Pass `num_cols = 0` (with `projected_cols = NULL`) for all columns.
 */
ScandalStatus scandal_scan_open_with_options(
    ScandalRuntime *runtime,
    const ScandalTable *table,
    const char *const *projected_cols,
    size_t num_cols,
    const ScandalScanOptions *options,
    struct ArrowArrayStream *out_stream,
    ScandalError *out_err);

/** Opens a scan over a single split from `splits` and populates `out_stream`. */
ScandalStatus scandal_scan_open_split(
    ScandalRuntime *runtime,
    const ScandalTable *table,
    const ScandalSplits *splits,
    size_t split_idx,
    const char *const *projected_cols,
    size_t num_cols,
    int64_t limit,
    struct ArrowArrayStream *out_stream,
    ScandalError *out_err);

/** Opens a scan over a single split from `splits` with explicit `ScandalScanOptions`. */
ScandalStatus scandal_scan_open_split_with_options(
    ScandalRuntime *runtime,
    const ScandalTable *table,
    const ScandalSplits *splits,
    size_t split_idx,
    const char *const *projected_cols,
    size_t num_cols,
    const ScandalScanOptions *options,
    struct ArrowArrayStream *out_stream,
    ScandalError *out_err);

/**
 * Opens a RandomProbe handle on `table` with optional column projection.
 * Pass `num_cols = 0` (with `projected_cols = NULL`) for all columns.
 */
ScandalStatus scandal_probe_open(
    ScandalRuntime *runtime,
    const ScandalTable *table,
    const char *const *projected_cols,
    size_t num_cols,
    ScandalProbe **out_probe,
    ScandalError *out_err);

/** Probes `len` global row IDs and exports results via Arrow C Data Interface. */
ScandalStatus scandal_probe_row_ids(
    ScandalProbe *probe,
    const uint64_t *row_ids,
    size_t len,
    struct ArrowArray *out_array,
    struct ArrowSchema *out_schema,
    ScandalError *out_err);

/** Frees a ScandalProbe. */
void scandal_probe_free(ScandalProbe *probe);

#ifdef __cplusplus
}
#endif

#endif /* SCANDAL_H */
