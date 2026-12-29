// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

#pragma once
#include "duckdb.h"
#include "vortex_duckdb.h"
#include <stdbool.h>

#ifdef __cplusplus
extern "C" {
#endif

// Raw storage for local reads. Free it with the original nonzero size.
void *duckdb_vx_read_allocate(size_t size);
void duckdb_vx_read_free(void *ptr, size_t size);

// A file opened for positional reads through a client context's file system.
typedef struct duckdb_vx_fs_file_ *duckdb_vx_fs_file;

// Opens `path` for reading through the file system of `client_context`, which must outlive the
// file. Returns null and sets `error_out` on failure.
duckdb_vx_fs_file duckdb_vx_fs_open(duckdb_client_context client_context,
                                    const char *path,
                                    size_t path_len,
                                    duckdb_vx_error *error_out);

bool duckdb_vx_interrupted(duckdb_client_context context);
// The `memory_limit` of the database, in bytes.
uint64_t duckdb_vx_memory_limit(duckdb_client_context context, uintptr_t *manager);
typedef struct {
    const char *path;
    size_t len;
    bool has_size;
    idx_t size;
    bool has_time;
    int64_t modified_ms;
    const char *revision;
    size_t revision_len;
} duckdb_vx_entry;

duckdb_state duckdb_vx_list(duckdb_client_context context, const char *path, size_t len,
                             void *output, void (*append)(void *, const duckdb_vx_entry *),
                             duckdb_vx_error *error_out);
duckdb_state duckdb_vx_path_size(duckdb_client_context context, const char *path, size_t len,
                                     idx_t *size, bool *exists, duckdb_vx_error *error_out);

// Optional validation of a previously parsed footer, using an already-open handle.
// The returned bytes are owned by the handle until the next call or close.
duckdb_state duckdb_vx_fs_version(duckdb_vx_fs_file file, const char **tag, size_t *len, duckdb_vx_error *error_out);

// The identity of this execution. No context pointer survives the query.
bool duckdb_vx_active_query(duckdb_client_context client_context, idx_t *connection, idx_t *query);

// Reads exactly `len` bytes at `offset` into `buffer`.
duckdb_state
duckdb_vx_fs_read(duckdb_vx_fs_file file, void *buffer, idx_t len, idx_t offset, duckdb_vx_error *error_out);

// The file's length in bytes.
duckdb_state duckdb_vx_fs_size(duckdb_vx_fs_file file, idx_t *size_out, duckdb_vx_error *error_out);

// Returns true iff `file` is backed by DuckDB's concrete stateless `LocalFileSystem` on-disk
// uncompressed handle opened with `FILE_FLAGS_PARALLEL_ACCESS` (safe for concurrent positional
// reads across threads).
bool duckdb_vx_fs_is_local_parallel_safe(duckdb_vx_fs_file file);

// Reads handle-backed local file identity (`file_size`, `last_modification_time` in microseconds
// since Unix epoch, `device_id`, `file_id`) directly from `file`'s already-open `FileHandle` via
// `FileSystem::Stats`. Returns false if the handle is not a local parallel-safe file or lacks a
// complete stat identity.
bool duckdb_vx_fs_local_stats(duckdb_vx_fs_file file,
                              uint64_t *size_out,
                              int64_t *mtime_us_out,
                              uint64_t *device_id_out,
                              uint64_t *file_id_out,
                              duckdb_vx_error *error_out);

// Returns true iff `path` is handled directly by DuckDB's standard LocalFileSystem with external
// access unrestricted (no allowed_directories/allowed_paths sandbox or custom/virtual FS handler),
// so a direct OS stat() cannot bypass DuckDB filesystem semantics or sandboxing.
bool duckdb_vx_fs_can_stat_local(duckdb_client_context client_context,
                                 const char *path,
                                 size_t path_len);

void duckdb_vx_fs_close(duckdb_vx_fs_file file);

// The tasks a scan returns with a blocked result.
typedef struct duckdb_vx_async_tasks_ *duckdb_vx_async_tasks;

// Adds a task that runs `duckdb_io_task_execute(task)` and then frees it with
// `duckdb_io_task_free(task)`. `io_size` is the number of bytes the task reads, or 0.
void duckdb_vx_async_tasks_push(duckdb_vx_async_tasks tasks, void *task, idx_t io_size);

// Implemented in Rust: runs a task pushed by `duckdb_reader_scan`, setting `error_out` if it
// fails, and frees it.
void duckdb_io_task_execute(void *task, duckdb_vx_error *error_out);
void duckdb_io_task_free(void *task);

// The tasks that read for one scan on DuckDB's async pool, next to the tasks of the pipelines.
// No scan waits for them as a whole: whoever needs what one has read is woken on its own.
typedef struct duckdb_vx_readers_ *duckdb_vx_readers;

// The readers of a scan in `context`, or null if DuckDB has no async threads. `threads` is how
// many there are.
duckdb_vx_readers duckdb_vx_readers_new(duckdb_client_context context, idx_t *threads);

// Takes ownership. Either executes the reader once or frees it without running it.
duckdb_state duckdb_vx_readers_schedule(duckdb_vx_readers readers, void *reader, duckdb_vx_error *error_out);

// The caller helps complete the scheduled work, including nested metadata requests.
duckdb_state duckdb_vx_readers_join(duckdb_vx_readers readers, duckdb_vx_error *error_out);

// Drops those that have not begun a step and waits for the steps that run. No step begins later.
void duckdb_vx_readers_end(duckdb_vx_readers readers);
void duckdb_vx_readers_free(duckdb_vx_readers readers);

// Both consume the reader.
void duckdb_reader_execute(void *reader);
void duckdb_reader_free(void *reader);

// The interrupt state of a DuckDB task, through which a parked task is rescheduled.
typedef struct duckdb_vx_interrupt_ *duckdb_vx_interrupt;

// Copies `interrupt`, which is borrowed for one scan call, so that it can reschedule the task
// after the call returns.
duckdb_vx_interrupt duckdb_vx_interrupt_copy(duckdb_vx_interrupt interrupt);

// Reschedules the parked task of a copied interrupt state, then frees the copy. DuckDB requires
// exactly one call for each scan that returned DUCKDB_VX_SCAN_PARKED: its executor waits until
// the task has parked, so a call with no park to match never returns.
void duckdb_vx_interrupt_reschedule(duckdb_vx_interrupt interrupt);

// Frees a copied interrupt state without rescheduling its task.
void duckdb_vx_interrupt_free(duckdb_vx_interrupt interrupt);

// What one call of a reader's scan produced.
typedef enum {
    // The reader has no more rows.
    DUCKDB_VX_SCAN_FINISHED,
    // The chunk holds rows, or is empty and the reader may produce more.
    DUCKDB_VX_SCAN_HAVE_MORE_OUTPUT,
    // The scan waits on reads: run the pushed tasks on the async pool, then scan again.
    DUCKDB_VX_SCAN_BLOCKED_ON_READS,
    // The scan waits on reads in flight elsewhere and has taken a copy of the task's interrupt
    // state: return a blocked result without tasks, and the copy reschedules the task.
    DUCKDB_VX_SCAN_PARKED,
} duckdb_vx_scan_status;

#ifdef __cplusplus
}
#endif
