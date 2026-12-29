// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

#include "file_system.h"
#include "error.hpp"

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/virtual_file_system.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_file_opener.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/parallel/async_result.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckdb/parallel/task_executor.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/storage/buffer_manager.hpp"

#include <exception>
#include <utility>

using namespace duckdb;

// Returned buffers can outlive both the scan and its client context.
extern "C" void *duckdb_vx_read_allocate(size_t size) {
    try {
        return Allocator::DefaultAllocator().AllocateData(size);
    } catch (...) {
        return nullptr;
    }
}

extern "C" void duckdb_vx_read_free(void *ptr, size_t size) {
    try {
        Allocator::DefaultAllocator().FreeData(static_cast<data_ptr_t>(ptr), size);
    } catch (...) {
        // A failed free cannot be retried safely or unwind into Rust.
        std::terminate();
    }
}

namespace {

struct VortexFsFile {
    unique_ptr<FileHandle> handle;
    string version;
};

// A Rust I/O task. It is freed, completing its read with an error if it never ran, when DuckDB
// destroys it.
class VortexIoTask final : public AsyncTask {
public:
    VortexIoTask(void *task_p, idx_t io_size_p) : task(task_p), io_size(io_size_p) {
    }
    VortexIoTask(const VortexIoTask &) = delete;
    VortexIoTask &operator=(const VortexIoTask &) = delete;
    ~VortexIoTask() override {
        duckdb_io_task_free(task);
    }

    void Execute() override {
        duckdb_vx_error error = nullptr;
        duckdb_io_task_execute(task, &error);
        if (error) {
            throw IOException(IntoErrString(error));
        }
    }

    idx_t GetIOSize() const override {
        return io_size;
    }

private:
    void *task;
    idx_t io_size;
};

class ReaderTask final : public BaseExecutorTask {
public:
    ReaderTask(TaskExecutor &executor, void *reader_p) : BaseExecutorTask(executor), reader(reader_p) {
    }
    ReaderTask(const ReaderTask &) = delete;
    ReaderTask &operator=(const ReaderTask &) = delete;
    ~ReaderTask() override {
        if (reader) {
            duckdb_reader_free(reader);
        }
    }

    void ExecuteTask() override {
        duckdb_reader_execute(std::exchange(reader, nullptr));
    }

    string TaskType() const override {
        return "ScandalReader";
    }

private:
    void *reader;
};

} // namespace

extern "C" duckdb_vx_readers duckdb_vx_readers_new(duckdb_client_context client_context, idx_t *threads) {
    try {
        auto &context = *reinterpret_cast<ClientContext *>(client_context);
        *threads = TaskScheduler::GetScheduler(context).NumberOfAsyncThreads();
        return *threads == 0 ? nullptr
                             : reinterpret_cast<duckdb_vx_readers>(new TaskExecutor(context, TaskSchedulerType::ASYNC));
    } catch (...) {
        *threads = 0;
        return nullptr;
    }
}

extern "C" duckdb_state duckdb_vx_readers_schedule(duckdb_vx_readers readers, void *reader, duckdb_vx_error *error_out) {
    auto &executor = *reinterpret_cast<TaskExecutor *>(readers);
    unique_ptr<BaseExecutorTask> task;
    try {
        task = make_uniq<ReaderTask>(executor, reader);
    } catch (...) {
        duckdb_reader_free(reader);
    }
    return TryWrap(error_out, [&] {
        if (!task) {
            throw OutOfMemoryException("no memory for a read task");
        }
        executor.ScheduleTask(std::move(task));
    });
}

extern "C" duckdb_state duckdb_vx_readers_join(duckdb_vx_readers readers, duckdb_vx_error *error_out) {
    return TryWrap(error_out, [&] { reinterpret_cast<TaskExecutor *>(readers)->WorkOnTasks(); });
}

extern "C" void duckdb_vx_readers_end(duckdb_vx_readers readers) {
    reinterpret_cast<TaskExecutor *>(readers)->CancelAndDrain();
}

extern "C" void duckdb_vx_readers_free(duckdb_vx_readers readers) {
    delete reinterpret_cast<TaskExecutor *>(readers);
}

extern "C" duckdb_vx_fs_file duckdb_vx_fs_open(duckdb_client_context client_context,
                                               const char *path,
                                               size_t path_len,
                                               duckdb_vx_error *error_out) {
    VortexFsFile *result = nullptr;
    const duckdb_state state = TryWrap(error_out, [&] {
        auto &context = *reinterpret_cast<ClientContext *>(client_context);
        auto &fs = FileSystem::GetFileSystem(context);
        const string name(path, path_len);
        auto flags = FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_PARALLEL_ACCESS;
        if (FileSystem::IsRemoteFile(name)) {
            // DuckDB owns cache capacity, validation and opt-out. Preserve the ranges
            // coalesced by Scandal unless the host explicitly overrides request sizing.
            flags.SetCachingMode(CachingMode::CACHE_REMOTE_ONLY);
            flags.SetRequestSizing(RequestSizing::BY_READER);
        }
        auto handle = fs.OpenFile(name, flags);
        result = new VortexFsFile {std::move(handle), {}};
    });
    if (state != DuckDBSuccess) {
        return nullptr;
    }
    return reinterpret_cast<duckdb_vx_fs_file>(result);
}

extern "C" bool duckdb_vx_interrupted(duckdb_client_context context) {
    return reinterpret_cast<ClientContext *>(context)->IsInterrupted();
}

extern "C" uint64_t duckdb_vx_memory_limit(duckdb_client_context context, uintptr_t *manager) {
    auto &pool = BufferManager::GetBufferManager(*reinterpret_cast<ClientContext *>(context));
    *manager = reinterpret_cast<uintptr_t>(&pool);
    return pool.GetMaxMemory();
}

extern "C" duckdb_state duckdb_vx_list(duckdb_client_context context, const char *path, size_t len,
                                       void *output, void (*append)(void *, const duckdb_vx_entry *),
                                       duckdb_vx_error *error_out) {
    return TryWrap(error_out, [&] {
        auto &fs = FileSystem::GetFileSystem(*reinterpret_cast<ClientContext *>(context));
        for (const auto &file : fs.Glob(string(path, len) + "/*")) {
            duckdb_vx_entry entry = {};
            entry.path = file.path.data();
            entry.len = file.path.size();
            string revision;
            if (file.extended_info) {
                auto &info = *file.extended_info;
                entry.has_size = info.TryGetOption("file_size", entry.size) || info.TryGetOption("size", entry.size);
                timestamp_t modified;
                if (info.TryGetOption("last_modified", modified)) {
                    entry.has_time = true;
                    entry.modified_ms = Timestamp::GetEpochMs(modified);
                }
                if (info.TryGetOption("etag", revision) && !revision.empty()) {
                    entry.revision = revision.data();
                    entry.revision_len = revision.size();
                }
            }
            append(output, &entry);
        }
    });
}

extern "C" duckdb_state duckdb_vx_path_size(duckdb_client_context context, const char *path, size_t len,
                                              idx_t *size, bool *exists, duckdb_vx_error *error_out) {
    return TryWrap(error_out, [&] {
        auto &fs = FileSystem::GetFileSystem(*reinterpret_cast<ClientContext *>(context));
        const string name(path, len);
        auto handle = fs.OpenFile(name, FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_NULL_IF_NOT_EXISTS);
        *exists = bool(handle);
        *size = handle ? handle->GetFileSize() : 0;
    });
}

extern "C" duckdb_state duckdb_vx_fs_version(duckdb_vx_fs_file file,
                                               const char **tag,
                                               size_t *len,
                                               duckdb_vx_error *error_out) {
    return TryWrap(error_out, [&] {
        auto &opened = *reinterpret_cast<VortexFsFile *>(file);
        try {
            opened.version = opened.handle->file_system.GetVersionTag(*opened.handle);
        } catch (const NotImplementedException &) {
            opened.version.clear();
        }
        *tag = opened.version.data();
        *len = opened.version.size();
    });
}

extern "C" bool duckdb_vx_active_query(duckdb_client_context client_context, idx_t *connection, idx_t *query) {
    try {
        auto &context = *reinterpret_cast<ClientContext *>(client_context);
        if (!context.HasActiveTransaction()) {
            return false;
        }
        *connection = context.GetConnectionId();
        *query = context.transaction.GetActiveQuery();
        return *query != MAXIMUM_QUERY_ID;
    } catch (...) {
        // Unknown query identity always forces a fresh open.
        return false;
    }
}

extern "C" duckdb_state duckdb_vx_fs_read(duckdb_vx_fs_file file,
                                          void *buffer,
                                          idx_t len,
                                          idx_t offset,
                                          duckdb_vx_error *error_out) {
    return TryWrap(error_out, [&] { reinterpret_cast<VortexFsFile *>(file)->handle->Read(buffer, len, offset); });
}

extern "C" duckdb_state duckdb_vx_fs_size(duckdb_vx_fs_file file, idx_t *size_out, duckdb_vx_error *error_out) {
    return TryWrap(error_out, [&] { *size_out = reinterpret_cast<VortexFsFile *>(file)->handle->GetFileSize(); });
}

extern "C" bool duckdb_vx_fs_is_local_parallel_safe(duckdb_vx_fs_file file) {
    if (!file) {
        return false;
    }
    auto &handle = *reinterpret_cast<VortexFsFile *>(file)->handle;
    return handle.file_system.IsLocalFileSystem() && handle.file_system.GetName() == "LocalFileSystem" &&
           handle.OnDiskFile() && handle.GetFileCompressionType().IsUncompressed() &&
           handle.GetFlags().RequireParallelAccess();
}

extern "C" bool duckdb_vx_fs_local_stats(duckdb_vx_fs_file file,
                                         uint64_t *size_out,
                                         int64_t *mtime_us_out,
                                         uint64_t *device_id_out,
                                         uint64_t *file_id_out,
                                         duckdb_vx_error *error_out) {
    bool valid = false;
    const duckdb_state state = TryWrap(error_out, [&] {
        if (!duckdb_vx_fs_is_local_parallel_safe(file)) {
            return;
        }
        auto &handle = *reinterpret_cast<VortexFsFile *>(file)->handle;
        const auto meta = handle.file_system.Stats(handle);
        if (meta.file_size < 0 || !meta.last_modification_time.IsFinite() || !meta.device_id.IsValid() ||
            !meta.file_id.IsValid()) {
            return;
        }
        *size_out = static_cast<uint64_t>(meta.file_size);
        *mtime_us_out = meta.last_modification_time.value;
        *device_id_out = static_cast<uint64_t>(meta.device_id.GetIndex());
        *file_id_out = static_cast<uint64_t>(meta.file_id.GetIndex());
        valid = true;
    });
    return state == DuckDBSuccess && valid;
}

extern "C" bool duckdb_vx_fs_can_stat_local(duckdb_client_context client_context,
                                            const char *path,
                                            size_t path_len) {
    try {
        auto &context = *reinterpret_cast<ClientContext *>(client_context);
        const string name(path, path_len);
        if (FileSystem::IsRemoteFile(name)) {
            return false;
        }
        auto &config = DBConfig::GetConfig(context);
        ClientContextFileOpener opener(context);
        if (!config.CanAccessFile(name, FileType::FILE_TYPE_REGULAR, opener)) {
            return false;
        }
        auto &fs = FileSystem::GetFileSystem(context);
        if (fs.GetName() == "VirtualFileSystem") {
            auto &vfs = fs.Cast<VirtualFileSystem>();
            auto &default_fs = vfs.GetDefaultFileSystem();
            return default_fs.IsLocalFileSystem() && default_fs.GetName() == "LocalFileSystem" &&
                   vfs.ListSubSystems().empty();
        }
        return fs.IsLocalFileSystem() && fs.GetName() == "LocalFileSystem";
    } catch (...) {
        return false;
    }
}

extern "C" void duckdb_vx_fs_close(duckdb_vx_fs_file file) {
    delete reinterpret_cast<VortexFsFile *>(file);
}

extern "C" void duckdb_vx_async_tasks_push(duckdb_vx_async_tasks tasks, void *task, idx_t io_size) {
    unique_ptr<AsyncTask> wrapped;
    try {
        wrapped = make_uniq<VortexIoTask>(task, io_size);
    } catch (...) {
        duckdb_io_task_free(task);
        throw;
    }
    reinterpret_cast<vector<unique_ptr<AsyncTask>> *>(tasks)->push_back(std::move(wrapped));
}

// These run from a Rust waker, which a C++ exception must not unwind through. Copying weak
// pointers and rescheduling a task throw only when memory runs out, so that ends the process.
extern "C" duckdb_vx_interrupt duckdb_vx_interrupt_copy(duckdb_vx_interrupt interrupt) {
    try {
        return reinterpret_cast<duckdb_vx_interrupt>(
            new InterruptState(*reinterpret_cast<InterruptState *>(interrupt)));
    } catch (...) {
        std::terminate();
    }
}

extern "C" void duckdb_vx_interrupt_reschedule(duckdb_vx_interrupt interrupt) {
    const unique_ptr<InterruptState> state(reinterpret_cast<InterruptState *>(interrupt));
    try {
        state->Callback();
    } catch (...) {
        std::terminate();
    }
}

extern "C" void duckdb_vx_interrupt_free(duckdb_vx_interrupt interrupt) {
    delete reinterpret_cast<InterruptState *>(interrupt);
}
