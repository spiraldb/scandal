// Linux host for Iceblood's worker threads. All filesystem and clock calls
// stay here. Blood supplies the maximum slice length.
#define _GNU_SOURCE
#include "scandal_table.h"
#include "scandal_iceblood.h"
#include <errno.h>
#include <pthread.h>
#include <fcntl.h>
#include <limits.h>
#include <linux/futex.h>
#include <stdatomic.h>
#include <sys/syscall.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

scandal_iceblood_vectors *ibq_vectors(const void *, scandal_batch *, size_t, bool, scandal_error **);
bool ibq_copy(scandal_iceblood_vectors *, size_t, size_t, size_t, uint8_t *, size_t, scandal_error **);
int32_t ibq_register(const scandal_session *);
int32_t ibq_field(const scandal_plan *, size_t, const uint8_t **, size_t *);
bool ibq_can_sum(const void *, const scandal_plan *, bool);
void *ibq_new(void);
void ibq_free(void *);
int32_t ibq_project(void *, const uint8_t *, size_t, const uint8_t *, size_t);
int32_t ibq_filter(void *, const uint8_t *, size_t);
int32_t ibq_only(void *, const uint64_t *, size_t);
int32_t ibq_member(void *, size_t, const uint8_t *, size_t);
int32_t ibq_nonempty(void *, size_t);
int32_t ibq_contains(void *, size_t, const uint8_t *, size_t);
int32_t ibq_range(void *, size_t, int64_t, int64_t, int32_t, int64_t);
int32_t ibq_text_bound(void *, size_t, int32_t, int32_t, const uint8_t *, size_t);
int32_t ibq_measures(void *, size_t, int32_t);
int32_t ibq_first(void *, uint64_t);
int32_t ibq_topn(void *, size_t, int32_t, int32_t, uint64_t);
scandal_scan *ibq_start(void *, const scandal_session *, const scandal_plan *,
                        const scandal_config *, int32_t, bool);
int32_t ibq_merge(void *, scandal_batch *);
int32_t ibq_finish(void *, uint64_t *);
int32_t ibq_total(void *, size_t, int64_t *, uint64_t *, uint64_t *, int64_t *, int64_t *);

// Blood checks for cancellation between calls. Bound both network and memory
// waits by the same interval so either wait returns control to the caller.
enum { CANCEL_POLL_MS = 10 };

typedef struct {
    _Atomic uint32_t generation, waiters;
} wake_state;

static void wake_all(void *context) {
    wake_state *state = context;
    atomic_fetch_add(&state->generation, 1);
    if (atomic_load(&state->waiters))
        syscall(SYS_futex, &state->generation, FUTEX_WAKE_PRIVATE, INT_MAX, NULL, NULL, 0);
}

typedef struct {
    wake_state *wake; // Borrowed from host.
    scandal_session *session;
    scandal_host *host;
    scandal_memory *memory;
    scandal_formats *formats;
} ib_session;

typedef struct {
    uint64_t reads, bytes, batches, rows;
} counts;

typedef struct listing {
    int *fds;
    size_t suffixes_remaining;
#ifdef IBSC_S3
    char **urls;
    uint64_t *sizes;
#endif
    size_t len, capacity;
    scandal_object *objects;
    scandal_file **files;
    size_t sample[2], samples;
    scandal_load **loads;
    scandal_plan **plans;
    ib_session *session;
} listing;

enum { PROJECT, TOTALS, GROUPED, DISTINCT };

typedef struct {
    struct team *team;
    size_t joined_workers; // Leader counts successful seat claims, including its own.
    bool ordered, publish, text_order, local_io, final_worker;
    uint8_t *bound;
    size_t bound_len, bound_column;
    bool descending;
    wake_state *wake;
    uint32_t observed;
    int fd;
    uint64_t size;
    scandal_format *format;
#ifdef IBSC_S3
    struct remote *remote;
#endif
    listing *listing;
    size_t alignment;
    char *name;
    void *builder;
    ib_session *app, *execution;
    scandal_plan *pending;
    const scandal_session *session;
    scandal_object object;
    scandal_config config;
    scandal_error *error;
    scandal_load *load;
    scandal_plan *plan;
    scandal_scan *scan;
    scandal_worker *worker;
    scandal_iceblood_vectors *vectors;
    counts stats;
    _Atomic bool reported_binding;
    bool cancelled, failed, offer, rows_only, dictionaries_enabled, done;
    int32_t mode;
    uint64_t row, rows, n, total_rows, whole;
    uint64_t dictionaries, dictionary_rows, dictionary_entries, dictionary_bytes, weighted_rows;
    bool expressions;
    size_t columns, place_slot; // Real width and one-based virtual slot (zero if absent).
    uint64_t *positions;
    size_t capacity;
    scandal_iceblood_view *views;
    // The dictionary map and the IDs it names live until the final slice.
} local;

#include "workers.h"

static uint64_t now(void *context) {
    (void)context;
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (uint64_t)t.tv_sec * 1000000000 + t.tv_nsec;
}

static void *allocate(void *context, size_t size, size_t align) {
    (void)context;
    void *ptr;
    if (align < sizeof(void *)) align = sizeof(void *);
    return posix_memalign(&ptr, align, size) ? NULL : ptr;
}

static void release(void *context, void *ptr, size_t size, size_t align) {
    (void)context;
    (void)size;
    (void)align;
    free(ptr);
}

static scandal_bytes bytes(const char *s) {
    return (scandal_bytes){(const uint8_t *)s, strlen(s)};
}

// Sample before stepping. A signal between step and wait makes FUTEX_WAIT
// return immediately. Blood joins all workers before releasing the session.
static void wait_for_progress(local *h) {
    struct timespec timeout = {.tv_nsec = CANCEL_POLL_MS * 1000000L};
    atomic_fetch_add(&h->wake->waiters, 1);
    syscall(SYS_futex, &h->wake->generation, FUTEX_WAIT_PRIVATE, h->observed, &timeout, NULL, 0);
    atomic_fetch_sub(&h->wake->waiters, 1);
}

static void local_read(local *h, scandal_read *read);

#ifdef IBSC_S3
static bool listing_load(local *h, size_t i, uint64_t size, scandal_buffer *buf);
#include "remote.h"
#endif

void ibsc_free(ib_session *s) {
    scandal_memory_free(s->memory);
    scandal_host_free(s->host);
    scandal_formats_free(s->formats);
    scandal_session_free(s->session);
    free(s);
}

// Returning shared memory can wake a scheduler after its last seat closes.
// The final host callback reference owns the futex for that entire interval.
static bool init_host(ib_session *s, uint64_t (*clock_fn)(void *)) {
    s->wake = calloc(1, sizeof(*s->wake));
    if (!s->wake) return false;
    scandal_callbacks callbacks = {
        .context = s->wake, .clock = clock_fn, .notify = wake_all, .reader = wake_all,
        .release = free
    };
    s->host = scandal_host_new(&callbacks, NULL);
    if (!s->host) free(s->wake);
    return s->host != NULL;
}

ib_session *ibsc_session(size_t budget) {
#ifdef IBSC_S3
    if (pthread_once(&curl_once, init_curl) || curl_status != CURLE_OK) {
        fprintf(stderr, "ScanDAL: curl initialization failed\n");
        return NULL;
    }
#endif
    ib_session *s = calloc(1, sizeof(*s));
    if (!s) return NULL;
    scandal_allocator allocator = {.allocate = allocate, .deallocate = release};
    s->session = scandal_session_new(&allocator, NULL);
    s->formats = scandal_iceblood_formats_default();
    s->memory = scandal_memory_new(budget, NULL, NULL);
    if (!s->session || !s->memory || !init_host(s, now) || !s->formats || ibq_register(s->session)) {
        ibsc_free(s);
        return NULL;
    }
    return s;
}

void ibsc_cancel(local *h) {
    h->cancelled = true;
#ifdef IBSC_S3
    if (!h->team) remote_close(h);
#endif
    if (h->team) {
        int running = 0;
        atomic_compare_exchange_strong(&h->team->stopped, &running, 1);
#ifdef IBSC_S3
        if (h->remote && h->remote->multi) curl_multi_wakeup(h->remote->multi);
#endif
    }
    if (h->scan) scandal_scan_cancel(h->scan, bytes("cancelled"));
}

static void fail_worker(local *h) {
    h->failed = true;
    if (h->team) {
        atomic_store(&h->team->stopped, -1);
        if (h->scan) scandal_scan_cancel(h->scan, bytes("worker failed"));
    }
}

void ibsc_stats(local *h, uint64_t *out, size_t n) {
    counts c = h->stats;
    // Only the last DONE seat sees all issued reads. A cancelled scan has
    // no final seat, so the leader reports the cancellation snapshot.
    if (h->scan && (!h->team || h->final_worker ||
                    (h == h->team->leader && atomic_load(&h->team->stopped)))) {
        scandal_stats *stats = scandal_scan_stats(h->scan);
        for (size_t i = 0; i < scandal_stats_len(stats); ++i) {
            scandal_metric m = scandal_stats_get(stats, i);
            if (m.name.len == 5 && !memcmp(m.name.data, "reads", 5)) c.reads += m.value;
            if (m.name.len == 10 && !memcmp(m.name.data, "bytes_read", 10)) c.bytes += m.value;
        }
        scandal_stats_free(stats);
    }
    if (n == 4) {
        out[0] = c.reads;
        out[1] = c.bytes;
        out[2] = c.batches;
        out[3] = c.rows;
    }
    if (h->team) return;
    if (getenv("SCANDAL_TRACE") && h->dictionaries)
        fprintf(stderr, "scandal dictionaries=%lu dictionary_rows=%lu entries=%lu dictionary_bytes=%lu file=%s\n",
                h->dictionaries, h->dictionary_rows, h->dictionary_entries, h->dictionary_bytes, h->name);
    if (getenv("SCANDAL_TRACE") && h->expressions)
        fprintf(stderr, "scandal expression_rows=%lu file=%s\n", h->stats.rows + h->total_rows, h->name);
    if (getenv("SCANDAL_TRACE") && h->mode == DISTINCT && h->done)
        fprintf(stderr, "scandal distinct_rows=%lu file=%s\n", h->stats.rows, h->name);
    if (getenv("SCANDAL_TRACE") && h->weighted_rows)
        fprintf(stderr, "scandal weighted_rows=%lu file=%s\n", h->weighted_rows, h->name);
    if (getenv("SCANDAL_TRACE") && h->mode == TOTALS && h->done)
        fprintf(stderr, "scandal total_rows=%lu file=%s\n", h->total_rows, h->name);
    if (getenv("SCANDAL_TRACE"))
        fprintf(stderr, "scandal reads=%lu bytes=%lu batches=%lu rows=%lu file=%s\n",
                c.reads, c.bytes, c.batches, c.rows, h->name);
}

static void local_read(local *h, scandal_read *read) {
    scandal_span span = scandal_read_span(read);
    int fd = span.object == 0 ? h->fd : -1;
    if (h->listing) {
        listing *l = h->listing;
        fd = l->fds && span.object < l->len ? l->fds[span.object] : -1;
    }
    if (fd < 0) {
        scandal_read_fail(read, NULL, bytes("invalid local file object"));
        return;
    }
    if (!h->scan) {
        h->stats.reads++;
        h->stats.bytes += span.len;
    }
    uint64_t sent = now(NULL);
    uint8_t *buf = allocate(NULL, span.len, h->alignment);
    size_t done = 0;
    while (buf && done < span.len) {
        ssize_t n = pread(fd, buf + done, span.len - done, span.offset + done);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) break;
        done += n;
    }
    if (done != span.len) {
        free(buf);
        scandal_read_fail(read, &sent, bytes("incomplete local file read"));
        return;
    }
    scandal_buffer buffer = {.data = buf, .len = done, .release = free, .owner = buf};
    scandal_read_complete(read, &sent, &buffer);
}

#include "listing.h"

void ibsc_close(local *h) {
    if (!h->cancelled && h->error)
        fprintf(stderr, "ScanDAL: %s\n", scandal_error_message(h->error));
    if (h->team && h->scan && !h->done && !h->cancelled &&
        !atomic_load(&h->team->stopped)) fail_worker(h);
    // Only this seat uses its worker, error and output buffers. The leader's
    // shared scan, transport and stats stay live through the last leave.
    scandal_error_free(h->error);
    scandal_iceblood_release(h->vectors);
    scandal_worker_free(h->worker);
    release(NULL, h->positions, h->capacity * sizeof(uint64_t), _Alignof(uint64_t));
    free(h->views);
    if (h->team) {
        h = leave_team(h);
        if (!h) return;
        if (h->scan && getenv("SCANDAL_TRACE")) ibsc_stats(h, NULL, 0);
    }
    if (h->scan && getenv("SCANDAL_TRACE"))
        fprintf(stderr, "scandal scan workers=%zu\n", h->joined_workers);
#ifdef IBSC_S3
    remote_close(h);
#endif
    scandal_format_free(h->format);
    scandal_scan_free(h->scan);
    scandal_plan_free(h->pending);
    scandal_plan_free(h->plan);
    scandal_load_free(h->load);
    listing_free(h->listing);
    if (h->builder) ibq_free(h->builder);
    if (h->fd >= 0) close(h->fd);
    free(h->bound);
    free(h->name);
    if (h->execution) {
        scandal_host_free(h->execution->host);
        free(h->execution);
    }
    free(h);
}

local *ibsc_open(ib_session *s, const char *path, size_t len) {
    scandal_buffer suffix = {0};
    local *h = calloc(1, sizeof(*h));
    if (!h) return NULL;
    h->wake = s->wake;
    h->fd = -1;
    h->app = s;
    h->session = s->session;
    h->config.reads = 1;
    h->name = strndup(path, len);
    if (!h->name || strlen(h->name) != len) goto fail;
    h->object.name = bytes(h->name);
    h->format = scandal_formats_of(s->formats, h->object.name);
    if (!h->format) {
        fprintf(stderr, "ScanDAL: no registered file reader matches the path extension\n");
        goto fail;
    }
    h->alignment = scandal_format_alignment(h->format);
    if (!strncmp(h->name, "s3://", 5)) {
#ifdef IBSC_S3
        if (!remote_open(h)) goto fail;
        h->config.reads = 0;
#else
        fprintf(stderr, "ScanDAL: S3 requires a libcurl build\n");
        goto fail;
#endif
    } else {
        struct stat st;
        h->local_io = true;
        h->fd = open(h->name, O_RDONLY | O_CLOEXEC);
        if (h->fd < 0 || fstat(h->fd, &st)) goto fail;
        h->size = st.st_size;
    }
    h->config.resources = (scandal_resources){
        .host = s->host, .memory = s->memory, .objects = &h->object, .objects_len = 1
    };
    if (h->fd < 0) h->config.resources.link = scandal_object_store();
    scandal_lookup *check = scandal_format_check(h->format, h->object.name, h->session, &h->error);
    if (!check) goto fail;
    bool ready = scandal_lookup_question(check) == SCANDAL_READY;
    scandal_lookup_free(check);
    if (!ready) goto fail;
#ifdef IBSC_S3
    if (h->remote) {
        if (!scandal_format_trailer(h->format)) goto fail;
        while (!suffix.data)
            if (!remote_suffixes(h, &suffix)) goto fail;
    }
#endif
    scandal_span first = suffix.data ? scandal_span_trailer(0, h->size)
                                     : scandal_span_first(0, h->size, 1, h->config.resources.link);
    scandal_file *file = scandal_format_open(h->format, h->session, first, &h->error);
    if (!file) goto fail;
    h->load = scandal_load_new(file, &h->config.resources, &h->error);
    scandal_file_free(file);
    if (!h->load) goto fail;
    if (suffix.data) {
        bool supplied = scandal_load_supply(h->load, first, &suffix, &h->error);
        suffix.owner = NULL;
        if (!supplied) goto fail;
    }
    if (!(h->builder = ibq_new())) goto fail;
    return h;
fail:
    free(suffix.owner);
    ibsc_close(h);
    return NULL;
}

typedef struct {
    ib_session *app;
    scandal_memory *memory;
} ib_run;

ib_run *ibsc_run(ib_session *app, size_t budget) {
    if (!app) return NULL;
    ib_run *run = malloc(sizeof(*run));
    if (!run) return NULL;
    run->app = app;
    run->memory = scandal_memory_new(budget, NULL, NULL);
    if (!run->memory) {
        free(run);
        return NULL;
    }
    return run;
}

void ibsc_run_free(ib_run *run) {
    scandal_memory_free(run->memory);
    free(run);
}

// Blood joins all scans before releasing the run. Each execution has a
// private wake target and transport, even when it borrows the same binding.
local *ibsc_scan(local *bound, ib_run *run, uint64_t capacity, uint64_t files) {
    if (!run || !files || files > SCANDAL_MAX_FILES) return NULL;
    if (bound && (bound->app != run->app || !bound->plan)) return NULL;
    ib_session *s = calloc(1, sizeof(*s));
    if (!s) return NULL;
    s->session = run->app->session;
    s->formats = run->app->formats;
    s->memory = run->memory;
    local *h = NULL;
    if (init_host(s, now))
        h = !bound || files > 1 ? ibsc_listing(s, capacity) : calloc(1, sizeof(*h));
    if (!h) {
        scandal_host_free(s->host);
        free(s);
        return NULL;
    }
    h->execution = s;
    h->fd = -1;
    // A late read can exclude the file used for binding. Submit all remaining
    // occurrences together, including a singleton, through the listing driver.
    if (!bound) return h;
    h->size = bound->size;
    h->pending = scandal_plan_clone(bound->plan);
    if (!h->pending) goto fail;
    // A binding can feed several scans. Charge its physical reads once.
    if (!atomic_exchange(&bound->reported_binding, true)) h->stats = bound->stats;
    if (bound->local_io) {
        h->fd = fcntl(bound->fd, F_DUPFD_CLOEXEC, 0);
        if (h->fd < 0) goto fail;
    }
    if (h->listing) {
        if (ibsc_add(h, bound->name, strlen(bound->name))) goto fail;
        return h;
    }
    h->session = s->session;
    h->wake = s->wake;
    h->alignment = bound->alignment;
    h->local_io = bound->local_io;
    h->name = strdup(bound->name);
    if (!h->name || !(h->builder = ibq_new())) goto fail;
    h->object.name = bytes(h->name);
    h->config.reads = bound->config.reads;
    h->config.resources = (scandal_resources){
        .host = s->host, .memory = s->memory, .objects = &h->object, .objects_len = 1,
        .link = bound->config.resources.link
    };
#ifdef IBSC_S3
    if (!h->local_io && !remote_open(h)) goto fail;
#endif
    return h;
fail:
    ibsc_close(h);
    return NULL;
}

int32_t ibsc_project(local *h, const uint8_t *name, size_t len,
                     const uint8_t *expr, size_t n) {
    if (!loading(h) || h->mode != PROJECT) return -1;
    int32_t rc = ibq_project(h->builder, name, len, expr, n);
    if (!rc && n) h->expressions = true;
    if (!rc) h->columns++;
    return rc;
}

int32_t ibsc_filter(local *h, const uint8_t *expr, size_t n) {
    if (!loading(h) || !n) return -1;
    int32_t rc = ibq_filter(h->builder, expr, n);
    if (!rc) h->expressions = true;
    return rc;
}

int32_t ibsc_place(local *h) {
    if (!loading(h) || h->place_slot || h->mode != PROJECT) return -1;
    h->place_slot = h->columns + 1;
    return 0;
}

int32_t ibsc_only(local *h, const uint64_t *rows, size_t n) {
    return loading(h) ? ibq_only(h->builder, rows, n) : -1;
}

// Both the request builder and the exported vectors omit the virtual slot.
static size_t column(const local *h, size_t i) {
    if (!h->place_slot || i < h->place_slot - 1) return i;
    return i == h->place_slot - 1 ? SIZE_MAX : i - 1;
}

int32_t ibsc_member(local *h, size_t i, const uint8_t *p, size_t len) {
    i = column(h, i);
    return loading(h) && i < h->columns ? ibq_member(h->builder, i, p, len) : -1;
}

int32_t ibsc_nonempty(local *h, size_t i) {
    i = column(h, i);
    return loading(h) && i < h->columns ? ibq_nonempty(h->builder, i) : -1;
}

int32_t ibsc_contains(local *h, size_t i, const uint8_t *literal, size_t len) {
    i = column(h, i);
    if (!loading(h) || i >= h->columns) return -1;
    return ibq_contains(h->builder, i, literal, len);
}

int32_t ibsc_text_bound(local *h, size_t i, int32_t descending, int32_t present,
                        const uint8_t *bytes, size_t len) {
    i = column(h, i);
    if (!h->builder || h->cancelled || h->failed || h->error || h->done ||
        h->mode == TOTALS || i >= h->columns || (present && len && !bytes)) return -1;
    if (!h->scan && !loading(h) && !h->plan) return -1;
    local *owner = h->team ? h->team->leader : h;
    if (h->scan && !h->text_order) return -1;
    if (h->team) pthread_rwlock_wrlock(&h->team->builder);
    int32_t rc = -1;
    uint8_t *copy = NULL;
    if (owner->text_order) {
        if (owner->bound_column != i || owner->descending != !!descending) goto out;
        // Peers may observe an older cutoff after another worker tightened it.
        if (!present) {
            rc = 0;
            goto out;
        }
        if (owner->bound) {
            size_t n = len < owner->bound_len ? len : owner->bound_len;
            int cmp = n ? memcmp(bytes, owner->bound, n) : 0;
            if (!cmp) cmp = (len > owner->bound_len) - (len < owner->bound_len);
            if (descending ? cmp <= 0 : cmp >= 0) {
                rc = 0;
                goto out;
            }
        }
    }
    if (present) {
        copy = malloc(len ? len : 1);
        if (!copy) goto out;
        if (len) memcpy(copy, bytes, len);
    }
    rc = ibq_text_bound(h->builder, i, descending, present, bytes, len);
    if (!rc) {
        if (!owner->text_order) {
            owner->bound_column = i;
            owner->descending = descending != 0;
            owner->text_order = true;
        }
        free(owner->bound);
        owner->bound = copy;
        owner->bound_len = len;
    } else {
        free(copy);
    }
out:
    if (h->team) pthread_rwlock_unlock(&h->team->builder);
    return rc;
}

int32_t ibsc_range(local *h, size_t i, int64_t lo, int64_t hi,
                   int32_t has_exclusion, int64_t excluded) {
    i = column(h, i);
    if (!loading(h) || i >= h->columns) return -1;
    if (getenv("SCANDAL_TRACE"))
        fprintf(stderr, "scandal range=%zu lo=%ld hi=%ld file=%s\n", i, lo, hi, h->name);
    return ibq_range(h->builder, i, lo, hi, has_exclusion, excluded);
}

static bool fetch(local *h, bool idle) {
#ifdef IBSC_S3
    if (h->remote) {
        team *t = h->team;
        if (!t) return remote_drive(h, idle);
        // One caller pumps the shared multi handle. Peers can keep decoding.
        if (atomic_exchange(&t->driving, true)) {
            if (idle) wait_for_progress(h);
            return true;
        }
        // A failed multi handle must never be pumped by the next caller.
        bool ok = atomic_load(&t->stopped) || remote_drive(h, idle);
        if (!ok) fail_worker(h);
        bool handoff = !idle && h->remote->active;
        atomic_store(&t->driving, false);
        if (handoff) wake_all(h->wake);
        return ok;
    }
#endif
    scandal_read *read = h->load ? scandal_load_next_read(h->load) : scandal_scan_next_read(h->scan);
    if (!read) {
        if (idle) wait_for_progress(h);
        return true;
    }
    local_read(h, read);
    return true;
}

static int32_t start(local *h) {
    if (h->ordered) h->config.workers = 1;
    if (h->local_io && h->config.workers)
        h->config.reads = h->config.workers;
    h->scan = ibq_start(h->builder, h->session, h->plan, &h->config, h->mode,
                        h->mode == TOTALS && h->rows_only);
    if (!h->scan) return -1;
    if (getenv("SCANDAL_TRACE"))
        fprintf(stderr, "scandal scan start objects=%zu\n", h->config.resources.objects_len);
    h->worker = scandal_scan_worker(h->scan, &h->error);
    h->joined_workers = h->worker != NULL;
    h->publish = h->worker && h->config.workers > 1;
    return h->worker ? 0 : -1;
}

static int64_t load_plan(local *h, bool schema) {
    h->observed = atomic_load(&h->wake->generation);
    if (h->listing) {
        switch (listing_step(h)) {
        case SCANDAL_IDLE: return -2;
        case SCANDAL_DONE: break;
        default:
            h->failed = true;
            return -1;
        }
    } else if (h->pending) {
        h->plan = h->pending;
        h->pending = NULL;
    } else {
        switch (scandal_load_step(h->load, &h->error)) {
        case SCANDAL_IDLE: return fetch(h, true) ? -2 : -1;
        case SCANDAL_DONE: break;
        default: return -1;
        }
        h->config.resources.link = scandal_load_link(h->load);
        h->plan = scandal_load_finish(h->load, &h->error);
        h->load = NULL;
        if (!h->plan) return -1;
    }
    bool lazy = h->listing && h->listing->files;
    if (schema) {
        h->whole = lazy ? 0 : scandal_plan_count(h->plan).physical;
        return 0;
    }
    if (h->offer && !h->place_slot && ibq_can_sum(h->builder, h->plan, h->rows_only)) {
        // Blood probes the sink with zero before requesting totals. A lazy
        // directory has no count to offer until the final worker merges.
        if (lazy) h->mode = TOTALS;
        else if ((h->whole = scandal_plan_count(h->plan).physical)) return -3;
    }
    return start(h) ? -1 : -2;
}

// Discovery uses a separate open handle. All fields share one metadata load.
static bool discover(local *h) {
    if (!h || h->cancelled || h->failed || h->scan || h->error) return false;
    while (loading(h) && load_plan(h, true) == -2) {}
    return h->plan != NULL;
}

int32_t ibsc_field(uint64_t handle, uint64_t index, uint8_t *buf, size_t cap) {
    local *h = (local *)(uintptr_t)handle;
    if (!discover(h)) return -1;
    const uint8_t *name;
    size_t len;
    int32_t kind = ibq_field(h->plan, index, &name, &len);
    if (kind <= 0) return kind;
    if (!buf || len >= cap || memchr(name, 0, len)) return -1;
    memcpy(buf, name, len);
    buf[len] = 0;
    return kind;
}

static bool positions(local *h, const scandal_batch *batch) {
    if (h->rows > h->capacity) {
        if (h->rows > SIZE_MAX / sizeof(uint64_t)) return false;
        uint64_t *p = allocate(NULL, h->rows * sizeof(*p), _Alignof(uint64_t));
        if (!p) return false;
        release(NULL, h->positions, h->capacity * sizeof(*p), _Alignof(uint64_t));
        h->positions = p;
        h->capacity = h->rows;
    }
    return scandal_batch_positions(batch, h->positions, h->rows, &h->error);
}

static int64_t next_slice(local *h, uint64_t cap) {
    if (h->cancelled || h->failed || h->error || !cap) return -1;
    if (h->done) return 0;
    if (h->team) {
        int stopped = atomic_load(&h->team->stopped);
        if (stopped) return stopped < 0 ? -1 : 0;
    }
    if (!h->worker && loading(h)) {
        int64_t rc = load_plan(h, false);
        if (!h->publish) return rc;
    }
    if (h->publish) {
        h->publish = false;
        return -5;
    }
    if (!h->worker) return -1;
    h->row += h->n;
    h->n = 0;
    if (h->row == h->rows) {
        scandal_iceblood_release(h->vectors);
        h->vectors = NULL;
        h->row = h->rows = 0;
        scandal_batch *batch = NULL;
        h->observed = atomic_load(&h->wake->generation);
        scandal_progress progress = scandal_worker_step(h->worker, &batch, &h->error);
        // A peer can satisfy a LIMIT while this seat is inside step.
        if (h->team && atomic_load(&h->team->stopped)) {
            scandal_batch_free(batch);
            h->cancelled = true;
            return atomic_load(&h->team->stopped) < 0 ? -1 : 0;
        }
        switch (progress) {
        case SCANDAL_CONTINUE:
        case SCANDAL_IDLE:
            return fetch(h, progress == SCANDAL_IDLE) ? -2 : -1;
        case SCANDAL_DONE:
            h->final_worker = last_worker(h->team);
            if (h->final_worker && h->mode == TOTALS) {
                // All other seats have finished merging. Only this seat
                // publishes the result and can subsequently read it.
                if (ibq_finish(h->builder, &h->whole)) return -1;
                h->total_rows = h->whole;
            }
            h->done = true;
            return h->total_rows ? -4 : 0;
        case SCANDAL_OUTPUT:
            if (h->mode == TOTALS) {
                if (h->team) pthread_rwlock_wrlock(&h->team->builder);
                int32_t rc = ibq_merge(h->builder, batch);
                if (h->team) pthread_rwlock_unlock(&h->team->builder);
                return rc ? -1 : -2;
            }
            h->rows = scandal_batch_get_info(batch).rows;
            if (h->place_slot && h->rows && !positions(h, batch)) {
                scandal_batch_free(batch);
                return -1;
            }
            // Grouped output appends COUNT(*) after the projected keys.
            size_t width = h->columns + (h->mode == GROUPED);
            if (h->team && h->text_order) pthread_rwlock_rdlock(&h->team->builder);
            h->vectors = ibq_vectors(h->builder, batch, width, h->dictionaries_enabled, &h->error);
            if (h->team && h->text_order) pthread_rwlock_unlock(&h->team->builder);
            if (!h->vectors) return -1;
            if (!h->views) h->views = calloc(width, sizeof(*h->views));
            if (!h->views && width) return -1;
            for (size_t i = 0; i < width; ++i)
                if (!scandal_iceblood_column(h->vectors, i, &h->views[i], &h->error)) return -1;
            h->stats.batches++;
            h->stats.rows += h->rows;
            if (!h->rows) return -2;
            break;
        default: return -1;
        }
    }
    h->n = h->rows - h->row;
    if (h->n > cap) h->n = cap;
    return h->n;
}

int64_t ibsc_next(local *h, uint64_t cap) {
    int64_t rc = next_slice(h, cap);
    if (rc == -1 && !h->cancelled && !h->failed) fail_worker(h);
    return rc;
}

int32_t ibsc_first(local *h, uint64_t limit) {
    if (!loading(h) || h->mode != PROJECT) return -1;
    h->ordered = true;
    return ibq_first(h->builder, limit);
}

int32_t ibsc_topn(local *h, size_t i, int32_t descending, int32_t nulls_first, uint64_t want) {
    i = column(h, i);
    if (!loading(h)) return -1;
    int32_t rc = ibq_topn(h->builder, i, descending, nulls_first, want);
    if (getenv("SCANDAL_TRACE"))
        fprintf(stderr, "scandal topn=%d column=%zu descending=%d nulls_first=%d want=%lu file=%s\n",
                rc, i, descending, nulls_first, want, h->name);
    return rc;
}

int32_t ibsc_request(local *h, int32_t rows_only) {
    if (!loading(h) || h->mode != PROJECT || (rows_only != 0 && rows_only != 1)) return -1;
    h->rows_only = rows_only;
    h->offer = true;
    return 0;
}

int32_t ibsc_group(local *h, int32_t distinct) {
    if (!loading(h) || h->offer || h->place_slot || h->mode != PROJECT) return -1;
    if (distinct != 0 && distinct != 1) return -1;
    if (!h->columns || (!distinct && h->columns == SIZE_MAX)) return -1;
    h->mode = distinct ? DISTINCT : GROUPED;
    return 0;
}

int32_t ibsc_measures(local *h, size_t i, int32_t flags) {
    if (!loading(h) || h->mode != PROJECT) return -1;
    i = column(h, i);
    return ibq_measures(h->builder, i, flags);
}

int32_t ibsc_answer(local *h, int32_t accept) {
    if (!h->offer || !h->plan || !h->whole || h->scan) return -1;
    if (accept) h->mode = TOTALS;
    else h->whole = 0;
    return start(h);
}

uint64_t ibsc_whole(local *h) { return h->whole; }

int32_t ibsc_total(local *h, size_t i, int64_t *high, uint64_t *low, uint64_t *count,
                   int64_t *min, int64_t *max) {
    i = column(h, i);
    if (!h->done || !h->final_worker || h->failed || h->mode != TOTALS) return -1;
    return ibq_total(h->builder, i, high, low, count, min, max);
}

// Return the validity of this host slice, which can start between words.
int32_t ibsc_valid(local *h, size_t i, uint64_t *words, size_t cap) {
    if (!h->n) return -1;
    if (h->place_slot && i == h->place_slot - 1) return 0;
    i = column(h, i);
    if (i >= h->columns) return -1;
    scandal_iceblood_view v = h->views[i];
    const uint64_t *valid = NULL;
    if (v.kind == 5) valid = v.offsets + h->rows + 1;
    if (v.kind == 1 || (v.kind >= IBSC_I8 && v.kind <= IBSC_U32)) valid = v.offsets;
    if (!valid) return 0;
    size_t n = (h->n + 63) / 64;
    if (cap < n) return -1;
    memset(words, 0, n * sizeof(*words));
    bool nulls = false;
    for (size_t j = 0; j < h->n; ++j) {
        size_t k = h->row + j;
        uint64_t bit = (valid[k / 64] >> (k % 64)) & 1;
        words[j / 64] |= bit << (j % 64);
        nulls |= !bit;
    }
    return nulls;
}

int32_t ibsc_ints(local *h, size_t i, int64_t *out, size_t cap) {
    if (h->place_slot && i == h->place_slot - 1) {
        if (!h->n || cap < h->n) return -1;
        memcpy(out, h->positions + h->row, h->n * sizeof(*out));
        return 0;
    }
    i = column(h, i);
    if (i >= h->columns || !h->n) return -1;
    scandal_iceblood_view v = h->views[i];
    if (cap < h->n) return -1;
    // Load native bytes without assuming alignment or an effective C type.
#define WIDEN(kind, type) case kind: { \
        const uint8_t *src = v.values + h->row * sizeof(type); \
        for (size_t j = 0; j < h->n; ++j) { \
            type value; \
            memcpy(&value, src + j * sizeof(type), sizeof(type)); \
            out[j] = value; \
        } \
        return 0; \
    }
    switch (v.kind) {
        case 1:
            memcpy(out, v.values + h->row * sizeof(*out), h->n * sizeof(*out));
            return 0;
        WIDEN(IBSC_I8, int8_t)
        WIDEN(IBSC_I16, int16_t)
        WIDEN(IBSC_I32, int32_t)
        WIDEN(IBSC_U8, uint8_t)
        WIDEN(IBSC_U16, uint16_t)
        WIDEN(IBSC_U32, uint32_t)
        default: return -1;
    }
#undef WIDEN
}

int32_t ibsc_dictionaries(local *h) {
    if (!loading(h)) return -1;
    h->dictionaries_enabled = true;
    return 0;
}

int32_t ibsc_last(local *h) { return h->row + h->n == h->rows; }

// Positive entry count for a dictionary slice, zero for ordinary text.
int64_t ibsc_codes(local *h, size_t i) {
    i = column(h, i);
    if (i >= h->columns || !h->n) return -1;
    if (h->views[i].kind == 2 || h->views[i].kind == 5) return 0;
    size_t entries;
    if (!scandal_iceblood_codes(h->vectors, i, NULL, &entries, &h->error) || !entries) return -1;
    return entries;
}

int64_t ibsc_weights(local *h, uint64_t *counts, size_t n) {
    if (h->mode != GROUPED || !n || n != h->n || h->views[h->columns].kind != 4) return -1;
    memcpy(counts, h->views[h->columns].values + h->row * sizeof(*counts), n * sizeof(*counts));
    uint64_t sum = 0;
    for (size_t i = 0; i < n; ++i) {
        if (counts[i] > INT64_MAX - sum) return -1;
        sum += counts[i];
    }
    h->weighted_rows += sum;
    return sum;
}

int32_t ibsc_translate(local *h, size_t i, const uint32_t *map, size_t entries,
                       uint32_t *out, size_t cap) {
    i = column(h, i);
    if (i >= h->columns || !h->n || cap < h->n) return -1;
    if (!scandal_iceblood_translate_codes(h->vectors, i, h->row, map, entries, out, h->n, &h->error)) return -1;
    h->dictionary_rows += h->n;
    return 0;
}

int64_t ibsc_text(local *h, size_t i, uint64_t *ends, size_t cap) {
    i = column(h, i);
    if (i >= h->columns || !h->n) return -1;
    scandal_iceblood_view v = h->views[i];
    if (v.kind == 3) {
        size_t entries;
        if (h->row || !scandal_iceblood_codes(h->vectors, i, NULL, &entries, &h->error) || cap < entries) return -1;
        memcpy(ends, v.offsets + 1, entries * sizeof(*ends));
        h->dictionaries++;
        h->dictionary_entries += entries;
        h->dictionary_bytes += v.bytes;
        return v.bytes;
    }
    if (cap < h->n || (v.kind != 2 && v.kind != 5)) return -1;
    const uint64_t *p = v.offsets + h->row;
    for (size_t j = 0; j < h->n; ++j) ends[j] = p[j+1] - p[0];
    return p[h->n] - p[0];
}

int32_t ibsc_copy(local *h, size_t i, uint8_t *out, size_t len) {
    i = column(h, i);
    if (i >= h->columns || !h->n) return -1;
    scandal_iceblood_view v = h->views[i];
    if (v.kind == 2 || v.kind == 3) {
        if (v.kind == 3 && h->row) return -1;
        return ibq_copy(h->vectors, i, h->row, h->n, out, len, &h->error) ? 0 : -1;
    }
    if (v.kind != 5) return -1;
    const uint64_t *p = v.offsets + h->row;
    if ((size_t)(p[h->n] - p[0]) != len) return -1;
    if (len) memcpy(out, v.values + p[0], len);
    return 0;
}
