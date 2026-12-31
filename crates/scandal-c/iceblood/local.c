// Linux host for Iceblood's worker threads. All filesystem and clock calls
// stay here. The Blood side consumes slices of at most parquet.BATCH rows.
#define _POSIX_C_SOURCE 200809L
#include "scandal.h"
#include <errno.h>
#include <fcntl.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

typedef struct {
    int fd;
    int cancelled;
    char *name;
    scandal_handle *scan;
    uint64_t row, rows, n, total_rows, whole;
    uint64_t dictionaries, dictionary_rows, dictionary_entries, dictionary_bytes, weighted_rows;
    size_t columns;
    scandal_view *views;
    // The dictionary map and the IDs it names live until the final slice.
    uint32_t **mapped;
} local;

static uint64_t now(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (uint64_t)t.tv_sec * 1000000000 + t.tv_nsec;
}

static void *allocate(size_t size, size_t align) {
    void *ptr;
    if (align < sizeof(void *)) align = sizeof(void *);
    return posix_memalign(&ptr, align, size) ? NULL : ptr;
}

static void release(void *ptr, size_t size, size_t align) {
    (void)size;
    (void)align;
    free(ptr);
}

scandal_session *ibsc_session(size_t budget) {
    return scandal_session_new(budget, now, allocate, release);
}

void ibsc_free(scandal_session *s) { scandal_session_free(s); }

void ibsc_cancel(local *h) {
    h->cancelled = 1;
    scandal_cancel(h->scan);
}

void ibsc_stats(local *h, uint64_t *out, size_t n) {
    scandal_counts c;
    scandal_stats(h->scan, &c);
    if (n == 4) {
        out[0] = c.reads;
        out[1] = c.bytes;
        out[2] = c.batches;
        out[3] = c.rows;
    }
    if (getenv("SCANDAL_TRACE") && h->dictionaries)
        fprintf(stderr, "scandal dictionaries=%lu dictionary_rows=%lu entries=%lu dictionary_bytes=%lu file=%s\n",
                h->dictionaries, h->dictionary_rows, h->dictionary_entries, h->dictionary_bytes, h->name);
    if (getenv("SCANDAL_TRACE") && h->weighted_rows)
        fprintf(stderr, "scandal weighted_rows=%lu file=%s\n", h->weighted_rows, h->name);
    if (getenv("SCANDAL_TRACE") && h->total_rows)
        fprintf(stderr, "scandal total_rows=%lu file=%s\n", h->total_rows, h->name);
    if (getenv("SCANDAL_TRACE"))
        fprintf(stderr, "scandal reads=%lu bytes=%lu batches=%lu rows=%lu file=%s\n",
                c.reads, c.bytes, c.batches, c.rows, h->name);
}

local *ibsc_open(scandal_session *s, const char *path, size_t len) {
    char *name = strndup(path, len);
    if (!name) return NULL;
    int fd = open(name, O_RDONLY | O_CLOEXEC);
    if (fd < 0) { free(name); return NULL; }
    struct stat st;
    local *h = calloc(1, sizeof(local));
    if (!h || fstat(fd, &st) || !(h->scan = scandal_open_in(s, st.st_size))) {
        free(name);
        close(fd);
        free(h);
        return NULL;
    }
    h->name = name;
    h->fd = fd;
    return h;
}

static void release_mapped(local *h) {
    if (!h->mapped) return;
    for (size_t i = 0; i < h->columns; ++i) {
        free(h->mapped[i]);
        h->mapped[i] = NULL;
    }
}

void ibsc_close(local *h) {
    release_mapped(h);
    free(h->mapped);
    if (!h->cancelled && scandal_error(h->scan)) fprintf(stderr, "ScanDAL: %s\n", scandal_error(h->scan));
    scandal_close(h->scan);
    close(h->fd);
    free(h->views);
    free(h->name);
    free(h);
}

int32_t ibsc_project(local *h, const uint8_t *name, size_t len) {
    h->columns++;
    return scandal_project(h->scan, name, len);
}

int32_t ibsc_nonempty(local *h, size_t i) { return scandal_nonempty(h->scan, i); }

int32_t ibsc_contains(local *h, size_t i, const uint8_t *literal, size_t len) {
    return scandal_contains(h->scan, i, literal, len);
}

int32_t ibsc_text_bound(local *h, size_t i, int32_t descending, int32_t present,
                        const uint8_t *bytes, size_t len) {
    if (!present) return scandal_text_bound(h->scan, i, descending, NULL, 0);
    return scandal_text_bound(h->scan, i, descending, len ? bytes : (const uint8_t *)"", len);
}

int32_t ibsc_range(local *h, size_t i, int64_t lo, int64_t hi,
                   int32_t has_exclusion, int64_t excluded) {
    if (getenv("SCANDAL_TRACE"))
        fprintf(stderr, "scandal range=%zu lo=%ld hi=%ld file=%s\n", i, lo, hi, h->name);
    return scandal_range(h->scan, i, lo, hi, has_exclusion, excluded);
}

static int fetch(local *h, scandal_event e) {
    uint8_t *buf = malloc(e.length);
    size_t done = 0;
    while (buf && done < e.length) {
        ssize_t n = pread(h->fd, buf + done, e.length - done, e.offset + done);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) break;
        done += n;
    }
    int rc = scandal_complete(h->scan, now(), buf, done);
    free(buf);
    return rc;
}

int64_t ibsc_next(local *h, uint64_t cap) {
    h->row += h->n;
    h->n = 0;
    while (h->row == h->rows) {
        if (h->rows) { release_mapped(h); scandal_release(h->scan); }
        h->row = h->rows = 0;
        scandal_event e;
        switch (scandal_step(h->scan, now(), &e)) {
        case SCANDAL_MORE: return -2;
        case SCANDAL_READ: return fetch(h, e) ? -1 : -2;
        case SCANDAL_OFFER:
            h->whole = e.length;
            return -3;
        case SCANDAL_TOTAL:
            h->whole = e.length;
            return -4;
        case SCANDAL_BATCH:
            if (!h->views) h->views = calloc(h->columns, sizeof(*h->views));
            if (!h->views) return -1;
            for (size_t i = 0; i < h->columns; ++i)
                if (scandal_column(h->scan, i, &h->views[i])) return -1;
            h->rows = e.length;
            if (!h->rows) scandal_release(h->scan);
            break;
        case SCANDAL_DONE: return 0;
        default: return -1;
        }
    }
    h->n = h->rows - h->row;
    if (h->n > cap) h->n = cap;
    return h->n;
}

int32_t ibsc_topn(local *h, size_t i, int32_t descending, int32_t nulls_first, uint64_t want) {
    int32_t rc = scandal_request_topn(h->scan, i, descending, nulls_first, want);
    if (getenv("SCANDAL_TRACE"))
        fprintf(stderr, "scandal topn=%d column=%zu descending=%d nulls_first=%d want=%lu file=%s\n",
                rc, i, descending, nulls_first, want, h->name);
    return rc;
}

int32_t ibsc_request(local *h) {
    return scandal_request_totals(h->scan);
}

int32_t ibsc_count_only(local *h, size_t i) {
    return scandal_count_only(h->scan, i);
}

int32_t ibsc_answer(local *h, int32_t accept) {
    h->whole = 0;
    return scandal_answer_totals(h->scan, accept);
}

uint64_t ibsc_whole(local *h) { return h->whole; }

int32_t ibsc_sum(local *h, size_t i, int64_t *high, uint64_t *low) {
    if (scandal_integer_sum(h->scan, i, high, low)) return -1;
    if (i + 1 == h->columns) {
        h->total_rows += h->whole;
        h->whole = 0;
        scandal_release(h->scan);
    }
    return 0;
}

int32_t ibsc_ints(local *h, size_t i, int64_t *out, size_t cap) {
    if (i >= h->columns || !h->n) return -1;
    scandal_view v = h->views[i];
    if (cap < h->n || v.kind != 1) return -1;
    memcpy(out, v.values + h->row * 8, h->n * 8);
    return 0;
}

int32_t ibsc_dictionaries(local *h) {
    return scandal_request_dictionaries(h->scan);
}

int32_t ibsc_last(local *h) { return h->row + h->n == h->rows; }

// Positive entry count for a dictionary slice, zero for ordinary text.
int64_t ibsc_codes(local *h, size_t i) {
    if (i >= h->columns || !h->n) return -1;
    if (h->views[i].kind == 2) return 0;
    size_t entries;
    if (scandal_codes(h->scan, i, NULL, &entries) || !entries) return -1;
    return entries;
}

// Consume the entire batch only after the sink accepts weighted rows.
int64_t ibsc_weights(local *h, uint64_t *counts, size_t entries) {
    if (h->columns != 1 || h->row || !h->n || h->rows > INT64_MAX ||
        scandal_code_counts(h->scan, 0, counts, entries)) return -1;
    h->n = h->rows;
    h->dictionary_rows += h->rows;
    h->weighted_rows += h->rows;
    return h->rows;
}

int32_t ibsc_translate(local *h, size_t i, const uint32_t *map, size_t entries,
                       uint32_t *out, size_t cap) {
    if (i >= h->columns || !h->n || cap < h->n) return -1;
    if (h->n == h->rows) {
        if (scandal_translate_codes(h->scan, i, 0, map, entries, out, h->rows)) return -1;
    } else {
        // A page can span many host vectors. Translate once while decoding
        // it, then copy successive slices of final IDs into the fixed vector.
        if (!h->row) {
            if (!h->mapped) h->mapped = calloc(h->columns, sizeof(*h->mapped));
            if (!h->mapped || h->rows > SIZE_MAX / sizeof(*out)) return -1;
            if (!h->mapped[i]) h->mapped[i] = malloc(h->rows * sizeof(*out));
            if (!h->mapped[i] ||
                scandal_translate_codes(h->scan, i, 0, map, entries, h->mapped[i], h->rows)) return -1;
        }
        if (!h->mapped || !h->mapped[i]) return -1;
        memcpy(out, h->mapped[i] + h->row, h->n * sizeof(*out));
    }
    h->dictionary_rows += h->n;
    return 0;
}

int64_t ibsc_text(local *h, size_t i, uint64_t *ends, size_t cap) {
    if (i >= h->columns || !h->n) return -1;
    scandal_view v = h->views[i];
    if (v.kind == 3) {
        size_t entries;
        if (h->row || scandal_codes(h->scan, i, NULL, &entries) || cap < entries) return -1;
        for (size_t j = 0; j < entries; ++j) ends[j] = v.offsets[j+1];
        h->dictionaries++;
        h->dictionary_entries += entries;
        h->dictionary_bytes += v.bytes;
        return v.bytes;
    }
    if (cap < h->n || v.kind != 2) return -1;
    const int32_t *p = v.offsets + h->row;
    for (size_t j = 0; j < h->n; ++j) ends[j] = p[j+1] - p[0];
    return p[h->n] - p[0];
}

int32_t ibsc_copy(local *h, size_t i, uint8_t *out, size_t len) {
    if (i >= h->columns || !h->n) return -1;
    scandal_view v = h->views[i];
    if (v.kind == 3) {
        if (h->row || len != v.bytes) return -1;
        if (len) memcpy(out, v.values, len);
        return 0;
    }
    if (v.kind != 2) return -1;
    const int32_t *p = v.offsets + h->row;
    if ((size_t)(p[h->n] - p[0]) != len) return -1;
    memcpy(out, v.values + p[0], len);
    return 0;
}
