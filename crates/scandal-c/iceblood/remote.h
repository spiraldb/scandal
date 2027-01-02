// Private to local.c. The Blood worker owns its multi handle and checks
// cancellation between calls to ibsc_next, including while waiting for I/O.
#include <curl/curl.h>
#include <inttypes.h>
#include <pthread.h>

// The shim lives for the process lifetime. A session cannot tear down curl
// while another session still has workers in flight.
static pthread_once_t curl_once = PTHREAD_ONCE_INIT;
static CURLcode curl_status;

static void init_curl(void) {
    curl_status = curl_global_init(CURL_GLOBAL_DEFAULT);
}

typedef struct transfer {
    struct transfer *next;
    CURL *easy;
    scandal_read *read;
    uint64_t sent, size;
    uint32_t object;
    uint8_t *data;
    size_t used, len, reused;
    char range[48];
} transfer;

typedef struct remote {
    CURLM *multi;
    char *url;
    transfer *active;
    size_t outstanding, next_suffix;
} remote;

static void transfer_free(remote *r, transfer *t) {
    if (t->easy) {
        curl_multi_remove_handle(r->multi, t->easy);
        curl_easy_cleanup(t->easy);
    }
    if (t->read) scandal_read_free(t->read);
    free(t->data);
    free(t);
}

static void remote_close(local *h) {
    remote *r = h->remote;
    if (!r) return;
    while (r->active) {
        transfer *t = r->active;
        r->active = t->next;
        transfer_free(r, t);
    }
    if (r->multi) curl_multi_cleanup(r->multi);
    curl_free(r->url);
    free(r);
    h->remote = NULL;
}

static CURL *request(const char *url) {
    CURL *e = curl_easy_init();
    if (!e) return NULL;
    if (curl_easy_setopt(e, CURLOPT_URL, url) ||
        curl_easy_setopt(e, CURLOPT_NOPROXY, "*") ||
        curl_easy_setopt(e, CURLOPT_PATH_AS_IS, 1L) ||
        curl_easy_setopt(e, CURLOPT_NOSIGNAL, 1L) ||
        curl_easy_setopt(e, CURLOPT_TIMEOUT, 60L)) {
        curl_easy_cleanup(e);
        return NULL;
    }
    return e;
}

// Only an explicit simulator origin is accepted. Never consult AWS credentials.
static char *remote_url(const char *name) {
    const char *origin = getenv("SCANDAL_S3_ENDPOINT");
    const char *key = name + 5;
    const char *slash = strchr(key, '/');
    if (!slash || slash == key || !slash[1]) return NULL;
    if (!origin) origin = "";
    const char *hosts[] = {"http://127.0.0.1:", "http://localhost:", "http://[::1]:"};
    const char *port = NULL;
    for (size_t i = 0; i < sizeof(hosts) / sizeof(*hosts); ++i)
        if (!strncmp(origin, hosts[i], strlen(hosts[i]))) port = origin + strlen(hosts[i]);
    if (!port || !*port || port[strspn(port, "0123456789")]) {
        fprintf(stderr, "ScanDAL requires SCANDAL_S3_ENDPOINT=http://127.0.0.1:PORT\n");
        return NULL;
    }

    char *encoded = NULL;
    // Blood strips occurrence tags with plain_url. The remaining S3 key is
    // raw text. Encode it once, preserving path separators and numeric names.
    CURLU *url = curl_url();
    if (!url) return NULL;
    bool valid = !curl_url_set(url, CURLUPART_URL, origin, 0) &&
                 !curl_url_set(url, CURLUPART_PATH, key - 1, CURLU_URLENCODE) &&
                 !curl_url_get(url, CURLUPART_URL, &encoded, 0);
    curl_url_cleanup(url);
    return valid ? encoded : NULL;
}

static bool remote_open(local *h) {
    remote *r = h->remote = calloc(1, sizeof(*r));
    if (!r || !(r->multi = curl_multi_init())) return false;
    if (!h->listing) r->url = remote_url(h->name);
    return h->listing || r->url;
}

static size_t receive(char *data, size_t size, size_t count, void *context) {
    transfer *t = context;
    size_t n = size * count;
    if (n > t->len - t->used) return 0;
    memcpy(t->data + t->used, data, n);
    t->used += n;
    return n;
}

static bool start_range(local *h, transfer *t) {
    const char *url = h->listing ? h->listing->urls[t->object] : h->remote->url;
    t->data = allocate(NULL, t->len + t->reused, h->alignment);
    t->easy = request(url);
    return t->data && t->easy &&
           !curl_easy_setopt(t->easy, CURLOPT_RANGE, t->range) &&
           !curl_easy_setopt(t->easy, CURLOPT_WRITEFUNCTION, receive) &&
           !curl_easy_setopt(t->easy, CURLOPT_WRITEDATA, t) &&
           !curl_multi_add_handle(h->remote->multi, t->easy);
}

static bool valid_range(transfer *t, bool suffix) {
    struct curl_header *header;
    if (curl_easy_header(t->easy, "Content-Range", 0, CURLH_HEADER, -1, &header) ||
        header->amount != 1) return false;
    if (suffix) {
        const char *slash = strchr(header->value, '/');
        if (!slash) return false;
        errno = 0;
        char *end;
        t->size = strtoull(slash + 1, &end, 10);
        if (errno || *end || !t->size) return false;
        scandal_span span = scandal_span_trailer(t->object, t->size);
        t->len = span.len;
        snprintf(t->range, sizeof(t->range), "%" PRIu64 "-%" PRIu64,
                 span.offset, t->size - 1);
    }
    char expected[80];
    snprintf(expected, sizeof(expected), "bytes %s/%" PRIu64, t->range, t->size);
    return t->used == t->len && !strcmp(header->value, expected);
}

static bool remote_capacity(const local *h) {
    return !h->config.reads || h->remote->outstanding < h->config.reads;
}

static void track_transfer(remote *r, transfer *t) {
    t->next = r->active;
    r->active = t;
    ++r->outstanding;
}

static transfer *detach_transfer(local *h, CURLMsg *msg) {
    transfer **slot = &h->remote->active;
    while ((*slot)->easy != msg->easy_handle) slot = &(*slot)->next;
    transfer *t = *slot;
    *slot = t->next;
    --h->remote->outstanding;
    return t;
}

static void finish_transfer(local *h, CURLMsg *msg, transfer *t);

static bool finish_suffix(local *h, CURLMsg *msg, scandal_buffer *out) {
    transfer *t = detach_transfer(h, msg);
    if (t->read) {
        finish_transfer(h, msg, t);
        return true;
    }
    long status = 0;
    curl_easy_getinfo(t->easy, CURLINFO_RESPONSE_CODE, &status);
    bool ok = !msg->data.result && status == 206 && valid_range(t, true);
    if (!ok) {
        fprintf(stderr, "ScanDAL S3 suffix: HTTP %ld, %s\n", status,
                msg->data.result ? curl_easy_strerror(msg->data.result) : "invalid range response");
    } else {
        if (h->listing) h->listing->sizes[t->object] = t->size;
        else h->size = t->size;
        h->stats.reads++;
        h->stats.bytes += t->used;
        scandal_buffer buf = {.data = t->data, .len = t->used, .release = free, .owner = t->data};
        if (h->listing) {
            ok = listing_load(h, t->object, t->size, &buf);
            if (ok) --h->listing->suffixes_remaining;
            if (buf.release) buf.release(buf.owner);
        } else {
            *out = buf;
        }
        t->data = NULL;
    }
    transfer_free(h->remote, t);
    return ok;
}

// One poll per turn. Completed listing suffixes go directly to their loads.
static bool remote_suffixes(local *h, scandal_buffer *out) {
    remote *r = h->remote;
    size_t count = h->listing ? h->listing->len : 1;
    while (r->next_suffix < count && remote_capacity(h)) {
        size_t i = r->next_suffix++;
        // Issue the sample first so its follow-up reads can overlap
        // the remaining size discovery. Keep object indices unchanged.
        if (h->listing) {
            size_t samples = h->listing->samples;
            i = i < samples ? h->listing->sample[i] : i - 1;
            if (!h->listing->urls[i]) continue;
        }
        transfer *t = calloc(1, sizeof(*t));
        if (!t) return false;
        t->object = i;
        t->len = scandal_span_trailer(i, UINT64_MAX).len;
        snprintf(t->range, sizeof(t->range), "-%zu", t->len);
        track_transfer(r, t);
        if (!start_range(h, t)) return false;
    }
    int running, pending;
    CURLMcode rc = curl_multi_perform(r->multi, &running);
    if (!rc) {
        CURLMsg *msg;
        while ((msg = curl_multi_info_read(r->multi, &pending)))
            if (msg->msg != CURLMSG_DONE || !finish_suffix(h, msg, out)) return false;
        if (running && (r->next_suffix == count || !remote_capacity(h)))
            rc = curl_multi_poll(r->multi, NULL, 0, CANCEL_POLL_MS, NULL);
    }
    if (rc) fprintf(stderr, "ScanDAL S3: %s\n", curl_multi_strerror(rc));
    return !rc;
}

static bool submit(local *h, scandal_read *read) {
    remote *r = h->remote;
    scandal_span span = scandal_read_span(read);
    if (h->listing && span.object < h->listing->len && !h->listing->urls[span.object]) {
        local_read(h, read);
        return false; // Synchronous completion makes CPU work runnable.
    }
    uint64_t size = h->listing && span.object < h->listing->len
                        ? h->listing->sizes[span.object]
                        : (!h->listing && !span.object ? h->size : 0);
    if (!span.len || span.offset >= size || span.len > size - span.offset) {
        scandal_read_fail(read, NULL, bytes("invalid S3 range"));
        return false;
    }
    // Only the curl driver accesses retained suffixes. A coalesced
    // request can begin before the suffix and end anywhere inside it.
    scandal_buffer *suffix = h->scan && h->listing ? &h->listing->suffixes[span.object] : NULL;
    size_t reused = 0;
    if (suffix && suffix->len) {
        uint64_t start = size - suffix->len;
        if (span.offset >= start) {
            scandal_buffer part = {.data = suffix->data + (span.offset - start), .len = span.len};
            if (span.len == suffix->len) {
                part = *suffix;
                *suffix = (scandal_buffer){0};
            }
            scandal_read_complete(read, NULL, &part);
            return false;
        }
        if (span.offset + span.len > start) reused = span.offset + span.len - start;
    }
    transfer *t = calloc(1, sizeof(*t));
    if (!t) goto fail;
    t->len = span.len - reused;
    t->reused = reused;
    t->object = span.object;
    t->size = size;
    snprintf(t->range, sizeof(t->range), "%" PRIu64 "-%" PRIu64,
             span.offset, span.offset + t->len - 1);
    if (!start_range(h, t)) goto fail;
    if (reused) memcpy(t->data + t->len, suffix->data, reused);
    if (!h->scan || h->listing) {
        h->stats.reads++;
        h->stats.bytes += t->len;
    }
    t->sent = now(NULL);
    t->read = read;
    track_transfer(r, t);
    return true;
fail:
    if (t) transfer_free(r, t);
    scandal_read_fail(read, NULL, bytes("cannot start S3 range read"));
    return false;
}

static void finish_transfer(local *h, CURLMsg *msg, transfer *t) {
    long status = 0;
    curl_easy_getinfo(t->easy, CURLINFO_RESPONSE_CODE, &status);
    if (msg->data.result || status != 206 || !valid_range(t, false)) {
        char error[192];
        snprintf(error, sizeof(error), "S3 range %s: HTTP %ld, %s", t->range, status,
                 msg->data.result ? curl_easy_strerror(msg->data.result) : "invalid range response");
        scandal_read_fail(t->read, &t->sent, bytes(error));
    } else {
        scandal_buffer buf = {.data = t->data, .len = t->len + t->reused, .release = free, .owner = t->data};
        scandal_read_complete(t->read, &t->sent, &buf);
        t->data = NULL;
    }
    t->read = NULL;
    transfer_free(h->remote, t);
}

static bool remote_drive(local *h, bool idle) {
    remote *r = h->remote;
    scandal_read *read;
    while ((h->load || h->scan) && remote_capacity(h) &&
           (read = h->load ? scandal_load_next_read(h->load) : scandal_scan_next_read(h->scan))) {
        if (!submit(h, read)) {
            idle = false;
            break;
        }
    }
    int running, remaining;
    CURLMcode rc = curl_multi_perform(r->multi, &running);
    // Yield periodically to the host's stop check. Never wait while CPU work remains.
    CURLMsg *msg = rc ? NULL : curl_multi_info_read(r->multi, &remaining);
    if (!rc && idle && running && !msg) {
        rc = curl_multi_poll(r->multi, NULL, 0, CANCEL_POLL_MS, NULL);
        if (!rc) rc = curl_multi_perform(r->multi, &running);
    }
    if (rc) {
        fprintf(stderr, "ScanDAL S3: %s\n", curl_multi_strerror(rc));
        if (!h->team) remote_close(h);
        return false;
    }
    if (!msg) msg = curl_multi_info_read(r->multi, &remaining);
    if (idle && !running && !msg) wait_for_progress(h);
    while (msg) {
        if (msg->msg == CURLMSG_DONE) finish_transfer(h, msg, detach_transfer(h, msg));
        msg = curl_multi_info_read(r->multi, &remaining);
    }
    return true;
}
