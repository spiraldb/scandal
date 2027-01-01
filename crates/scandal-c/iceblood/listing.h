// Private to local.c. Blood appends each occurrence in listing order.
#ifdef IBSC_S3
static void listing_free(listing *l) {
    if (!l) return;
    for (size_t i = 0; i < l->len; ++i) {
        free((void *)l->objects[i].name.data);
        if (l->urls) curl_free(l->urls[i]);
        if (l->loads) scandal_load_free(l->loads[i]);
        if (l->plans) scandal_plan_free(l->plans[i]);
    }
    free(l->objects);
    free(l->urls);
    free(l->sizes);
    free(l->loads);
    free(l->plans);
    free(l);
}

local *ibsc_listing(ib_session *s, uint64_t max_conns) {
    local *h = calloc(1, sizeof(*h));
    if (!h) return NULL;
    h->listing = calloc(1, sizeof(listing));
    h->name = strdup("s3-listing");
    if (!h->listing || !h->name) {
        free(h->listing);
        free(h->name);
        free(h);
        return NULL;
    }
    // Blood's connection gate always allows at least one connection.
    if (!max_conns) max_conns = 1;
    h->config.reads = max_conns > LONG_MAX ? LONG_MAX : max_conns;
    h->fd = -1;
    h->wake = &s->wake;
    h->session = s->session;
    h->listing->session = s;
    return h;
}

int32_t ibsc_add(local *h, const char *path, size_t len) {
    listing *l = h->listing;
    if (!l || h->cancelled || h->failed || l->urls) return -1;
    // An omitted object would silently change the result.
    h->failed = true;
    if (l->len == SCANDAL_MAX_FILES || !path || len < 5 ||
        memcmp(path, "s3://", 5) || memchr(path, 0, len)) return -1;
    if (l->len == l->capacity) {
        size_t cap = l->capacity ? l->capacity * 2 : 1;
        scandal_object *objects = realloc(l->objects, cap * sizeof(*objects));
        if (!objects) return -1;
        l->objects = objects;
        l->capacity = cap;
    }
    char *name = strndup(path, len);
    if (!name) return -1;
    l->objects[l->len++] = (scandal_object){.name = bytes(name)};
    h->failed = false;
    return 0;
}

// The suffix already in hand is the initial range for this object's load.
static bool listing_load(local *h, size_t i, scandal_buffer *buf) {
    listing *l = h->listing;
    scandal_bytes name = l->objects[i].name;
    scandal_format *format = scandal_formats_of(l->session->formats, name);
    if (!format) return false;
    scandal_lookup *check = scandal_format_check(format, name, h->session, &h->error);
    bool ready = check && scandal_lookup_question(check) == SCANDAL_READY &&
                 scandal_format_trailer(format);
    scandal_lookup_free(check);
    scandal_span first = scandal_span_trailer(i, l->sizes[i]);
    scandal_file *file = ready ? scandal_format_open(format, h->session, first, &h->error) : NULL;
    scandal_format_free(format);
    if (!file) return false;
    l->loads[i] = scandal_load_new(file, &h->config.resources, &h->error);
    scandal_file_free(file);
    if (!l->loads[i]) return false;
    bool ok = scandal_load_supply(l->loads[i], first, buf, &h->error);
    *buf = (scandal_buffer){0};
    return ok;
}

int32_t ibsc_finish(local *h) {
    listing *l = h->listing;
    if (!l || h->cancelled || h->failed || !l->len || l->urls) return -1;
    h->failed = true;
    h->alignment = scandal_formats_max_alignment(l->session->formats);
    l->urls = calloc(l->len, sizeof(*l->urls));
    l->sizes = calloc(l->len, sizeof(*l->sizes));
    l->loads = calloc(l->len, sizeof(*l->loads));
    l->plans = calloc(l->len, sizeof(*l->plans));
    if (!l->urls || !l->sizes || !l->loads || !l->plans || !remote_open(h)) return -1;
    if (curl_multi_setopt(h->remote->multi, CURLMOPT_MAX_TOTAL_CONNECTIONS,
                          (long)h->config.reads)) return -1;
    h->config.resources = (scandal_resources){
        .host = l->session->host, .memory = l->session->memory,
        .objects = l->objects, .objects_len = l->len, .link = scandal_object_store()
    };
    for (size_t i = 0; i < l->len; ++i) {
        l->urls[i] = remote_url((const char *)l->objects[i].name.data);
        if (!l->urls[i]) return -1;
    }
    scandal_buffer *buffers = calloc(l->len, sizeof(*buffers));
    if (!buffers) return -1;
    bool ok = remote_suffixes(h, buffers);
    for (size_t i = 0; i < l->len; ++i) {
        if (ok) ok = listing_load(h, i, &buffers[i]);
        if (buffers[i].release) buffers[i].release(buffers[i].owner);
    }
    free(buffers);
    if (!ok || !(h->builder = ibq_new())) return -1;
    h->failed = false;
    return 0;
}

// Drive all metadata dependencies on the same multi handle. Yield to Blood
// between polls so cancellation also covers follow-up footer reads.
static scandal_progress listing_step(local *h) {
    listing *l = h->listing;
    bool idle = false;
    for (size_t i = 0; i < l->len; ++i) {
        scandal_load *load = l->loads[i];
        if (!load) continue;
        switch (scandal_load_step(load, &h->error)) {
        case SCANDAL_IDLE: {
            idle = true;
            scandal_read *read;
            while (remote_capacity(h) && (read = scandal_load_next_read(load)))
                if (!submit(h, read)) return SCANDAL_IDLE;
            break;
        }
        case SCANDAL_DONE:
            l->plans[i] = scandal_load_finish(load, &h->error);
            l->loads[i] = NULL;
            if (!l->plans[i]) return SCANDAL_ERROR;
            break;
        default: return SCANDAL_ERROR;
        }
    }
    if (idle) return remote_drive(h, true) ? SCANDAL_IDLE : SCANDAL_ERROR;
    h->plan = scandal_directory_union((const scandal_plan *const *)l->plans, l->len,
                                      NULL, 0, SCANDAL_NAMES_EXACT, &h->error);
    return h->plan ? SCANDAL_DONE : SCANDAL_ERROR;
}
#else
local *ibsc_listing(ib_session *s, uint64_t max_conns) { (void)s; (void)max_conns; return NULL; }
int32_t ibsc_add(local *h, const char *path, size_t len) {
    (void)h; (void)path; (void)len;
    return -1;
}
int32_t ibsc_finish(local *h) { (void)h; return -1; }
#endif

static bool loading(local *h) {
    if (h->cancelled || h->failed || h->error) return false;
#ifdef IBSC_S3
    if (h->listing) return !h->plan && h->builder;
#endif
    return h->load != NULL;
}
