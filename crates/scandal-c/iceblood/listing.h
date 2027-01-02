// Private to local.c. Blood appends each occurrence in listing order.
static void listing_free(listing *l) {
    if (!l) return;
    for (size_t i = 0; i < l->len; ++i) {
        free((void *)l->objects[i].name.data);
        if (l->fds && l->fds[i] >= 0) close(l->fds[i]);
#ifdef IBSC_S3
        if (l->urls) curl_free(l->urls[i]);
        if (l->suffixes && l->suffixes[i].release)
            l->suffixes[i].release(l->suffixes[i].owner);
#endif
        if (l->files) scandal_file_free(l->files[i]);
    }
    for (size_t i = 0; i < l->samples; ++i) {
        scandal_load_free(l->loads[i]);
        scandal_plan_free(l->plans[i]);
    }
    free(l->objects);
    free(l->fds);
#ifdef IBSC_S3
    free(l->urls);
    free(l->sizes);
    free(l->suffixes);
#endif
    free(l->files);
    free(l);
}

local *ibsc_listing(ib_session *s, uint64_t max_conns) {
    local *h = calloc(1, sizeof(*h));
    if (!h) return NULL;
    h->listing = calloc(1, sizeof(listing));
    h->name = strdup("listing");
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
    if (!l || h->cancelled || h->failed || l->files) return -1;
    // An omitted object would silently change the result.
    h->failed = true;
    if (l->len == SCANDAL_MAX_FILES || !path || !len || memchr(path, 0, len)) return -1;
    bool s3 = len >= 5 && !memcmp(path, "s3://", 5);

    if (l->len == l->capacity) {
        size_t cap = l->capacity ? l->capacity * 2 : 1;
        scandal_object *objects = realloc(l->objects, cap * sizeof(*objects));
        if (!objects) return -1;
        l->objects = objects;
        l->capacity = cap;
    }
    char *name = strndup(path, len);
    if (!name) return -1;
    l->suffixes_remaining += s3;
    l->objects[l->len++] = (scandal_object){.name = bytes(name)};
    h->failed = false;
    return 0;
}

// S3 supplies a suffix. Local reads start on demand.
static bool listing_load(local *h, size_t i, uint64_t size, scandal_buffer *buf) {
    listing *l = h->listing;
    scandal_bytes name = l->objects[i].name;
    scandal_format *format = scandal_formats_of(l->session->formats, name);
    if (!format) return false;
    scandal_lookup *check = scandal_format_check(format, name, h->session, &h->error);
    bool ready = check && scandal_lookup_question(check) == SCANDAL_READY &&
                 (!buf || scandal_format_trailer(format));
    scandal_lookup_free(check);
    scandal_span first = buf ? scandal_span_trailer(i, size)
                             : scandal_span_first(i, size, l->len, h->config.resources.link);
    scandal_file *file = ready ? scandal_format_open(format, h->session, first, &h->error) : NULL;
    scandal_format_free(format);
    if (!file) return false;
    size_t slot = 0;
    while (slot < l->samples && l->sample[slot] != i) ++slot;
    if (slot == l->samples) {
        l->files[i] = file;
#ifdef IBSC_S3
        if (buf) {
            l->suffixes[i] = *buf;
            *buf = (scandal_buffer){0};
        }
#endif
        return true;
    }
    l->loads[slot] = scandal_load_new(file, &h->config.resources, &h->error);
    scandal_file_free(file);
    if (!l->loads[slot]) return false;
    if (!buf) return true;
    bool ok = scandal_load_supply(l->loads[slot], first, buf, &h->error);
    *buf = (scandal_buffer){0};
    return ok;
}

#ifdef IBSC_S3
static bool remote_listing(local *h) {
    listing *l = h->listing;
    l->urls = calloc(l->len, sizeof(*l->urls));
    l->sizes = calloc(l->len, sizeof(*l->sizes));
    l->suffixes = calloc(l->len, sizeof(*l->suffixes));
    if (!l->urls || !l->sizes || !l->suffixes || !remote_open(h)) return false;
    if (curl_multi_setopt(h->remote->multi, CURLMOPT_MAX_TOTAL_CONNECTIONS,
                          (long)h->config.reads)) return false;
    for (size_t i = 0; i < l->len; ++i) {
        if (l->fds && l->fds[i] >= 0) continue;
        l->urls[i] = remote_url((const char *)l->objects[i].name.data);
        if (!l->urls[i]) return false;
    }
    return true;
}
#endif

int32_t ibsc_finish(local *h) {
    listing *l = h->listing;
    if (!l || h->cancelled || h->failed || !l->len || l->files) return -1;
    h->failed = true;
    h->alignment = scandal_formats_max_alignment(l->session->formats);
    l->samples = scandal_directory_sample(l->len, l->sample);
    l->files = calloc(l->len, sizeof(*l->files));
    if (!l->samples || !l->files) return -1;
    h->config.resources = (scandal_resources){
        .host = l->session->host, .memory = l->session->memory,
        .objects = l->objects, .objects_len = l->len
    };
    if (l->suffixes_remaining) h->config.resources.link = scandal_object_store();
    else {
        h->local_io = true;
        h->config.reads = 1;
    }
    if (l->suffixes_remaining < l->len) {
        l->fds = malloc(l->len * sizeof(*l->fds));
        if (!l->fds) return -1;
        for (size_t i = 0; i < l->len; ++i) l->fds[i] = -1;
        for (size_t i = 0; i < l->len; ++i) {
            struct stat st;
            const char *path = (const char *)l->objects[i].name.data;
            if (!strncmp(path, "s3://", 5)) continue;
            l->fds[i] = open(path, O_RDONLY | O_CLOEXEC);
            if (l->fds[i] < 0 || fstat(l->fds[i], &st) ||
                !listing_load(h, i, st.st_size, NULL)) return -1;
        }
    }
    if (l->suffixes_remaining) {
#ifdef IBSC_S3
        if (!remote_listing(h)) return -1;
#else
        return -1;
#endif
    }
    if (!(h->builder = ibq_new())) return -1;
    h->failed = false;
    return 0;
}

// Yield to Blood between polls so cancellation covers follow-up footer reads.
static scandal_progress listing_step(local *h) {
    listing *l = h->listing;
#ifdef IBSC_S3
    if (l->suffixes_remaining) {
        if (!remote_suffixes(h, NULL)) return SCANDAL_ERROR;
        if (l->suffixes_remaining) return SCANDAL_IDLE;
    }
#endif
    bool idle = false;
    for (size_t i = 0; i < l->samples; ++i) {
        scandal_load *load = l->loads[i];
        if (!load) continue;
        switch (scandal_load_step(load, &h->error)) {
        case SCANDAL_IDLE: {
            idle = true;
            scandal_read *read;
#ifdef IBSC_S3
            if (h->remote && l->urls[l->sample[i]]) {
                while (remote_capacity(h) && (read = scandal_load_next_read(load)))
                    if (!submit(h, read)) return SCANDAL_IDLE;
                break;
            }
#endif
            if ((read = scandal_load_next_read(load))) {
                local_read(h, read);
                return SCANDAL_IDLE;
            }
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
    if (idle) {
#ifdef IBSC_S3
        if (h->remote) return remote_drive(h, true) ? SCANDAL_IDLE : SCANDAL_ERROR;
#endif
        wait_for_progress(h);
        return SCANDAL_IDLE;
    }
    // A mixed scan can service one synchronous pread alongside all S3 connections.
    // Curl still enforces the host connection limit if the next read is remote.
#ifdef IBSC_S3
    if (h->remote && l->fds) ++h->config.reads;
#endif
    h->plan = scandal_directory_with_columns(
        (const scandal_plan *const *)l->plans, l->samples,
        (const scandal_file *const *)l->files, l->len, NULL, 0, SCANDAL_NAMES_EXACT, &h->error);
    return h->plan ? SCANDAL_DONE : SCANDAL_ERROR;
}

static bool loading(local *h) {
    if (!h->builder || h->scan || h->cancelled || h->failed || h->error) return false;
    if (h->listing) return !h->plan;
    return h->load != NULL;
}
