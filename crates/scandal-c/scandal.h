/* ScanDAL takes a query and a plan. The engine chooses the work. The host supplies
 * threads and reads the byte ranges it requests. See scandal_table.h for tables and
 * options, scandal_formats.h for the format bundle and scandal_arrow.h for Arrow export.
 *
 * A returned handle belongs to the caller. End its lifetime once, with its _free function
 * or a consuming call. Freeing NULL does nothing. A consuming call frees the handle
 * even on failure. Use handles and destructors from the same library. Each handle
 * retains what it needs. Borrowed results last until their owner is freed unless
 * the call says otherwise.
 *
 * Pass live handles and valid, separate output storage. Pointers are required unless
 * marked optional. For every array, provide its stated length in accessible elements.
 * At length zero the pointer is ignored and may be NULL. Indices start at zero and
 * must be in range. Lengths must fit in memory and byte ranges must not overflow.
 * Zero input structs before setting fields. Only the selected variant is read.
 * Callback contexts and buffer owner pointers may be NULL.
 * Input storage may go away on return except transferred buffers and callback contexts.
 *
 * Any thread may call these functions. Calls may share a const handle. A call taking
 * a mutable handle needs exclusive access to it, including when it consumes the handle.
 * No callback may unwind, enter ScanDAL or wait for a lock held across a ScanDAL call.
 * Use the C calling convention. Callbacks may run synchronously, concurrently and on
 * any thread, including during destruction or a refund to shared memory.
 *
 * Fallible calls take a final scandal_error **err. Pass NULL to discard details.
 * On failure they return NULL, false or SCANDAL_ERROR and store a new error
 * in *err if requested. Other outputs stay unchanged unless specified. Success leaves
 * *err alone.
 * Invalid tags, malformed messages and binding failures are errors. */
#ifndef SCANDAL_H
#define SCANDAL_H
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif

typedef struct scandal_error scandal_error;
typedef struct scandal_message scandal_message;
typedef struct scandal_session scandal_session;
typedef struct scandal_buffer_pool scandal_buffer_pool;
typedef struct scandal_host scandal_host;
typedef struct scandal_memory scandal_memory;
typedef struct scandal_store scandal_store;
typedef struct scandal_formats scandal_formats;
typedef struct scandal_format scandal_format;
typedef struct scandal_file scandal_file;
typedef struct scandal_load scandal_load;
typedef struct scandal_plan scandal_plan;
typedef struct scandal_estimate scandal_estimate;
typedef struct scandal_dynamic scandal_dynamic;
typedef struct scandal_join_keys scandal_join_keys;
typedef struct scandal_scan scandal_scan;
typedef struct scandal_worker scandal_worker;
typedef struct scandal_gather scandal_gather;
typedef struct scandal_gather_delivery scandal_gather_delivery;
typedef struct scandal_read scandal_read;
typedef struct scandal_batch scandal_batch;
typedef struct scandal_merger scandal_merger;
typedef struct scandal_stats scandal_stats;

typedef int32_t scandal_progress;
#define SCANDAL_ERROR    ((scandal_progress)-1) /* failed or cancelled */
#define SCANDAL_DONE     ((scandal_progress)0)  /* finished */
#define SCANDAL_CONTINUE ((scandal_progress)1)  /* step again */
#define SCANDAL_IDLE     ((scandal_progress)2)  /* see the load or worker protocol */
#define SCANDAL_OUTPUT   ((scandal_progress)3)  /* worker returned a batch */

/* Text, including paths, names and diagnostics, is UTF-8 without a terminator.
 * Object identities and protobufs are raw bytes. An empty optional message is absent.
 * Expressions use vortex.expr.Expr, functions vortex.expr.AggregateFn, types
 * vortex.dtype.DType and values vortex.scalar.Scalar. */
typedef struct scandal_bytes {
    const uint8_t *data;
    size_t len;
} scandal_bytes;

/* Borrowed, NUL-terminated UTF-8. Embedded NULs appear as the two characters \0. */
const char *scandal_error_message(const scandal_error *);
void scandal_error_free(scandal_error *);

scandal_bytes scandal_message_bytes(const scandal_message *); /* borrowed from it */
void scandal_message_free(scandal_message *);

/* ==== What the host supplies ==== */

/* Supply both allocate and deallocate. The session requests a positive size and
 * a power-of-two alignment. Return at least size bytes at that alignment.
 * Returning NULL aborts the process. Deallocation gets the same pointer, size
 * and alignment. */
typedef struct scandal_allocator {
    void *context;
    void *(*allocate)(void *context, size_t size, size_t alignment);
    void (*deallocate)(void *context, void *ptr, size_t size, size_t alignment);
    void (*release)(void *context); /* optional */
} scandal_allocator;

/* For allocator, host and memory account, a successful constructor takes the context.
 * If supplied, release runs once after the last use, including retained allocations
 * and charges. It may run after the last read, scan or exported vector goes away.
 * On failure the caller keeps the context and release does not run.
 *
 * A session holds the functions, types and allocator. NULL uses the library allocator.
 * Use the same session to open, load, plan and scan related data. */
scandal_session *scandal_session_new(const scandal_allocator *, scandal_error **err);
void scandal_session_free(scandal_session *);

/* Optional integer interval lookup for Advice::with_integer_lookup on a session.
 * Test an inclusive 128-bit signed interval [lo, hi]; return false only to prove
 * no value in [lo, hi] can match, and NULL must never match.
 * If bind returns true, ScanDAL takes ownership of out->context and calls
 * out->release once after the last use (even if out->may_contain is NULL).
 * Setting a lookup on a session that already has one fails with an error. */
typedef struct scandal_i128 {
    uint64_t lo;
    int64_t hi;
} scandal_i128;
typedef bool (*scandal_may_contain_fn)(void *context, scandal_i128 lo, scandal_i128 hi);
typedef struct scandal_interval_matcher {
    void *context;
    scandal_may_contain_fn may_contain;
    void (*release)(void *context); /* optional */
} scandal_interval_matcher;
typedef bool (*scandal_integer_lookup_fn)(void *context, scandal_bytes expr,
                                          scandal_interval_matcher *out);
typedef struct scandal_integer_lookup {
    void *context;
    scandal_integer_lookup_fn bind;
    void (*release)(void *context); /* optional */
} scandal_integer_lookup;
bool scandal_session_set_integer_lookup(scandal_session *, const scandal_integer_lookup *,
                                        scandal_error **err);

/* Wake callbacks signal and return. A shared host wakes every matching waiter across
 * all its scans and loads. A seat is a worker number within a scan. For separate
 * wakeups make one host per set of waiters.
 *
 * Omit notify or reader only if the host ensures progress without that signal,
 * including after another scan or load returns shared memory. Even with ring,
 * some events call notify directly. */
typedef struct scandal_callbacks {
    void *context;
    uint64_t (*clock)(void *context); /* required, cheap monotonic nanoseconds */
    void (*notify)(void *context);     /* wake all idle workers */
    void (*ring)(void *context, size_t seat); /* wake this seat in each scan, NULL uses notify */
    void (*reader)(void *context);     /* wake all readers, including load drivers */
    void (*release)(void *context);    /* optional */
} scandal_callbacks;

/* Scans and loads retain the host. Freeing this handle releases one reference. */
scandal_host *scandal_host_new(const scandal_callbacks *, scandal_error **err);
void scandal_host_free(scandal_host *);

/* A shared soft limit for reads, decoded pages and queued output. A client may borrow
 * to make progress. Use one handle per pool. An optional account tracks charges.
 * Supply both grow and shrink. Neither may fail or block. */
typedef struct scandal_memory_account {
    void *context;
    void (*grow)(void *context, size_t bytes);
    void (*shrink)(void *context, size_t bytes);
    void (*release)(void *context); /* optional */
} scandal_memory_account;

/* A size-class buffer pool that retains idle host allocations up to capacity bytes.
 * NULL allocator uses the library allocator. Optional account tracks idle bytes. */
scandal_buffer_pool *scandal_buffer_pool_new(const scandal_allocator *, size_t capacity,
                                             const scandal_memory_account *account,
                                             scandal_error **err);
void scandal_buffer_pool_trim(const scandal_buffer_pool *);
void scandal_buffer_pool_free(scandal_buffer_pool *);
scandal_session *scandal_session_new_with_pool(const scandal_buffer_pool *, scandal_error **err);
scandal_memory *scandal_memory_new(size_t bytes, const scandal_memory_account *account,
                                   scandal_error **err);
/* Changing capacity can wake waiters. Existing charges stay in force. */
void scandal_memory_resize(const scandal_memory *, size_t bytes);
typedef struct scandal_memory_usage {
    size_t capacity, drawn, peak;
} scandal_memory_usage;
scandal_memory_usage scandal_memory_get_usage(const scandal_memory *);
size_t scandal_memory_debt(const scandal_memory *);
size_t scandal_memory_available(const scandal_memory *);
void scandal_memory_free(scandal_memory *);

/* Cache parsed metadata and dictionaries across loads and scans. Set workers
 * to the number of concurrent users. Zero selects one. */
scandal_store *scandal_store_new(size_t bytes, size_t workers);
bool scandal_store_is_empty(const scandal_store *);
uint64_t scandal_store_hits(const scandal_store *);
void scandal_store_free(scandal_store *);

/* An object is a file or blob. Equal names and equal nonempty revisions must identify
 * identical bytes across calls. Use a strong version or ETag. Weak tags and wildcards
 * are insufficient. Leave revision empty to limit reuse to this handle in this scan.
 * Keep contents stable from planning through the last read. Include format options
 * that affect interpretation in the name when sharing a store. */
typedef struct scandal_object {
    scandal_bytes name, revision;
} scandal_object;

/* len bytes starting at offset in the numbered object. */
typedef struct scandal_span {
    uint32_t object;
    uint64_t offset;
    uint32_t len;
} scandal_span;

/* Initial read latency and throughput. Everywhere, two zeros select local disk.
 * A single zero passes through unchanged. Measurements update the estimate. */
typedef struct scandal_link {
    uint64_t latency_ns, bytes_per_s;
} scandal_link;
scandal_link scandal_object_store(void);

typedef struct scandal_resources {
    const scandal_host *host;     /* required */
    const scandal_memory *memory; /* NULL gives this client a private 1 GiB limit */
    const scandal_store *store;   /* optional cache */
    scandal_link link;
    /* An empty list allows anonymous numbers until a plan or lookup binds names.
     * Once named, every referenced number needs a binding. Supply objects from
     * zero up. The plan's own bindings take precedence. */
    const scandal_object *objects;
    size_t objects_len;
} scandal_resources;

/* Supply exactly span.len bytes. NULL data is valid only at zero length.
 * Without release the call copies the bytes with the session allocator.
 * With release the call takes ownership. Provide immutable, thread-safe storage
 * backed by the session's allocation policy. Keep it accessible until release(owner).
 * Release runs once, even for empty or rejected buffers and on error or cancellation.
 * It may run during the call or after the scan. Unaligned input may require copies. */
typedef struct scandal_buffer {
    const uint8_t *data;
    size_t len;
    void (*release)(void *owner);
    void *owner;
} scandal_buffer;

/* ==== From files to a plan ==== */

/* Find a file format that needs no options. Use scandal_table.h for other sources.
 * The named lookup ignores ASCII case. The path lookup matches the extension. */
scandal_format *scandal_formats_named(const scandal_formats *, scandal_bytes name,
                                      scandal_error **err);
scandal_format *scandal_formats_of(const scandal_formats *, scandal_bytes path); /* or NULL */
/* An alignment that suits every format, for buffers that the host reads into. */
size_t scandal_formats_max_alignment(const scandal_formats *);
void scandal_formats_free(scandal_formats *);

scandal_bytes scandal_format_name(const scandal_format *); /* borrowed from it */
size_t scandal_format_alignment(const scandal_format *);
/* A trailer format starts at the end of the file. A dense format promises that
 * every position in an opened file contains a row before external deletes. */
bool scandal_format_trailer(const scandal_format *);
bool scandal_format_dense(const scandal_format *);
void scandal_format_free(scandal_format *);

/* For a trailer format, the engine chooses the starting range at the end of
 * the file. files counts simultaneous opens. The trailer variant gives just
 * the standard suffix. Neither call reads any bytes. */
scandal_span scandal_span_first(uint32_t object, uint64_t size, size_t files, scandal_link);
scandal_span scandal_span_trailer(uint32_t object, uint64_t size);

/* Describe a file for later opening. first ends at the object's size. Resolve
 * scandal_format_check before sampling or opening a standalone file. Files, plans
 * and lookups retain their session. A ready file wraps an existing plan. */
scandal_file *scandal_format_open(const scandal_format *, const scandal_session *,
                                  scandal_span first, scandal_error **err);
scandal_file *scandal_file_ready(const scandal_plan *);
void scandal_file_free(scandal_file *);

/* A load resolves a file to a plan or answers a table lookup. NULL resources give
 * a private unlimited budget without timing, cache or wake callbacks.
 * Before stepping, call load_supply for each range already fetched. This transfers
 * the buffer as described above. Untimed loads report the local disk estimate. */
scandal_load *scandal_load_new(const scandal_file *, const scandal_resources *,
                               scandal_error **err);
bool scandal_load_supply(scandal_load *, scandal_span, const scandal_buffer *,
                         scandal_error **err);

/* A step returns DONE, IDLE or ERROR. Step first. On IDLE ask next_read for
 * reads while capacity allows, stopping at NULL.
 * Start each read immediately. Arrange another step after each completion, failure
 * or return of a read, even if a subsequent pull yields NULL. Several completions
 * may share a step. Completion can call the clock and memory hooks but gives no
 * load progress signal.
 *
 * The first outstanding read can borrow memory. Additional reads may wait for
 * memory. Record the reader wake count before pulling and retry on a change or
 * when capacity returns. Never infer a memory wait from NULL alone.
 *
 * DONE saves the result. Take it with load_finish or lookup_loaded, or free the load.
 * After ERROR only free the load. */
scandal_progress scandal_load_step(scandal_load *, scandal_error **err);
scandal_read *scandal_load_next_read(scandal_load *); /* NULL if none */
/* Current estimate for subsequent opens, including observations so far. */
scandal_link scandal_load_link(const scandal_load *);
/* Return the plan of a DONE file load. Consume the load even on error. */
scandal_plan *scandal_load_finish(scandal_load *, scandal_error **err);
/* Outstanding reads remain valid. Complete or free each one. */
void scandal_load_free(scandal_load *);

/* A directory describes files of one table. File i keeps its span's object number.
 * Its row r has position i * SCANDAL_STRIDE + r. The scan opens files as needed.
 * Keep each file within its slot and the file count at or below SCANDAL_MAX_FILES. */
#define SCANDAL_STRIDE (UINT64_C(1) << 40)
#define SCANDAL_MAX_FILES ((size_t)16777215)

/* Use a known common type for the files. */
scandal_plan *scandal_directory_plan(const scandal_session *, scandal_bytes dtype,
                                     const scandal_file *const *files, size_t files_len,
                                     scandal_error **err);

/* One typed scalar per file, in listing order. All have the same type.
 * A file column can supply a partition value in place of a stored field. */
typedef struct scandal_file_column {
    scandal_bytes name;
    const scandal_bytes *values;
} scandal_file_column;
typedef int32_t scandal_names;
#define SCANDAL_NAMES_EXACT             ((scandal_names)0)
#define SCANDAL_NAMES_ASCII_INSENSITIVE ((scandal_names)1)

/* Provide room for two indices. Returns zero, one or two and writes that many.
 * Load these files together and pass their plans in this order to with_columns. */
size_t scandal_directory_sample(size_t files_len, size_t *out);
/* Use the first sample's fields. Later files can have missing or narrower fields.
 * Pass a nonempty listing. Its sampled slots in files are ignored and may be NULL. */
scandal_plan *scandal_directory_with_columns(const scandal_plan *const *sample, size_t sample_len,
                                             const scandal_file *const *files, size_t files_len,
                                             const scandal_file_column *columns,
                                             size_t columns_len, scandal_names,
                                             scandal_error **err);
/* Merge the schemas of all files in a nonempty listing. */
scandal_plan *scandal_directory_union(const scandal_plan *const *files, size_t files_len,
                                      const scandal_file_column *columns, size_t columns_len,
                                      scandal_names, scandal_error **err);

/* Concatenate plans of the given type. Positions continue
 * from one plan to the next. Object numbers do not change, so plans that read
 * different objects need different numbers, or names of their own from
 * scandal_plan_with_objects. */
scandal_plan *scandal_plan_concat(const scandal_session *, scandal_bytes dtype,
                                  const scandal_plan *const *plans, size_t plans_len,
                                  scandal_error **err);

/* Bindings at this node, in number order. A child can shadow a parent's number.
 * A table plan names its paths in UTF-8 with consecutive numbers from zero. */
typedef struct scandal_numbered_object {
    uint32_t number;
    scandal_object object;
} scandal_numbered_object;
size_t scandal_plan_objects_len(const scandal_plan *);
scandal_numbered_object scandal_plan_object(const scandal_plan *, size_t i); /* borrowed */
/* Derive a plan with replacement bindings. Each number occurs at most once and
 * keeps naming the same bytes, since facts read earlier stay in the plan.
 * The original plan and the bindings of its children stay unchanged. */
scandal_plan *scandal_plan_with_objects(const scandal_plan *, const scandal_numbered_object *,
                                        size_t objects_len, scandal_error **err);

/* ==== What a query optimizer can ask without I/O ==== */

scandal_message *scandal_plan_dtype(const scandal_plan *, scandal_error **err);
/* Exclusive end of the address space. It can include gaps and deleted rows. */
uint64_t scandal_plan_positions(const scandal_plan *);
/* True if every position exists. dense_prefix writes the known length of an
 * initial run without gaps or deletes and returns false if unknown. */
bool scandal_plan_is_dense(const scandal_plan *);
bool scandal_plan_dense_prefix(const scandal_plan *, uint64_t *out);

/* Physical records or their ceiling, and inclusive bounds on live rows. */
typedef struct scandal_count {
    uint64_t physical, lower, upper;
} scandal_count;
scandal_count scandal_plan_count(const scandal_plan *);
/* Derive a lazy directory with one replacement count per child in listing order.
 * Supply trusted bounds with lower <= upper <= physical <= the child's slot size. */
scandal_plan *scandal_plan_with_counts(const scandal_plan *, const scandal_count *,
                                       size_t counts_len, scandal_error **err);

typedef struct scandal_cardinality {
    bool known;
    bool exact; /* if known and inexact, rows is an estimate with no bound guarantee */
    uint64_t rows;
} scandal_cardinality;

/* Fields are numbered in the plan type. nulls, if known, counts nulls in the
 * whole field. For distinct values see scandal_estimate_distinct.
 * min and max bound every non-null value, inclusively. Neither need occur.
 * Both are NULL without proven bounds, including when NaNs are possible.
 * Free both scalar messages. */
typedef struct scandal_column_facts {
    bool nulls_known;
    uint64_t nulls;
    scandal_message *min, *max;
} scandal_column_facts;
bool scandal_plan_column_facts(const scandal_plan *, size_t field, scandal_column_facts *out,
                               scandal_error **err);

/* Estimate surviving rows before limits. Supply only the static boolean filter
 * pushed into the scan. Empty asks for the unfiltered population, including any
 * listing estimate. An invalid filter fails even if the population is unknown.
 * Unknown is success with known false. The estimate retains the facts it uses. */
scandal_estimate *scandal_plan_estimate(const scandal_plan *, scandal_bytes filter,
                                        scandal_error **err);
scandal_cardinality scandal_estimate_rows(const scandal_estimate *);
/* Estimated distinct non-null values among at most limit survivors. Zero caps at
 * zero. UINT64_MAX removes the cap. */
scandal_cardinality scandal_estimate_distinct(const scandal_estimate *, size_t field,
                                              uint64_t limit);
/* True proves no null survives in the field. False gives no information. */
bool scandal_estimate_rejects_null(const scandal_estimate *, size_t field);
void scandal_estimate_free(scandal_estimate *);

/* Retain the same plan and session in a new handle. Free each handle independently. */
scandal_plan *scandal_plan_clone(const scandal_plan *);
void scandal_plan_free(scandal_plan *);

/* ==== The query ==== */

/* A dynamic predicate can change during a scan. Use a vortex.dynamic_expression
 * node in an expression. Its metadata is exactly four bytes, a little-endian uint32
 * index into the enclosing query's or setter's dynamics array. Its children supply
 * its inputs. The result is a nullable boolean.
 *
 * The body sees a non-null struct with nullable fields named "0", "1" and so on.
 * Access inputs by field name. Match child types to declared inputs after making
 * both nullable. All uses of one source share a reading within a snapshot.
 *
 * The scan processes input in pieces called strips. When the filter or output
 * uses a dynamic predicate, the scan takes one snapshot per strip or independent
 * output batch. The snapshot covers advice, too.
 * Otherwise the scan may refresh advice independently. Changes never revise work
 * already decided. */
scandal_dynamic *scandal_dynamic_new(const scandal_session *, const scandal_bytes *input_dtypes,
                                     size_t inputs_len, scandal_error **err);
/* Initially true. Publish a boolean body, which may use other dynamic predicates.
 * An invalid binding or a cycle fails and keeps the previous body. Concurrent
 * updates take effect in publication order. A valid body can still fail on data.
 * A snapshot reads each source once, but not all at the same moment. Advice must
 * only tighten, whichever generations of its dependencies a snapshot combines. */
bool scandal_dynamic_set(const scandal_dynamic *, scandal_bytes expr,
                         const scandal_dynamic *const *dynamics, size_t dynamics_len,
                         scandal_error **err);
void scandal_dynamic_free(scandal_dynamic *);

/* Use this source in wanted.advice with one integer input. Its build-side keys
 * give a necessary condition only. A required filter using it is still approximate.
 * Check the join in the host. The test keeps null probes and can admit extra keys.
 * Negative or outlying keys and limited memory can reduce the test to a range.
 * In advice, bounds outside the probe type disable the test. In a required filter
 * they can fail the scan. All uses in a query need one probe type, up to nullability.
 * Do not call dynamic_set on it. */
scandal_dynamic *scandal_dynamic_join(void);
/* Start once. Estimate the build rows and give the available bytes. */
scandal_join_keys *scandal_join_keys_new(const scandal_dynamic *join, uint64_t rows, size_t bytes,
                                         scandal_error **err);
/* True while any strong reference to the source remains. Free the original dynamic
 * handle after binding the probes if this should track their lifetime. */
bool scandal_join_keys_needed(const scandal_join_keys *);
/* Add every non-null build key. */
void scandal_join_keys_extend_i64(scandal_join_keys *, const int64_t *keys, size_t len);
void scandal_join_keys_extend_u64(scandal_join_keys *, const uint64_t *keys, size_t len);
/* Consume and publish only after collecting the complete build side.
 * Free instead to leave the predicate passing every row. */
void scandal_join_keys_finish(scandal_join_keys *);
void scandal_join_keys_free(scandal_join_keys *);

/* Leave both messages empty for COUNT(*). Otherwise provide both.
 * ScanDAL aggregate IDs and metadata in vortex.expr.AggregateFn are
 *   scandal.integer_sum                  one byte, 0 wrapping or 1 wide
 *   scandal.nullable_sum                 vortex.expr.NumericalAggregateOpts
 *   scandal.total_order_float_extremum   two bytes, is_max and is_f32 (each 0 or 1)
 *   scandal.canonical_float_extremum     the same two flags
 * Empty numerical options mean skip_nans is false. Set it explicitly to skip NaNs.
 *
 * A partial is an aggregate state before finalization. accept_reordered lets the
 * scalar merger combine this measure's partials in arbitrary order even if that
 * can change rounding, transient overflow or the result. It also permits
 * regrouping additions for floating-point SUM and AVG regardless of scan order. */
typedef struct scandal_agg_request {
    scandal_bytes input;
    scandal_bytes function;
    bool accept_reordered;
} scandal_agg_request;

typedef int32_t scandal_null_handling;
#define SCANDAL_DROP                     ((scandal_null_handling)0)
#define SCANDAL_PRESERVE_NULLS           ((scandal_null_handling)1)
#define SCANDAL_PRESERVE_NULLS_AND_EMPTY ((scandal_null_handling)2)

/* Follow one or more named struct fields to a List or FixedSizeList. A null
 * ancestor counts as a null list. DROP emits nothing for null or empty lists.
 * PRESERVE_NULLS emits one null element for a null list. PRESERVE_NULLS_AND_EMPTY
 * also does this for an empty list.
 *
 * Bind element_filter to the declared element type. In the expanded row, replace
 * the list in place by the element, made nullable for either preserving policy.
 * Bind post_filter and projection to that row. Both filters must be boolean.
 * Even a synthetic null must pass both filters. */
typedef struct scandal_list_path {
    const scandal_bytes *names;
    size_t len;
} scandal_list_path;
typedef struct scandal_unnest {
    const scandal_bytes *list_path; /* names of nested fields down to the list */
    size_t list_path_len;
    scandal_null_handling null_handling;
    scandal_bytes element_filter; /* optional, over the element alone as the root */
    scandal_bytes post_filter;    /* optional, over that row */
    scandal_bytes projection;     /* over that row */
} scandal_unnest;

/* Set emit.kind to SCANDAL_ZIPPED_UNNEST and emit.unnest to &request.first.
 * Expand additional lists side by side to each parent's longest length.
 * All elements become nullable. Use post_filter for the padded row and
 * leave element_filter empty when zip_paths_len is nonzero. */
typedef struct scandal_zipped_unnest {
    scandal_unnest first;
    const scandal_list_path *zip_paths;
    size_t zip_paths_len;
} scandal_zipped_unnest;

/* Set emit.kind to SCANDAL_PROJECTED_UNNEST and emit.unnest to
 * &request.lists.first. For a single list leave lists.zip_paths_len zero.
 * The paths describe everything the host observes in the projection output.
 * A non-NULL part names a struct field. NULL steps into a list element.
 * Each path includes its entire subtree. No paths means the full output.
 * Output shape and field order are unchanged. Values of unobserved element
 * fields are unspecified. Filters still see all fields they reference. */
typedef struct scandal_field_path {
    const scandal_bytes *const *parts;
    size_t len;
} scandal_field_path;
typedef struct scandal_projected_unnest {
    scandal_zipped_unnest lists;
    const scandal_field_path *output_fields;
    size_t output_fields_len;
} scandal_projected_unnest;

typedef int32_t scandal_emit_kind;
#define SCANDAL_PROJECT   ((scandal_emit_kind)0)
#define SCANDAL_AGGREGATE ((scandal_emit_kind)1)
#define SCANDAL_UNNEST    ((scandal_emit_kind)2)
#define SCANDAL_ZIPPED_UNNEST ((scandal_emit_kind)3)
#define SCANDAL_PROJECTED_UNNEST ((scandal_emit_kind)4)

/* PROJECT evaluates projection on passing rows. UNNEST expands a list as above.
 * AGGREGATE emits keys k0, k1, ... and partials a0, a1, ... in request order.
 * Merge by key across workers, batches and even rows of one batch. With keys
 * and no measures, deduplicate the keys to get DISTINCT. Without keys there is
 * one global group with a state even for empty input. Use scandal_merger for it. */
typedef struct scandal_emit {
    scandal_emit_kind kind;
    scandal_bytes projection; /* PROJECT */
    const scandal_bytes *keys; /* AGGREGATE */
    size_t keys_len;
    const scandal_agg_request *measures;
    size_t measures_len;
    const scandal_unnest *unnest; /* all UNNEST kinds */
} scandal_emit;

/* Use the host's float order. ZEROS_EQUAL uses total order except for signed
 * zeros. CANONICAL also treats all NaNs as equal and greatest. */
typedef int32_t scandal_float_order;
#define SCANDAL_FLOAT_ZEROS_EQUAL ((scandal_float_order)0)
#define SCANDAL_FLOAT_TOTAL_ORDER ((scandal_float_order)1)
#define SCANDAL_FLOAT_CANONICAL   ((scandal_float_order)2)

/* Each declared order can give an independent order for a field. False means
 * order i says nothing about this field. If null placement is unknown, only
 * non-null values are ordered. Strings use byte order. */
typedef struct scandal_sort_key {
    bool descending, nulls_known, nulls_first;
    scandal_float_order float_order;
} scandal_sort_key;
size_t scandal_plan_orders_len(const scandal_plan *);
bool scandal_plan_order(const scandal_plan *, size_t i, size_t field, scandal_sort_key *out);

typedef struct scandal_order_key {
    scandal_bytes expr;
    bool descending, nulls_first;
} scandal_order_key;
/* Test a static expression against the plan. An invalid expression fails.
 * A valid expression can be unsupported, for example if it can fail on data. */
bool scandal_order_key_supported(const scandal_plan *, scandal_bytes expr, bool *supported,
                                 scandal_error **err);

/* The host sorts what it gets, skips offset rows and takes limit. */
typedef struct scandal_top_n {
    const scandal_order_key *keys;
    size_t keys_len;
    scandal_float_order float_order;
    uint64_t limit, offset;
    /* The keys are the whole order. Otherwise all ties at the cutoff are kept,
     * for the keys that the host has left. */
    bool complete;
} scandal_top_n;

typedef int32_t scandal_wanted_kind;
#define SCANDAL_ALL        ((scandal_wanted_kind)0)
#define SCANDAL_FIRST      ((scandal_wanted_kind)1)
#define SCANDAL_TOP_N      ((scandal_wanted_kind)2)
#define SCANDAL_CANDIDATES ((scandal_wanted_kind)3)
#define SCANDAL_HAVING     ((scandal_wanted_kind)4)

/* ALL requests every result. Never put FIRST or TOP_N below a remaining host
 * filter or join check. Rejected rows would count toward the limit.
 *
 * For FIRST set first to the limit plus any offset. Take that many rows if
 * available, earliest by position if ordered. Count surviving inputs before
 * aggregation or passing elements after both UNNEST filters.
 *
 * TOP_N returns candidates for the host to sort, skip and trim, so project what
 * that sort needs. PROJECT needs a nonempty supported order over the input. Pass a
 * supported prefix with complete false to keep ties at its boundary. UNNEST does not
 * support TOP_N.
 *
 * With AGGREGATE the engine can use an inclusive leading prefix of supported,
 * non-float fields that are themselves group keys. It falls back to ALL without
 * such a prefix, if the filter, group keys or measure inputs may fail, or if a
 * measure cannot be reordered. Merge groups before sorting. Every qualifying
 * group must reach that sort. No HAVING or residual test may intervene. Skipping
 * worse groups must not hide observable errors.
 *
 * HAVING takes one boolean expression in advice over the grouped AGGREGATE
 * output. It must be necessary for a complete group to pass. This scan must
 * contain every contribution to each key, and discarding failed groups must
 * never hide downstream errors. The scan may return extra groups, including
 * all groups when pruning is unsupported. Always merge partials and apply
 * the final HAVING predicate in the host.
 *
 * CANDIDATES gives the scan advice over input rows before expansion or projection.
 * It may skip a row where any advice is false or null. Recheck candidates in the
 * host. Rejection must be permanent. Advice can only get stricter.
 * Each expression must be boolean and safe to evaluate. Dynamic nodes may occur
 * at the root or under only AND and OR, with static, safe inputs. Invalid advice
 * fails binding. An unavailable or unsafe dynamic snapshot cannot exclude rows.
 * Errors evaluating usable expressions can still fail a scan.
 * Aggregates use only advice on plain grouping fields to skip whole groups.
 * Other valid advice is ignored. Scalar aggregates ignore all advice. */
typedef struct scandal_wanted {
    scandal_wanted_kind kind;
    uint64_t first;
    const scandal_top_n *top_n;
    const scandal_bytes *advice; /* vortex.expr.Expr */
    size_t advice_len;
} scandal_wanted;

/* Positions from start inclusive to end exclusive. Require start <= end. */
typedef struct scandal_range {
    uint64_t start, end;
} scandal_range;
/* A set of positions. Ranges can overlap and come in any order. Positions
 * that no row has are ignored. No ranges select no row. */
typedef struct scandal_rows {
    const scandal_range *ranges;
    size_t len;
} scandal_rows;

/* Set emit.projection for a plain scan. Zeroed remaining fields select all rows.
 * The dynamics array applies to every expression in the query, including emit. */
typedef struct scandal_query {
    const scandal_rows *rows; /* NULL for all */
    scandal_bytes filter;     /* optional boolean, only true survives */
    scandal_emit emit;
    /* Number PROJECT and UNNEST batches in position order. Set it for aggregates that
     * depend on order, such as vortex.first. The scan then reduces rows in order.
     * Merge grouped partials by batch sequence and by row within a batch. */
    bool ordered;
    scandal_wanted wanted;
    const scandal_dynamic *const *dynamics;
    size_t dynamics_len;
} scandal_query;

/* Bind and check the query. Return the type of its output batches. */
scandal_message *scandal_query_dtype(const scandal_plan *, const scandal_query *,
                                     scandal_error **err);

/* Inspect measure i of an aggregate query. A missing partial or final type is
 * an error. Free both returned messages. permits_reordered describes the function
 * before host acceptance. floating_sum identifies sums of floating-point inputs. */
typedef struct scandal_measure_info {
    scandal_message *partial_dtype, *final_dtype;
    bool permits_reordered, floating_sum;
} scandal_measure_info;
bool scandal_query_measure(const scandal_plan *, const scandal_query *, size_t i,
                           scandal_measure_info *out, scandal_error **err);

/* Try to answer a scalar aggregate from metadata without I/O. Success with
 * *out == NULL means open a scan. Otherwise *out owns the only partial to merge.
 * Only ALL without a row set or filter can qualify. */
bool scandal_query_metadata_partial(const scandal_plan *, const scandal_query *,
                                    scandal_batch **out, scandal_error **err);

/* ==== The scan ==== */

typedef struct scandal_config {
    scandal_resources resources;
    size_t workers;    /* maximum live workers, zero selects one */
    size_t batch_rows; /* projection or UNNEST row cap, zero selects SIZE_MAX */
    size_t reads;      /* maximum outstanding reads, zero selects SIZE_MAX */
} scandal_config;

/* Set resources.host. A worker steps until DONE or ERROR. Before stepping, record
 * a counter that notify and its ring increment. After IDLE wait only if unchanged
 * and no work is immediately possible. When ring signals a seat, its worker must
 * step again or give up the seat. Retry when read capacity returns too.
 *
 * Ask for reads after each step, completion and reader wake. Pull only when a
 * read can start immediately. Record the reader wake count before pulling. Pull
 * until NULL before sleeping on reader, and wait only while its count is unchanged.
 * If out of capacity, resume pulling when capacity returns. Send reader wakes to
 * code that pulls reads. A single thread can step, perform reads synchronously,
 * and step again after progress or a wake. IDLE followed by NULL does not
 * necessarily mean memory is short.
 *
 * On termination the host stops and wakes its readers. Do not rely on a further
 * reader wake. Keep the scan alive until queued tasks stop using it. */
scandal_scan *scandal_scan_open(const scandal_plan *, const scandal_query *,
                                const scandal_config *, scandal_error **err);
/* NULL ends this round. While live it arms reader for renewed demand. */
scandal_read *scandal_scan_next_read(const scandal_scan *);
/* An invitation to try up to this many pulls. Joining, withdrawal and competing
 * callers may leave fewer. Every live call arms reader, even with a positive
 * result. Only a NULL pull lets a reader wait on the callback.
 * To queue tasks, atomically raise the queued count to at least this result.
 * Schedule only the increase. Subtract unsubmitted or cancelled tasks. Each task
 * subtracts itself before pulling. */
size_t scandal_scan_more_reads(const scandal_scan *);
/* Fail an unfinished scan. The first terminal result stands. May synchronously
 * wake armed workers. A step already running can still return a batch.
 * Returning the last batch alone does not finish the scan. */
void scandal_scan_cancel(const scandal_scan *, scandal_bytes message);
scandal_stats *scandal_scan_stats(const scandal_scan *);
/* Cancels an unfinished scan and abandons undrained output. For all results,
 * finish the workers first. No call on this scan handle may race its destruction.
 * An active worker step can still return output. Returned batches stay valid.
 * Complete or free outstanding reads. */
void scandal_scan_free(scandal_scan *);

/* Claim a seat. Exhaustion fails this call and leaves the scan running. */
scandal_worker *scandal_scan_worker(const scandal_scan *, scandal_error **err);
size_t scandal_worker_seat(const scandal_worker *); /* the number passed to ring */

/* Pass a valid batch slot. Only OUTPUT writes it, giving the caller one batch.
 * CONTINUE and OUTPUT ask for another step. IDLE follows the wake protocol above.
 * DONE ends this worker. ERROR means scan failure or cancellation. Further steps
 * repeat the terminal result. DONE does not synchronize concurrent steps, exports
 * or reader tasks. Finish them before destroying the state they use. */
scandal_progress scandal_worker_step(scandal_worker *, scandal_batch **batch,
                                     scandal_error **err);
/* The next step measures time since a queued OUTPUT. To exclude intervening work,
 * pass the time consumption began on the host clock. If another task consumes the
 * batch, pass NULL to suppress the per-row sample. Elapsed time can still count
 * toward batch timing. */
void scandal_worker_handoff(scandal_worker *, const uint64_t *now_ns);
/* Release the seat. This may ring a peer synchronously. */
void scandal_worker_free(scandal_worker *);

/* A snapshot in display order. reads counts issues, including failed and returned
 * reads. Optional counters may be absent. Indexed work details and these gauges
 * follow the counters. peak_bytes and debt_bytes cover the whole memory pool.
 * link_bytes_per_s, link_latency_ns, queued_bytes, bytes_in_flight and ready
 * describe the scan. */
size_t scandal_stats_len(const scandal_stats *);
typedef struct scandal_metric {
    scandal_bytes name; /* borrowed from the stats */
    uint64_t value;
} scandal_metric;
scandal_metric scandal_stats_get(const scandal_stats *, size_t i);
void scandal_stats_free(scandal_stats *);

/* ==== Reads ==== */

scandal_span scandal_read_span(const scandal_read *);
/* Borrow name and revision from the read. False means no object is bound. */
bool scandal_read_object(const scandal_read *, scandal_object *);

/* End each read exactly once. Each call consumes it and may trigger callbacks.
 * For scans sent_ns is the I/O start on the host clock, or NULL if unknown.
 * Loads ignore sent_ns. Timed loads measure success from pull to completion.
 * A length mismatch delivers a read error. */
void scandal_read_complete(scandal_read *, const uint64_t *sent_ns, const scandal_buffer *);
/* Deliver an error. A consumer that needs these bytes may fail the scan or load. */
void scandal_read_fail(scandal_read *, const uint64_t *sent_ns, scandal_bytes message);
/* Return an untried read. The engine can offer the work again if still needed. */
void scandal_read_free(scandal_read *);

/* ==== Batches ==== */

typedef struct scandal_batch_info {
    uint64_t rows;
    uint64_t start;    /* first position of the region it came from */
    uint64_t sequence; /* counts batches without gaps, in order if ordered */
} scandal_batch_info;
scandal_batch_info scandal_batch_get_info(const scandal_batch *);
scandal_message *scandal_batch_dtype(const scandal_batch *, scandal_error **err);
/* The position that each row came from. out has room for as many as
 * the batch has rows. UNNEST repeats the position of the list. Aggregates have none,
 * which is an error. */
bool scandal_batch_positions(const scandal_batch *, uint64_t *out, size_t out_len,
                             scandal_error **err);
void scandal_batch_free(scandal_batch *);

/* Create a merger for an aggregate without keys. Use the same plan and query as
 * the scan. Each measure must permit reordered partials or set accept_reordered.
 * Rounding and transient overflow can depend on order, including for floating
 * sums, signed integer sums, narrow decimal sums and means. */
scandal_merger *scandal_merger_new(const scandal_plan *, const scandal_query *,
                                   scandal_error **err);
/* Borrow a one-row batch of partials from the same bound request, in measure order.
 * On failure only free the merger. Some measures may have been updated. */
bool scandal_merger_merge(scandal_merger *, const scandal_batch *, scandal_error **err);
/* Consume the merger and return one row of final a0, a1, ... values.
 * Checked overflow fails. Wrapping arithmetic follows the function's options. */
scandal_batch *scandal_merger_finish(scandal_merger *, scandal_error **err);
void scandal_merger_free(scandal_merger *);

/* ==== Gather ==== */

/* Point-lookup gather over a pinned plan. Pass field indices in columns.
 * open_with_position adds a virtual position column at index equal to the
 * plan's field count. */
scandal_gather *scandal_gather_open(const scandal_plan *, const size_t *columns,
                                    size_t columns_len, const scandal_config *,
                                    scandal_error **err);
scandal_gather *scandal_gather_open_with_position(const scandal_plan *, const size_t *columns,
                                                  size_t columns_len, scandal_bytes position_name,
                                                  const scandal_config *, scandal_error **err);
bool scandal_gather_announce(const scandal_gather *, uint64_t id, const uint64_t *positions,
                             size_t positions_len, scandal_error **err);
void scandal_gather_end(const scandal_gather *);
/* Returns SCANDAL_CONTINUE if work was done, SCANDAL_IDLE if idle, or SCANDAL_ERROR. */
scandal_progress scandal_gather_turn(const scandal_gather *, scandal_error **err);
/* Returns SCANDAL_OUTPUT (writing *out), SCANDAL_DONE, SCANDAL_IDLE, or SCANDAL_ERROR. */
scandal_progress scandal_gather_pop(const scandal_gather *, scandal_gather_delivery **out,
                                    scandal_error **err);
uint64_t scandal_gather_delivery_id(const scandal_gather_delivery *);
/* Borrowed ascending array of omitted request ordinals, valid until
 * scandal_gather_delivery_free. Returns NULL and writes 0 when empty. */
const uint32_t *scandal_gather_delivery_missing(const scandal_gather_delivery *, size_t *out_len);
/* Returns a new owned scandal_batch sharing the delivery's buffers. Free independently. */
scandal_batch *scandal_gather_delivery_batch(const scandal_gather_delivery *);
void scandal_gather_delivery_free(scandal_gather_delivery *);
void scandal_gather_cancel(const scandal_gather *, uint64_t id);
void scandal_gather_abort(const scandal_gather *, scandal_bytes message);
size_t scandal_gather_more_reads(const scandal_gather *);
scandal_read *scandal_gather_next_read(const scandal_gather *);
void scandal_gather_free(scandal_gather *);

#ifdef __cplusplus
}
#endif
#endif
