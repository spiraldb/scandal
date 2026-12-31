/* File options and tables. To resolve a path, the library returns a lookup.
 * The host answers one question at a time until the result is ready. */
#ifndef SCANDAL_TABLE_H
#define SCANDAL_TABLE_H
#include "scandal.h"
#ifdef __cplusplus
extern "C" {
#endif

typedef struct scandal_source scandal_source;
typedef struct scandal_lookup scandal_lookup;
typedef struct scandal_table scandal_table;

/* A source is a file or table format exposed by name. Tables come first.
 * Source names are unique within a selection. A file that shares its name
 * with a table gains the suffix "_file". Names use ASCII lower case. */
size_t scandal_formats_len(const scandal_formats *);
scandal_source *scandal_formats_source(const scandal_formats *, size_t i);
/* Return a validated subset in source order. Indices refer to the input list.
 * Pass distinct indices. Zero count selects none.
 * Look up names and indices again in the new list. */
scandal_formats *scandal_formats_select(const scandal_formats *, const size_t *indices,
                                        size_t count, scandal_error **err);
scandal_bytes scandal_source_name(const scandal_source *); /* borrowed */
bool scandal_source_is_table(const scandal_source *);
/* File extensions omit the dot. Tables have none. */
size_t scandal_source_extensions_len(const scandal_source *);
scandal_bytes scandal_source_extension(const scandal_source *, size_t i); /* borrowed */

typedef int32_t scandal_argument;
#define SCANDAL_STRING   ((scandal_argument)0)
#define SCANDAL_INTEGER  ((scandal_argument)1)
#define SCANDAL_UNSIGNED ((scandal_argument)2)
typedef struct scandal_option_spec {
    scandal_bytes name; /* borrowed from the source */
    scandal_argument kind;
    bool required;
} scandal_option_spec;
size_t scandal_source_options_len(const scandal_source *);
scandal_option_spec scandal_source_option(const scandal_source *, size_t i); /* i < options_len */
void scandal_source_free(scandal_source *);

/* Supply each option at most once using its exact name. Include every required
 * option. Write signed and unsigned 64-bit integers in decimal. */
typedef struct scandal_option {
    scandal_bytes name, value;
} scandal_option;

/* Bind options to a file source. */
scandal_format *scandal_source_format(const scandal_source *, const scandal_option *,
                                      size_t options_len, scandal_error **err);
/* Check that this path can be opened as a standalone file. For example, DuckDB
 * refuses a nonempty write-ahead log. READY means yes. Failure reports why. */
scandal_lookup *scandal_format_check(const scandal_format *, scandal_bytes path,
                                     const scandal_session *, scandal_error **err);
/* Open a table source with the selected readers for its files. READY gives a table.
 * The table retains this session for planning and subsequent lookups. */
scandal_lookup *scandal_source_open_table(const scandal_source *, scandal_bytes path,
                                          const scandal_option *, size_t options_len,
                                          const scandal_formats *, const scandal_session *,
                                          scandal_link, scandal_error **err);

scandal_message *scandal_table_dtype(const scandal_table *, scandal_error **err);
scandal_cardinality scandal_table_rows(const scandal_table *); /* before filtering */
/* Probe with an empty filter. Immediate READY gives the complete plan. Otherwise
 * free the probe without answering. When static predicates are bound, call again
 * with the pushed boolean filter, or empty if none, and drive that lookup.
 * The plan may exclude files using the filter. Enforce it in every scan of that plan.
 * Positions belong to the plan that produced them, since excluded files have none.
 * To keep positions between scans, plan without a filter and reuse that plan. */
scandal_lookup *scandal_table_plan(const scandal_table *, scandal_bytes filter,
                                   scandal_error **err);
void scandal_table_free(scandal_table *);

/* Answer the current question once. Every lookup operation needs exclusive access.
 * After an error only free the lookup. Free at any time to abandon the request. */
typedef int32_t scandal_question;
#define SCANDAL_READY ((scandal_question)0) /* the result is available */
#define SCANDAL_LIST  ((scandal_question)1) /* list directory at path 0 */
#define SCANDAL_SIZES ((scandal_question)2) /* sizes in path order */
#define SCANDAL_WHOLE ((scandal_question)3) /* size and load of path 0 */
#define SCANDAL_READ  ((scandal_question)4) /* one load across all paths */

scandal_question scandal_lookup_question(scandal_lookup *);
size_t scandal_lookup_paths_len(scandal_lookup *);
/* Pass i < paths_len. Borrowed until answering, starting a load or freeing the lookup. */
scandal_bytes scandal_lookup_path(scandal_lookup *, size_t i);
/* For READ, true means each path permanently identifies its contents in this store. */
bool scandal_lookup_immutable(scandal_lookup *);

/* LIST takes the full paths of immediate children. Include only facts already
 * present in the listing. Leave revision empty if there is no strong validator. */
typedef struct scandal_entry {
    scandal_bytes path;
    bool size_known, modified_known;
    uint64_t size;
    int64_t modified_ms; /* Unix milliseconds */
    scandal_bytes revision;
} scandal_entry;
bool scandal_lookup_list(scandal_lookup *, const scandal_entry *, size_t len,
                         scandal_error **err);
/* SIZES takes one entry per path. Set present to false for a missing object.
 * Report other I/O failures to the host and abandon the lookup. */
typedef struct scandal_size {
    bool present;
    uint64_t size;
} scandal_size;
bool scandal_lookup_sizes(scandal_lookup *, const scandal_size *sizes, size_t len,
                          scandal_error **err);

/* Start exactly one load for WHOLE or READ. WHOLE passes size and the current link
 * estimate to the parser once. Object zero is path zero. The host can get the size
 * and bytes in one read and call scandal_load_supply. READ ignores size. Object i
 * is path i. Drive one load even for an empty list.
 *
 * NULL resources use the file load defaults and the local disk estimate.
 * By default paths supply object names. Immutable READ uses the revision "immutable".
 * Other revisions start empty. A supplied object list replaces all these bindings
 * in path order. The lookup supplies the session.
 *
 * While a load is pending, only answer with it or abandon the lookup. The handles
 * own independent references. If abandoning, free both. */
scandal_load *scandal_lookup_load(scandal_lookup *, uint64_t size, const scandal_resources *,
                                  scandal_error **err);
/* Consume the matching DONE load, even on error. Success advances the lookup. */
bool scandal_lookup_loaded(scandal_lookup *, scandal_load *, scandal_error **err);

/* At READY take an owned reference to the result. The wrong kind returns NULL.
 * A successful file check has neither result. */
scandal_table *scandal_lookup_table(scandal_lookup *);
scandal_plan *scandal_lookup_plan(scandal_lookup *);
void scandal_lookup_free(scandal_lookup *);

#ifdef __cplusplus
}
#endif
#endif
