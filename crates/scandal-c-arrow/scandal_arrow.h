/* Batches as Arrow, through the Arrow C data interface. */
#ifndef SCANDAL_ARROW_H
#define SCANDAL_ARROW_H
#include "scandal.h"
#ifdef __cplusplus
extern "C" {
#endif

/* As the Arrow specification defines them, for programs without its header. */
#ifndef ARROW_C_DATA_INTERFACE
#define ARROW_C_DATA_INTERFACE
#define ARROW_FLAG_DICTIONARY_ORDERED 1
#define ARROW_FLAG_NULLABLE 2
#define ARROW_FLAG_MAP_KEYS_SORTED 4
struct ArrowSchema {
    const char *format;
    const char *name;
    const char *metadata;
    int64_t flags;
    int64_t n_children;
    struct ArrowSchema **children;
    struct ArrowSchema *dictionary;
    void (*release)(struct ArrowSchema *);
    void *private_data;
};
struct ArrowArray {
    int64_t length;
    int64_t null_count;
    int64_t offset;
    int64_t n_buffers;
    int64_t n_children;
    const void **buffers;
    struct ArrowArray **children;
    struct ArrowArray *dictionary;
    void (*release)(struct ArrowArray *);
    void *private_data;
};
#endif

/* Both calls take empty output storage. They do not read it. On failure they
 * set out->release to NULL. Release each successful result independently with
 * out->release(out). Both results can outlive all ScanDAL handles. */

/* Get the default Arrow schema for a Vortex type, for example a query's type. */
bool scandal_arrow_schema(const scandal_session *, scandal_bytes dtype, struct ArrowSchema *out,
                          scandal_error **err);

typedef struct scandal_arrow_options {
    /* Share string and binary view buffers with the scan. This saves a copy but
     * can retain unselected data. By default the export compacts them. */
    bool share_buffers;
} scandal_arrow_options;

/* Consume the batch even on failure. Return an Arrow array, a struct for struct
 * rows. A NULL schema selects the default above. Otherwise borrow the requested
 * schema for this call. Unsupported conversions fail. NULL options are zeroed ones. */
bool scandal_arrow_export(scandal_batch *, const struct ArrowSchema *schema,
                          const scandal_arrow_options *options, struct ArrowArray *out,
                          scandal_error **err);

#ifdef __cplusplus
}
#endif
#endif
