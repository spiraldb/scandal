#include "scandal_arrow.h"
#include "scandal_formats.h"
#include "scandal_table.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

extern scandal_error *err;

#define CHECK(test) do { if (!(test)) { \
    fprintf(stderr, "%s:%d: %s failed. %s\n", __FILE__, __LINE__, #test, \
            err ? scandal_error_message(err) : ""); \
    abort(); \
} } while (0)
#define BYTES(s) ((scandal_bytes){(const uint8_t *)(s), sizeof(s) - 1})

/* DType and get_item expression protobufs. */
#define I64 "\x1a\x02\x08\x07"
#define FIELD "\x0a\x0fvortex.get_item\x12\x0f\x0a\x0bvortex.root\x1a\x00"
#define AMOUNT FIELD "\x1a\x08\x0a\x06" "amount"
#define GE_5000 \
    "\x12\x1f\x0a\x0evortex.literal\x1a\x0d\x0a\x0b\x0a\x04" I64 \
    "\x12\x03\x18\x90\x4e\x1a\x02\x08\x03"

void catalog(scandal_session *, scandal_formats *, scandal_plan *, size_t file_size);
