#!/bin/sh
# Copy a clean Iceblood 0.4.2 source tree, then patch the copy.
set -eu
if [ "$#" != 3 ]; then
    echo "usage: $0 ICEBLOOD_SOURCE NEW_WORK_DIR LIBSCANDAL_C_SO" >&2
    exit 2
fi
here=$(cd "$(dirname "$0")" && pwd)
mkdir "$2"
cp -a "$1/." "$2/"
patch -d "$2" -p1 --fuzz=0 < "$here/iceblood.patch"
cp "$here/scandal.blood" "$2/pkg/scan/"
cp "$here/local.c" "$here/../scandal.h" "$2/pkg/objstore/"
mkdir "$2/pkg/objstore/lib"
cp "$3" "$2/pkg/objstore/lib/libscandal_c.so"
