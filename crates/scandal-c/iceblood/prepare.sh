#!/bin/sh
# Prepare a clean Iceblood 0.4.2 tree and compile the host-side shim.
set -eu
if [ "$#" != 3 ]; then
    echo "usage: $0 ICEBLOOD_SOURCE NEW_WORK_DIR LIBSCANDAL_ICEBLOOD_SO" >&2
    exit 2
fi
here=$(cd "$(dirname "$0")" && pwd)
mkdir "$2"
cp -a "$1/." "$2/"
patch -d "$2" -p1 --fuzz=0 < "$here/iceblood.patch"
cp "$here/scandal.blood" "$2/pkg/scan/"
obj="$2/pkg/objstore"
mkdir "$obj/lib"
cp "$3" "$obj/lib/libscandal_iceblood.so"
# Local-only builds need no HTTP client. thread-safe global init requires curl 7.84.
if [ -z "${CURL_LIBS:-}" ] && pkg-config --atleast-version=7.84 libcurl 2>/dev/null; then
    CURL_CFLAGS=$(pkg-config --cflags libcurl)
    CURL_LIBS=$(pkg-config --libs libcurl)
fi
# Allow explicit flags for a separate libcurl development prefix.
# shellcheck disable=SC2086
cc ${CURL_LIBS:+-DIBSC_S3 -pthread} ${CURL_CFLAGS:-} -std=c11 -fPIC -shared -O3 -Wall -Wextra -Werror -I"$here/.." -I"$here/../../scandal-iceblood" \
    "$here/local.c" -L"$obj/lib" -lscandal_iceblood ${CURL_LIBS:-} -Wl,-z,defs,-rpath,'$ORIGIN' -o "$obj/lib/libibscan.so"
