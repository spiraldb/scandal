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
cc -std=c11 -fPIC -shared -O3 -Wall -Wextra -Werror -I"$here/.." -I"$here/../../scandal-c-vectors" \
    "$here/local.c" -L"$obj/lib" -lscandal_iceblood -Wl,-z,defs,-rpath,'$ORIGIN' -o "$obj/lib/libibscan.so"
