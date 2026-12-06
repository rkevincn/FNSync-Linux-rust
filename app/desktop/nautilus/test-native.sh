#!/bin/sh
# Run the actual native IPC paths with sanitizers and deliberately nonzero stack
# initialization, so an uninitialized reply reliably fails instead of passing
# by chance. Requires GCC/Clang, GLib development files and Nautilus 4 runtime.
# The tests also check that each emblem the provider can name has an icon.
set -eu
here=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
build=$(mktemp -d)
trap 'rm -rf "$build"' EXIT HUP INT TERM
ulimit -c 0
${CC:-cc} -O1 -g -Wall -Wextra -Werror -fno-omit-frame-pointer \
    -ftrivial-auto-var-init=pattern -fsanitize=address,undefined \
    -DUSE_MINI_NAUTILUS_HEADER -I"$here" \
    -DFNSYNC_EMBLEM_DIR="\"$here/emblems/\"" \
    -o "$build/test-native" "$here/test-native.c" \
    $(pkg-config --cflags --libs glib-2.0 gobject-2.0 gio-2.0) \
    -l:libnautilus-extension.so.4
"$build/test-native" "$@"
