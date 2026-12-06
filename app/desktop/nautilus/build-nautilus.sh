#!/bin/sh
# Build (and optionally install) the native Nautilus 4 extension libfnsync-nautilus.so.
# Usage:
#   ./build-nautilus.sh                    # builds and installs to ~/.local/share/nautilus/extensions-4/
#   ./build-nautilus.sh --out /path/to.so  # builds directly to the requested path (for packaging)
set -e
here=$(cd "$(dirname "$0")" && pwd)

OUT_PATH=""
if [ "$1" = "--out" ]; then
    if [ -z "$2" ]; then
        echo "Usage: $0 [--out OUTPUT_SO_PATH]" >&2
        exit 2
    fi
    OUT_PATH="$2"
fi

NAUTILUS_PKG=""
for c in libnautilus-extension-4 libnautilus-extension; do
    if pkg-config --exists "$c" 2>/dev/null; then
        NAUTILUS_PKG="$c"
        break
    fi
done

EXTRA_CFLAGS=""
if [ -n "$NAUTILUS_PKG" ]; then
    INCDIR=$(pkg-config --variable=includedir "$NAUTILUS_PKG")
    EXTRA_CFLAGS="-I$INCDIR/nautilus $(pkg-config --cflags "$NAUTILUS_PKG")"
else
    if ! pkg-config --exists glib-2.0 gobject-2.0 gio-2.0 2>/dev/null; then
        echo "glib-2.0 / gobject-2.0 / gio-2.0 dev headers not found." >&2
        echo "Install: sudo apt install libglib2.0-dev" >&2
        exit 1
    fi
    EXTRA_CFLAGS="-DUSE_MINI_NAUTILUS_HEADER -I$here"
fi

if [ -n "$OUT_PATH" ]; then
    mkdir -p "$(dirname "$OUT_PATH")"
    target="$OUT_PATH"
else
    mkdir -p "$here/build"
    target="$here/build/libfnsync-nautilus.so"
fi

# Nautilus loads extensions into its own process, so libnautilus-extension symbols resolve at load time.
${CC:-cc} -O2 -Wall -Wextra -Werror -fPIC -shared \
    -o "$target" "$here/fnsync-nautilus.c" \
    $EXTRA_CFLAGS \
    $(pkg-config --cflags --libs glib-2.0 gobject-2.0 gio-2.0) \
    -Wl,--allow-shlib-undefined

if [ -z "$OUT_PATH" ]; then
    dest="${XDG_DATA_HOME:-$HOME/.local/share}/nautilus/extensions-4"
    mkdir -p "$dest"
    cp "$target" "$dest/libfnsync-nautilus.so"
    echo "installed $dest/libfnsync-nautilus.so"
    echo "Restart Files with: nautilus -q"
else
    echo "built $target"
fi
