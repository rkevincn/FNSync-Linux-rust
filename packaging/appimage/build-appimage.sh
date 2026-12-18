#!/usr/bin/env bash
# Assemble a portable FNSync AppImage (x86_64 or aarch64).
# Requires: mksquashfs (squashfs-tools) and curl (for AppImageKit runtime if not cached).
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
out=${1:-"$root/.work/fusion/dist"}
mkdir -p "$out"
out=$(realpath "$out")

source "$root/packaging/version.sh"
upstream_version=$(fnsync_package_version "$root")
revision=${REVISION:-$(date +%Y%m%d)}
version="${upstream_version}-${revision}"
export FNSYNC_BUILD_VERSION="$version"

host_arch=$(uname -m)
arch=${ARCH:-$host_arch}
case "$arch" in
    x86_64|amd64) arch="x86_64" ;;
    aarch64|arm64) arch="aarch64" ;;
    *) echo "Unsupported ARCH: $arch (expected x86_64 or aarch64)" >&2; exit 1 ;;
esac

command -v mksquashfs >/dev/null 2>&1 || { echo "mksquashfs not found (install squashfs-tools)" >&2; exit 1; }

bin=${BIN_PATH:-}
if [[ -z "$bin" ]]; then
    cargo build --locked --release --manifest-path "$root/app/Cargo.toml"
    bin="${CARGO_TARGET_DIR:-"$root/app/target"}/release/fnsync"
fi
[[ -x "$bin" ]] || { echo "Binary not found or not executable: $bin" >&2; exit 1; }

cache_dir="${XDG_CACHE_HOME:-$HOME/.cache}/fnsync-appimage"
mkdir -p "$cache_dir"
runtime="$cache_dir/runtime-${arch}"
if [[ ! -f "$runtime" ]]; then
    url="https://github.com/AppImage/type2-runtime/releases/download/continuous/runtime-${arch}"
    echo "Downloading AppImage runtime: $url"
    curl -fsSL "$url" -o "$runtime.tmp"
    mv "$runtime.tmp" "$runtime"
fi

stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
appdir="$stage/FNSync.AppDir"
mkdir -p "$appdir/usr/bin" "$appdir/usr/share/applications" "$appdir/usr/share/icons/hicolor/256x256/apps"

install -Dm755 "$bin" "$appdir/usr/bin/fnsync"
install -Dm644 "$root/app/licenses/NOTICE.md" "$appdir/usr/share/doc/fnsync/NOTICE.md"
install -Dm644 "$root/app/licenses/rusqlite-LICENSE-MIT" "$appdir/usr/share/doc/fnsync/rusqlite-LICENSE-MIT"
install -Dm644 "$root/app/licenses/libsqlite3-sys-LICENSE-MIT" "$appdir/usr/share/doc/fnsync/libsqlite3-sys-LICENSE-MIT"
install -Dm644 "$root/app/assets/fnsync.png" "$appdir/fnsync.png"
install -Dm644 "$root/app/assets/fnsync.png" "$appdir/usr/share/icons/hicolor/256x256/apps/fnsync.png"
sed 's|^Exec=.*|Exec=fnsync|; s|^Icon=.*|Icon=fnsync|' \
    "$root/packaging/debian/fnsync.desktop" > "$appdir/fnsync.desktop"
cp "$appdir/fnsync.desktop" "$appdir/usr/share/applications/fnsync.desktop"

cat > "$appdir/AppRun" <<'APPRUN'
#!/bin/sh
HERE="$(dirname "$(readlink -f "$0")")"
export PATH="$HERE/usr/bin:$PATH"
exec "$HERE/usr/bin/fnsync" "$@"
APPRUN
chmod 0755 "$appdir/AppRun"

squash="$stage/app.squashfs"
mksquashfs "$appdir" "$squash" -root-owned -noappend -comp gzip >/dev/null
target="$out/fnsync-${version}-${arch}.AppImage"
cat "$runtime" "$squash" > "$target"
chmod 0755 "$target"
(cd "$out" && sha256sum "$(basename "$target")" > "$(basename "$target").sha256")
echo "Built AppImage: $target"
