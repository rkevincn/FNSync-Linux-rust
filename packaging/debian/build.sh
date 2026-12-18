#!/usr/bin/env bash
# Build Debian packages for FNSync (amd64 or arm64).
# For lower glibc baselines (e.g. Ubuntu 22.04 / Debian 12), run via
# packaging/debian/build-container.sh so symbols stay <= GLIBC 2.34/2.35.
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
arch=${ARCH:-$(dpkg --print-architecture)}
case "$arch" in
    amd64) multiarch="x86_64-linux-gnu" ;;
    arm64) multiarch="aarch64-linux-gnu" ;;
    *) echo "Unsupported Debian architecture: $arch (expected amd64 or arm64)" >&2; exit 1 ;;
esac

cargo_args=(build --locked --release --manifest-path "$root/app/Cargo.toml")
if [[ -n "${CARGO_TARGET:-}" ]]; then
    cargo_args+=(--target "$CARGO_TARGET")
    bin="${CARGO_TARGET_DIR:-"$root/app/target"}/$CARGO_TARGET/release/fnsync"
else
    bin="${CARGO_TARGET_DIR:-"$root/app/target"}/release/fnsync"
fi
cargo "${cargo_args[@]}"

if [[ -n "${MAX_GLIBC:-}" ]]; then
    max_sym=$(objdump -T "$bin" | grep -oE 'GLIBC_[0-9]+\.[0-9]+(\.[0-9]+)?' | sed 's/GLIBC_//' | sort -V | tail -n 1 || true)
    if [[ -n "$max_sym" ]] && [[ "$(printf '%s\n%s\n' "$MAX_GLIBC" "$max_sym" | sort -V | tail -n 1)" != "$MAX_GLIBC" ]]; then
        echo "Binary requires GLIBC_$max_sym which exceeds MAX_GLIBC=$MAX_GLIBC" >&2
        exit 1
    fi
fi

stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
pkg="$stage/fnsync"
mkdir -p "$pkg/DEBIAN"

install -Dm755 "$bin" "$pkg/usr/bin/fnsync"
install -Dm644 "$root/packaging/debian/fnsync.desktop" "$pkg/usr/share/applications/fnsync.desktop"
install -Dm644 "$root/app/assets/fnsync.png" "$pkg/usr/share/icons/hicolor/256x256/apps/fnsync.png"

install -Dm644 "$root/app/desktop/nautilus/fnsync.py" "$pkg/usr/share/nautilus-python/extensions/fnsync.py"
for icon in "$root"/app/desktop/nautilus/emblems/*.svg "$root"/app/desktop/nautilus/emblems/*.icon; do
    [[ -f "$icon" ]] || continue
    install -Dm644 "$icon" "$pkg/usr/share/icons/hicolor/scalable/emblems/$(basename "$icon")"
done

nautilus_so="$pkg/usr/lib/$multiarch/nautilus/extensions-4/libfnsync-nautilus.so"
"$root/app/desktop/nautilus/build-nautilus.sh" --out "$nautilus_so"
chmod 0644 "$nautilus_so"

if [[ -n "${MAX_GLIBC:-}" ]]; then
    max_so_sym=$(objdump -T "$nautilus_so" | grep -oE 'GLIBC_[0-9]+\.[0-9]+(\.[0-9]+)?' | sed 's/GLIBC_//' | sort -V | tail -n 1 || true)
    if [[ -n "$max_so_sym" ]] && [[ "$(printf '%s\n%s\n' "$MAX_GLIBC" "$max_so_sym" | sort -V | tail -n 1)" != "$MAX_GLIBC" ]]; then
        echo "Nautilus extension requires GLIBC_$max_so_sym which exceeds MAX_GLIBC=$MAX_GLIBC" >&2
        exit 1
    fi
fi

# Refresh hicolor icon cache so Nautilus emblems show immediately after install/removal.
cat > "$pkg/DEBIAN/postinst" <<'HOOK'
#!/bin/sh
set -e
if command -v gtk-update-icon-cache >/dev/null 2>&1; then
    gtk-update-icon-cache -q -t -f /usr/share/icons/hicolor || true
fi
HOOK
cat > "$pkg/DEBIAN/postrm" <<'HOOK'
#!/bin/sh
set -e
if command -v gtk-update-icon-cache >/dev/null 2>&1; then
    gtk-update-icon-cache -q -t -f /usr/share/icons/hicolor || true
fi
HOOK
chmod 0755 "$pkg/DEBIAN/postinst" "$pkg/DEBIAN/postrm"

mkdir -p "$stage/debian"
printf 'Source: fnsync\n\nPackage: fnsync\nArchitecture: %s\n' "$arch" > "$stage/debian/control"
libs=$(cd "$stage" && dpkg-shlibdeps --ignore-missing-info -O -e"$pkg/usr/bin/fnsync")
libs=${libs#shlibs:Depends=}

# Note: mDNS discovery is pure Rust (no python3-dbus or avahi-daemon needed).
# WebKit2GTK, GNOME directory thumbnails and Nautilus integration are optional (Recommends).
cat > "$pkg/DEBIAN/control" <<CONTROL
Package: fnsync
Version: $version
Architecture: $arch
Section: net
Priority: optional
Maintainer: FNSync Linux contributors <fnsync@localhost>
Depends: $libs, libegl1, libgl1, libwayland-client0, libxkbcommon0, libxkbcommon-x11-0, libx11-6, libxcb1, libxcursor1, libxi6, libxrandr2, fuse3 | fuse, xdg-utils
Recommends: python3-gi, gir1.2-gtk-3.0, gir1.2-webkit2-4.1, gir1.2-gnomedesktop-4.0, fonts-noto-cjk, nautilus, libnautilus-extension4 | python3-nautilus, zenity
Description: Unofficial Linux desktop sync client for fnOS
 Synchronize folders with block deltas and on-demand FUSE mounts,
 with built-in Nautilus file manager integration (emblems, context menu,
 status column, and properties).
CONTROL

export SOURCE_DATE_EPOCH=${SOURCE_DATE_EPOCH:-$(git -C "$root" log -1 --format=%ct)}
mkdir -p "$pkg/usr/share/doc/fnsync"
cat "$root/app/licenses/NOTICE.md" "$root/app/licenses/fn-sync-linux-unofficial-GPL-3.0.txt" > "$pkg/usr/share/doc/fnsync/copyright"
install -Dm644 "$root/app/licenses/fn-sync-linux-unofficial-GPL-3.0.txt" "$pkg/usr/share/doc/fnsync/GPL-3.txt"
install -Dm644 "$root/app/vendor/eframe/LICENSE-MIT" "$pkg/usr/share/doc/fnsync/eframe-LICENSE-MIT"
install -Dm644 "$root/app/vendor/eframe/LICENSE-APACHE" "$pkg/usr/share/doc/fnsync/eframe-LICENSE-APACHE"
install -Dm644 "$root/app/licenses/rusqlite-LICENSE-MIT" "$pkg/usr/share/doc/fnsync/rusqlite-LICENSE-MIT"
install -Dm644 "$root/app/licenses/libsqlite3-sys-LICENSE-MIT" "$pkg/usr/share/doc/fnsync/libsqlite3-sys-LICENSE-MIT"
filename="fnsync_${version}_${arch}.deb"
find "$pkg" -print0 | xargs -0 touch --no-dereference --date="@$SOURCE_DATE_EPOCH"
dpkg-deb -Zxz --root-owner-group --build "$pkg" "$out/$filename"
(cd "$out" && sha256sum "$filename" > SHA256SUMS)
echo "Built package in $out: $filename"
