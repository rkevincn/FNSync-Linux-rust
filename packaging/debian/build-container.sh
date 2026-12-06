#!/usr/bin/env bash
# Build portable Ubuntu 22.04+ / Debian 12+ deb packages inside an ubuntu:22.04
# container so the resulting binary stays within the GLIBC 2.35 symbol baseline.
#
# Usage:
#   ./packaging/debian/build-container.sh [out_dir]
#   ARCH=arm64 ./packaging/debian/build-container.sh [out_dir]
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
out=${1:-"$root/.work/fusion/dist"}
mkdir -p "$out"
out=$(realpath "$out")

arch=${ARCH:-amd64}
case "$arch" in
    amd64) platform="linux/amd64" ;;
    arm64) platform="linux/arm64" ;;
    *) echo "Unsupported ARCH: $arch (expected amd64 or arm64)" >&2; exit 1 ;;
esac

runtime=$(command -v docker || command -v podman || true)
if [[ -z "$runtime" ]]; then
    echo "Neither docker nor podman found in PATH. Install Docker/Podman to build with glibc <= 2.35 baseline." >&2
    exit 1
fi

image=${FNSYNC_BUILD_IMAGE:-ubuntu:22.04}
cache_root=${FNSYNC_BUILD_CACHE:-"$HOME/.cache/fnsync-build/$arch"}
mkdir -p "$cache_root/cargo" "$cache_root/rustup" "$cache_root/target"

"$runtime" run --rm --platform "$platform" \
    -v "$root:/src:ro" \
    -v "$out:/out" \
    -v "$cache_root/cargo:/opt/cargo" \
    -v "$cache_root/rustup:/opt/rustup" \
    -v "$cache_root/target:/opt/target" \
    -e CARGO_HOME=/opt/cargo \
    -e RUSTUP_HOME=/opt/rustup \
    -e CARGO_TARGET_DIR=/opt/target \
    -e ARCH="$arch" \
    -e MAX_GLIBC=2.35 \
    -e REVISION="${REVISION:-$(date +%Y%m%d)}" \
    "$image" bash -euo pipefail -c '
        export DEBIAN_FRONTEND=noninteractive
        apt-get update -qq
        apt-get install -y -qq --no-install-recommends \
            build-essential pkg-config curl ca-certificates git dpkg-dev binutils xz-utils \
            libx11-dev libxcb1-dev libxcursor-dev libxi-dev libxrandr-dev libxkbcommon-dev \
            libwayland-dev libgl1-mesa-dev libegl1-mesa-dev libglib2.0-dev fuse3
        if [[ ! -x /opt/cargo/bin/cargo ]]; then
            curl -sSf https://sh.rustup.rs | sh -s -- -y --default-toolchain stable --profile minimal --no-modify-path
        fi
        export PATH="/opt/cargo/bin:$PATH"
        mkdir -p /tmp/work
        cp -a /src/app /src/packaging /tmp/work/
        SOURCE_DATE_EPOCH=$(git -C /src log -1 --format=%ct 2>/dev/null || date +%s)
        export SOURCE_DATE_EPOCH
        /tmp/work/packaging/debian/build.sh /out
        chown -R '"$(id -u):$(id -g)"' /out
    '
