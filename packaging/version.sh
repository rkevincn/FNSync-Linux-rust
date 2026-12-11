#!/usr/bin/env bash
# Read the application package version, while retaining explicit build overrides.
fnsync_package_version() {
    if [[ -n "${UPSTREAM_VERSION:-}" ]]; then
        printf '%s\n' "$UPSTREAM_VERSION"
        return
    fi
    local package_version
    package_version=$(awk '
        /^\[package\]$/ { package = 1; next }
        /^\[/ { package = 0 }
        package && /^version[[:space:]]*=/ {
            value = $0
            sub(/^[^=]*=[[:space:]]*"/, "", value)
            sub(/".*/, "", value)
            print value
            exit
        }
    ' "$1/app/Cargo.toml") || return
    if [[ -z "$package_version" ]]; then
        printf '%s\n' 'Cannot read application version from Cargo.toml' >&2
        return 1
    fi
    printf '%s\n' "$package_version"
}
