#!/usr/bin/env bash
set -euo pipefail

# Use the graph a consumer builds, excluding dev-dependencies and their features.
hash_packages() {
    cargo tree -p clickhouse -e normal --prefix none --format '{p} {f}' "$@" |
        awk '$1 == "twox-hash" { print $1, $3 }' | sort -u
}

packages=$(hash_packages)
if [[ $packages != 'twox-hash xxhash32' ]]; then
    echo "Expected only twox-hash xxhash32 with LZ4, got: $packages" >&2
    exit 1
fi

packages=$(hash_packages --no-default-features)
if [[ -n $packages ]]; then
    echo "Unexpected hash dependency without LZ4: $packages" >&2
    exit 1
fi
