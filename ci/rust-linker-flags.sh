#!/usr/bin/env bash
# Detect the fastest available Linux linker for Rust builds and print the
# corresponding RUSTFLAGS fragment on stdout (empty on non-Linux or when only
# the default system linker is available).
#
# Optional $1: directory whose rust-toolchain.toml should be used when probing
# rustc's bundled rust-lld (defaults to current working directory).
#
# Preference order on Linux (native host builds):
#   1. mold                     (if installed and works with rustc for bin + cdylib)
#   2. rustc's bundled rust-lld (-C linker-features=+lld, always present on our
#                                pinned nightly toolchain, cuts link RAM 50-70%
#                                and link time 3-10x vs GNU ld with no apt deps)
#   3. system lld               (cc -fuse-ld=lld, if installed)
#   4. default linker           (empty stdout)
#
# Note: probes the host target only (not cross-compilation targets).
set -eu

if [ "$(uname -s)" != "Linux" ]; then
    exit 0
fi

PROBE_DIR="${1:-.}"

probe_rustc() {
    local flags="$1"
    local tmp_dir
    tmp_dir="$(cd "$(mktemp -d)" && pwd)"
    # shellcheck disable=SC2086
    if (cd "$PROBE_DIR" && printf 'fn main(){}\n' | rustc $flags - -o "$tmp_dir/bin" >/dev/null 2>&1) \
        && (cd "$PROBE_DIR" && printf 'pub fn f(){}\n' | rustc --crate-type cdylib $flags - -o "$tmp_dir/libprobe.so" >/dev/null 2>&1); then
        rm -rf "$tmp_dir"
        return 0
    fi
    rm -rf "$tmp_dir"
    return 1
}

if command -v rustc >/dev/null 2>&1; then
    # Disable rustc's default rust-lld explicitly when probing mold so cc never
    # receives conflicting -fuse-ld=lld and -fuse-ld=mold flags.
    if probe_rustc "-C linker-features=-lld -C link-arg=-fuse-ld=mold"; then
        printf '%s\n' "-C linker-features=-lld -C link-arg=-fuse-ld=mold"
        exit 0
    fi

    if probe_rustc "-C linker-features=+lld"; then
        printf '%s\n' "-C linker-features=+lld"
        exit 0
    fi
fi

if printf 'int main(void){return 0;}\n' | cc -fuse-ld=lld -x c - -o /dev/null >/dev/null 2>&1 \
    && printf 'int f(void){return 0;}\n' | cc -shared -fPIC -fuse-ld=lld -x c - -o /dev/null >/dev/null 2>&1; then
    printf '%s\n' "-C link-arg=-fuse-ld=lld"
fi
