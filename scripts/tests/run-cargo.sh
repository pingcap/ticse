#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/../.."

tmpdir=$(mktemp -d)
capture_file="$tmpdir/cargo.args"
trap 'rm -rf "$tmpdir"' EXIT

cat > "$tmpdir/cargo" <<'EOF'
#!/usr/bin/env bash
printf '%s\n' "$@" > "$CAPTURE_FILE"
EOF
chmod +x "$tmpdir/cargo"

run_wrapper() {
    local package_list="${1-}"
    local features="${2-}"

    : > "$capture_file"
    if [[ -n "$package_list" ]]; then
        export X_PACKAGE="$package_list"
    else
        unset X_PACKAGE
    fi

    if [[ -n "$features" ]]; then
        export X_CARGO_FEATURES="$features"
    else
        unset X_CARGO_FEATURES
    fi

    PATH="$tmpdir:$PATH" \
    CAPTURE_FILE="$capture_file" \
    X_CARGO_CMD=build \
    bash scripts/run-cargo.sh >/dev/null 2>&1

    cat "$capture_file"
}

assert_args() {
    local expected="$1"
    shift

    local actual
    actual=$(run_wrapper "$@")

    if [[ "$actual" != "$expected" ]]; then
        printf 'expected:\n%s\nactual:\n%s\n' "$expected" "$actual" >&2
        exit 1
    fi
}

assert_args $'build\n--no-default-features\n--package=tikv\n--features=default'
assert_args $'build\n--no-default-features\n--package=tikv-server\n--package=cse-ctl\n--features=default' 'tikv-server cse-ctl'
assert_args $'build\n--no-default-features\n--package=tikv\n--features=cloud-aws,cloud-gcp' '' 'cloud-aws,cloud-gcp'

printf 'run-cargo.sh package and feature forwarding checks passed\n'
