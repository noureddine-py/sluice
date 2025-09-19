#!/usr/bin/env bash
# Runs clang-tidy (.clang-tidy profile) on first-party translation units.
#
#   tools/tidy.sh [-p BUILD_DIR] [-j JOBS] [FILE...]
#
# BUILD_DIR (default build/dev) must hold the compile_commands.json of a
# configured tree; every preset exports one. Without FILE arguments every
# src/ and apps/ translation unit in that database is checked; headers under
# include/rivet/ and src/ are checked through them (HeaderFilterRegex).
# Exits 1 if clang-tidy reports any finding, so it can gate CI.
#
# Requires clang-tidy 18.x ($CLANG_TIDY, default clang-tidy on PATH). A GCC
# build tree works: warning flags clang does not know are ignored.
set -euo pipefail

usage() {
    sed -n '2,14s/^# \{0,1\}//p' "$0"
}

build_dir=build/dev
jobs="$(nproc 2>/dev/null || echo 2)"
while [[ $# -gt 0 ]]; do
    case "$1" in
        -p)
            build_dir="$2"
            shift 2
            ;;
        -j)
            jobs="$2"
            shift 2
            ;;
        -h | --help)
            usage
            exit 0
            ;;
        -*)
            usage >&2
            exit 2
            ;;
        *) break ;;
    esac
done

clang_tidy="${CLANG_TIDY:-clang-tidy}"
if ! command -v "$clang_tidy" >/dev/null 2>&1; then
    echo "tidy.sh: $clang_tidy not found (pip install clang-tidy==18.1.8)" >&2
    exit 2
fi
version_line="$("$clang_tidy" --version | grep -m1 -o 'version [0-9.]*' || true)"
if [[ ! "$version_line" =~ ^version\ 18\. ]]; then
    echo "tidy.sh: need clang-tidy 18.x, found: ${version_line:-unknown}" >&2
    exit 2
fi

root="$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"
cd "$root"
build_dir="$(cd "$build_dir" 2>/dev/null && pwd)" || {
    echo "tidy.sh: build directory not found; configure a preset first (cmake --preset dev)" >&2
    exit 2
}
database="$build_dir/compile_commands.json"
if [[ ! -f "$database" ]]; then
    echo "tidy.sh: $database missing; configure the build first" >&2
    exit 2
fi

files=()
if [[ $# -gt 0 ]]; then
    files=("$@")
else
    while IFS= read -r file; do
        files+=("$file")
    done < <(python3 - "$database" "$root" <<'EOF'
import json, os, sys
database, root = sys.argv[1], os.path.realpath(sys.argv[2])
units = set()
for entry in json.load(open(database, encoding="utf-8")):
    path = os.path.realpath(os.path.join(entry["directory"], entry["file"]))
    rel = os.path.relpath(path, root)
    if rel.split(os.sep)[0] in {"src", "apps"}:
        units.add(rel)
print("\n".join(sorted(units)))
EOF
)
fi
if [[ ${#files[@]} -eq 0 ]]; then
    echo "tidy.sh: no first-party translation units in $database" >&2
    exit 2
fi

logs="$(mktemp -d)"
trap 'rm -rf "$logs"' EXIT

# One clang-tidy per file, each writing its own log so parallel output does
# not interleave. Findings are promoted to errors so the exit status counts
# them.
status=0
# shellcheck disable=SC2016 # the inner sh expands $0..$3, not this shell
printf '%s\0' "${files[@]}" | xargs -0 -P "$jobs" -I{} sh -c '
    log="$1/$(printf %s "$3" | tr / _).log"
    if ! "$0" -p "$2" --quiet --warnings-as-errors="*" \
            --extra-arg=-Wno-unknown-warning-option "$3" >"$log" 2>&1; then
        echo "$3" >>"$1/failed"
    fi' "$clang_tidy" "$logs" "$build_dir" {} || status=$?

# Drop clang-tidy's per-file "N warnings generated." chatter.
cat "$logs"/*.log 2>/dev/null | grep -v -E '^[0-9]+ (warning|error)s? (and [0-9]+ (warning|error)s? )?(generated|treated as errors)\.$' || true

if [[ -s "$logs/failed" ]]; then
    count="$(wc -l <"$logs/failed")"
    echo "tidy.sh: findings in $count of ${#files[@]} translation units ($version_line):" >&2
    sort "$logs/failed" | sed 's/^/  /' >&2
    # A finding in a header repeats for every unit that includes it.
    echo "tidy.sh: distinct findings:" >&2
    cat "$logs"/*.log | grep -E '^[^ ]+:[0-9]+:[0-9]+: (warning|error): ' | sed "s|^$root/||" |
        sort -u | sed 's/^/  /' >&2
    exit 1
fi
if [[ $status -ne 0 ]]; then
    echo "tidy.sh: clang-tidy could not be run (xargs status $status)" >&2
    exit 2
fi
echo "tidy.sh: no findings in ${#files[@]} translation unit(s) ($version_line)"
