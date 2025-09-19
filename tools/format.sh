#!/usr/bin/env bash
# Formats or checks first-party C++ with the repository's .clang-format.
#
#   tools/format.sh           rewrite files in place
#   tools/format.sh --check   report unformatted files; exit 1 if there are any
#
# Only files tracked by git are touched, and never vendored or generated ones.
# Requires clang-format 18.1.x ($CLANG_FORMAT, default clang-format on PATH):
# other major versions lay out the same input differently. CI installs
# clang-format==18.1.8 from PyPI.
set -euo pipefail

usage() {
    sed -n '2,10s/^# \{0,1\}//p' "$0"
}

mode=fix
case "${1:-}" in
    "") ;;
    --check) mode=check ;;
    --fix) mode=fix ;;
    -h | --help)
        usage
        exit 0
        ;;
    *)
        usage >&2
        exit 2
        ;;
esac

clang_format="${CLANG_FORMAT:-clang-format}"
if ! command -v "$clang_format" >/dev/null 2>&1; then
    echo "format.sh: $clang_format not found (pip install clang-format==18.1.8)" >&2
    exit 2
fi
version_line="$("$clang_format" --version)"
if [[ ! "$version_line" =~ version\ 18\.1\.[0-9]+ ]]; then
    echo "format.sh: need clang-format 18.1.x, found: $version_line" >&2
    exit 2
fi

cd "$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"

files=()
while IFS= read -r -d '' file; do
    files+=("$file")
done < <(git ls-files -z -- \
    '*.cpp' '*.cc' '*.cxx' '*.hpp' '*.hh' '*.hxx' '*.h' '*.ipp' '*.inl' \
    ':(exclude)third_party/**' ':(exclude)vendor/**' ':(exclude)external/**' \
    ':(exclude,glob)**/generated/**')

if [[ ${#files[@]} -eq 0 ]]; then
    echo "format.sh: no tracked C++ files" >&2
    exit 2
fi

if [[ "$mode" == check ]]; then
    unformatted=()
    for file in "${files[@]}"; do
        if ! "$clang_format" --dry-run --Werror "$file" >/dev/null 2>&1; then
            unformatted+=("$file")
        fi
    done
    if [[ ${#unformatted[@]} -gt 0 ]]; then
        echo "format.sh: ${#unformatted[@]} of ${#files[@]} files need formatting (run tools/format.sh):" >&2
        printf '  %s\n' "${unformatted[@]}" >&2
        # Show the first differences so a CI log is actionable on its own.
        "$clang_format" --dry-run "${unformatted[@]}" 2>&1 | head -n 60 >&2 || true
        exit 1
    fi
    echo "format.sh: ${#files[@]} files formatted correctly ($version_line)"
else
    "$clang_format" -i "${files[@]}"
    echo "format.sh: formatted ${#files[@]} files ($version_line)"
fi
