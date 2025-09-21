#!/usr/bin/env bash
# Reports line, function and branch coverage of first-party runtime code
# (include/, src/, apps/) from a coverage build whose tests have run:
#
#   cmake --preset coverage && cmake --build --preset coverage
#   ctest --preset coverage
#   tools/coverage.sh [BUILD_DIR] [OUT_DIR]
#
# BUILD_DIR defaults to build/coverage, OUT_DIR to BUILD_DIR/report. Writes
# coverage.txt, an HTML report (index.html), Cobertura XML and a JSON summary,
# and prints the text table. Tests, test support, fuzz and bench code are not
# part of the figure. There is no threshold: the numbers are reported, not
# gated. Requires gcovr ($GCOVR, default gcovr; CI pins gcovr==8.8) and the
# gcov matching the compiler that built the tree.
set -euo pipefail

case "${1:-}" in
    -h | --help)
        sed -n '2,15s/^# \{0,1\}//p' "$0"
        exit 0
        ;;
esac

root="$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"
cd "$root"
build_dir="${1:-build/coverage}"
out_dir="${2:-$build_dir/report}"
gcovr="${GCOVR:-gcovr}"

if ! command -v "$gcovr" >/dev/null 2>&1; then
    echo "coverage.sh: $gcovr not found (pip install gcovr==8.8)" >&2
    exit 2
fi
if ! find "$build_dir" -name '*.gcda' -print -quit 2>/dev/null | grep -q .; then
    echo "coverage.sh: no .gcda files under $build_dir; build the coverage preset and run its tests" >&2
    exit 2
fi

mkdir -p "$out_dir"
"$gcovr" --root . --object-directory "$build_dir" \
    --filter 'include/' --filter 'src/' --filter 'apps/' \
    --txt "$out_dir/coverage.txt" \
    --html-details "$out_dir/index.html" \
    --cobertura "$out_dir/coverage.xml" \
    --json-summary-pretty --json-summary "$out_dir/summary.json" \
    --print-summary
cat "$out_dir/coverage.txt"
echo "coverage.sh: report in $out_dir ($("$gcovr" --version | head -n 1))"
