#!/usr/bin/env bash
# Fuzzes every libFuzzer target (or the ones named) for a fixed time each.
#
#   cmake --preset fuzz && cmake --build --preset fuzz
#   ctest --test-dir build/fuzz -L fuzz      # writes the seeds, replays them
#   tools/fuzz.sh [-d BUILD_DIR] [-t SECONDS] [TARGET...]
#
# BUILD_DIR defaults to build/fuzz, SECONDS to 60. TARGET is a name such as
# frame_decoder. Each target starts from its seeds and from the inputs earlier
# runs found, kept in BUILD_DIR/fuzz/corpus/<target>/; crashing inputs are
# written to BUILD_DIR/fuzz/artifacts/. Exits 1 if any target failed. Needs
# a Clang build: the GCC replay driver cannot fuzz.
set -euo pipefail

usage() {
    sed -n '2,13s/^# \{0,1\}//p' "$0"
}

build_dir=build/fuzz
seconds=60
while [[ $# -gt 0 ]]; do
    case "$1" in
        -d)
            build_dir="$2"
            shift 2
            ;;
        -t)
            seconds="$2"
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
if [[ ! "$seconds" =~ ^[1-9][0-9]*$ ]]; then
    echo "fuzz.sh: -t needs a positive number of seconds, got '$seconds'" >&2
    exit 2
fi

cd "$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"
bin_dir="$build_dir/fuzz"
if [[ $# -gt 0 ]]; then
    targets=("$@")
else
    targets=()
    for exe in "$bin_dir"/rivet_fuzz_*; do
        name="${exe##*/rivet_fuzz_}"
        [[ -x "$exe" && "$name" != seeds ]] && targets+=("$name")
    done
fi
if [[ ${#targets[@]} -eq 0 ]]; then
    echo "fuzz.sh: no fuzz targets in $bin_dir; build the fuzz preset first" >&2
    exit 2
fi

status=0
for target in "${targets[@]}"; do
    exe="$bin_dir/rivet_fuzz_$target"
    seeds="$bin_dir/seeds/$target"
    corpus="$bin_dir/corpus/$target"
    if [[ ! -x "$exe" ]]; then
        echo "fuzz.sh: no target $target ($exe)" >&2
        exit 2
    fi
    if ! grep -qa libFuzzer "$exe"; then
        echo "fuzz.sh: $exe is a corpus-replay build, not libFuzzer; use the fuzz preset" >&2
        exit 2
    fi
    if [[ ! -d "$seeds" ]]; then
        echo "fuzz.sh: no seeds in $seeds; run ctest --test-dir $build_dir -L fuzz first" >&2
        exit 2
    fi
    mkdir -p "$corpus" "$bin_dir/artifacts"
    echo "fuzz.sh: $target for ${seconds}s"
    # New inputs go to the first corpus directory; the seeds stay untouched.
    if ! "$exe" -max_total_time="$seconds" -timeout=10 -rss_limit_mb=2048 -print_final_stats=1 \
        -artifact_prefix="$bin_dir/artifacts/$target-" "$corpus" "$seeds"; then
        echo "fuzz.sh: $target FAILED; reproducer in $bin_dir/artifacts/" >&2
        status=1
    fi
done
exit "$status"
