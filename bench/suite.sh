#!/usr/bin/env bash
# Runs the measurements reported in docs/benchmarks/results.md: one
# rivet-bench invocation per line below, each writing NAME.json (raw) and
# NAME.txt (summary) into OUT_DIR. Takes about 20 minutes.
#
#   bench/suite.sh BUILD_DIR OUT_DIR [NAME...]
#
# BUILD_DIR is a build tree with rivet-bench built, normally build/release
# (an optimised build without sanitizers). Naming runs limits the suite to
# them. Every run starts its own rivetd on a new directory under $TMPDIR
# (default /tmp), so that is the storage measured.
set -euo pipefail

if [[ $# -lt 2 ]]; then
  echo "usage: $0 BUILD_DIR OUT_DIR [NAME...]" >&2
  exit 2
fi
bench="$1/bench/rivet-bench"
out="$2"
shift 2
if [[ ! -x "$bench" ]]; then
  echo "suite.sh: $bench is not built" >&2
  exit 2
fi
mkdir -p "$out"

declare -a names=()
declare -A commands=()
add() {
  names+=("$1")
  commands["$1"]="$2"
}

# Publish: payload x batch matrix, per durability; closed loop, one connection.
add publish-fsync "publish --durability fsync"
add publish-os-buffered "publish --durability os-buffered"
# Concurrency: connections and requests in flight per connection.
add publish-c4 "publish --payload-bytes 1000 --batch-records 10 --producers 4"
add publish-c4-f4 "publish --payload-bytes 1000 --batch-records 10 --producers 4 --in-flight 4"
add publish-c16 "publish --payload-bytes 1000 --batch-records 10 --producers 16"
# Open loop at fixed offered rates (batches per second).
add publish-open-500 "publish --payload-bytes 1000 --batch-records 10 --model open --rate 500"
add publish-open-1000 "publish --payload-bytes 1000 --batch-records 10 --model open --rate 1000"
# Fetch from the page cache.
add fetch-c4-p4 "fetch"
add fetch-c1-p1 "fetch --consumers 1 --partitions 1"
# Producer to group consumer through the SDK.
add e2e-fsync-1000 "e2e --rate 1000"
add e2e-fsync-5000 "e2e --rate 5000"
add e2e-os-buffered-5000 "e2e --rate 5000 --durability os-buffered"
# Backpressure, retention under readers.
add slow-consumer "slow-consumer --duration 20"
add retention "retention"
# Recovery after a clean stop and after SIGKILL, with checkpoints at
# rivetd's default and disabled; then a kill with more appended after the
# checkpoint than the checkpoint interval.
add recovery-clean "recovery --log-mib 0,64,256,1024 --stop clean"
add recovery-kill "recovery --log-mib 0,64,256,1024 --stop kill"
add recovery-clean-no-checkpoints "recovery --log-mib 0,64,256,1024 --stop clean --checkpoint-bytes 0"
add recovery-kill-no-checkpoints "recovery --log-mib 0,64,256,1024 --stop kill --checkpoint-bytes 0"
add recovery-kill-16mib-tail "recovery --log-mib 1024 --stop kill --tail-kib 16384"
add recovery-kill-16mib-tail-fsync "recovery --log-mib 1024 --stop kill --tail-kib 16384 --durability fsync"

if [[ $# -gt 0 ]]; then
  for name in "$@"; do
    if [[ -z "${commands[$name]+set}" ]]; then
      echo "suite.sh: no run named $name (have: ${names[*]})" >&2
      exit 2
    fi
  done
  names=("$@")
fi

for name in "${names[@]}"; do
  read -r -a args <<<"${commands[$name]}"
  echo "== $name: rivet-bench ${commands[$name]}"
  "$bench" "${args[@]}" --json "$out/$name.json" | tee "$out/$name.txt"
done
