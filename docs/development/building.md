# Building and testing

Rivet builds on Linux with GCC 13 or Clang 18, CMake 3.28 or newer, and
Ninja. Every configuration is a CMake preset (`CMakePresets.json`); every
build tree lands in `build/<preset>/`.

## Toolchain

CI uses exactly these tool versions; installing the same ones locally makes
local and CI results comparable:

```sh
python3 -m venv ~/.venvs/rivet && . ~/.venvs/rivet/bin/activate   # or: uv tool install <pkg>==<version>
python3 -m pip install cmake==3.28.3 ninja==1.13.2 clang-format==18.1.8 \
    clang-tidy==18.1.8 gcovr==8.8
```

The compilers come from the system (`g++` 13, `clang++` 18). C++
dependencies (Asio, GoogleTest) are downloaded at configure time from the
URL and SHA-256 pinned in `cmake/RivetDependencies.cmake`. With a slow or no
network, point CMake at unpacked copies once; the cache keeps them:

```sh
cmake --preset dev -DFETCHCONTENT_SOURCE_DIR_ASIO=/path/to/asio-asio-1-38-2 \
                   -DFETCHCONTENT_SOURCE_DIR_GOOGLETEST=/path/to/googletest-1.17.0
```

## Build and test

```sh
cmake --preset dev
cmake --build --preset dev
ctest --preset dev
```

Every preset builds with `-Werror` for first-party targets. The test presets
print the output of failing tests and fail if no tests match. Tests
registered with `rivet_add_gtest` time out after 60 s unless they set
`TIMEOUT`; the presets' 300 s (1800 s for `stress`) applies to tests without
their own timeout.

| Configure/build preset | Build type | Compiler | Instrumentation |
| --- | --- | --- | --- |
| `dev` | Debug | `$CXX` or CMake's default | none |
| `gcc` | Debug | `g++` | none |
| `clang` | Debug | `clang++` | none |
| `release` | RelWithDebInfo (`NDEBUG`) | `$CXX` or default | none |
| `asan` | Debug | `$CXX` or default | ASan + UBSan, UBSan non-recoverable |
| `tsan` | RelWithDebInfo | `$CXX` or default | TSan |
| `coverage` | Debug | `g++` | `--coverage -fprofile-update=atomic` |
| `fuzz` | RelWithDebInfo | `clang++` | ASan + UBSan, libFuzzer targets (`RIVET_BUILD_FUZZERS=ON`); see [fuzzing.md](fuzzing.md) |

| Test preset | Runs |
| --- | --- |
| `dev`, `gcc`, `clang`, `release`, `asan`, `tsan`, `coverage` | every test except label `stress`, in that preset's tree |
| `unit` | label `unit` (dev tree) |
| `integration` | labels `integration`, `recovery`, `e2e` (dev tree) |
| `stress` | label `stress` (release tree) |

Test labels: `unit`; `integration` (an in-process server on a local port);
`recovery` (fault and crash campaigns, [recovery-testing.md](recovery-testing.md));
`operations` (rivet-admin, [../operations/rivet-admin.md](../operations/rivet-admin.md));
`system` (the built `rivetd` and `rivet-admin` as child processes,
[../engineering/acceptance.md](../engineering/acceptance.md)); `bench` (a
half-second run of every `rivet-bench` workload, which checks that the tool
works, not its numbers, plus the histogram tests;
[../benchmarks/methodology.md](../benchmarks/methodology.md)); every preset
above runs all of these;
`stress` (longer seeded campaigns, run nightly); `fuzz` (seed-corpus
replay, present only when `RIVET_BUILD_FUZZERS=ON`).

Selecting tests: `ctest --preset dev -R FaultInjection` (name regex) or
`-L unit` (label). Tests create scratch directories under `$TMPDIR` and
remove them; `RIVET_KEEP_TEST_DIRS=1` keeps them and prints their paths.

## Sanitizers

```sh
cmake --preset asan && cmake --build --preset asan && ctest --preset asan
cmake --preset tsan && cmake --build --preset tsan && ctest --preset tsan
```

ASan and TSan cannot share a build, hence two presets. UBSan findings abort
the test (`-fno-sanitize-recover=undefined`); TSan reports make the test
process exit non-zero. CI also sets `UBSAN_OPTIONS=print_stacktrace=1` and
`TSAN_OPTIONS=second_deadlock_stack=1`, which only add detail to reports.

On kernels that randomise mmap with more bits than the GCC 13 TSan runtime
supports (Ubuntu 24.04's do), TSan binaries abort before `main()` with
`FATAL: ThreadSanitizer: unexpected memory mapping`. The build is affected
too, because GoogleTest discovery runs each test binary. Either lower the
entropy (`sudo sysctl vm.mmap_rnd_bits=28`, as CI does) or, without root,
disable address randomisation for the build and test processes:

```sh
setarch -R cmake --build --preset tsan
setarch -R ctest --preset tsan
```

## Coverage

```sh
cmake --preset coverage && cmake --build --preset coverage && ctest --preset coverage
tools/coverage.sh                          # report in build/coverage/report/
```

`tools/coverage.sh` reports line, function and branch coverage of
first-party runtime code (`include/`, `src/`, `apps/`) only, as text, HTML
(`index.html`), Cobertura XML and a JSON summary. No threshold is enforced.
Code reached only inside death-test children shows as uncovered: those
processes abort, so gcov never writes their counters. Counters accumulate
across test runs; `find build/coverage -name '*.gcda' -delete` before
`ctest` gives a report of a single run.

## Formatting

```sh
tools/format.sh            # rewrite tracked first-party C++ in place
tools/format.sh --check    # list files that differ; exit 1 if any
```

It requires clang-format 18.1.x (`$CLANG_FORMAT` selects the binary).

## Static analysis

```sh
cmake --preset dev                         # any configured tree works
tools/tidy.sh -p build/dev                 # every src/ and apps/ translation unit
tools/tidy.sh -p build/dev src/io/posix_file_system.cpp
```

`tools/tidy.sh` applies `.clang-tidy` to translation units in the tree's
`compile_commands.json` (headers under `include/rivet/` and `src/` are
checked through them), runs files in parallel (`-j N`), and exits 1 if
anything is reported, listing each distinct finding once. It requires
clang-tidy 18 (`$CLANG_TIDY`). With a GCC tree, GCC-only warning flags are
ignored; CI uses the `clang` tree.

## Source and history audit

```sh
python3 tools/audit/rivet_audit.py --cloc /path/to/cloc-2.12.pl \
    --compile-commands build/dev/compile_commands.json
```

See [audit.md](audit.md) for what is counted and how files are classified.

## Continuous integration

`.github/workflows/ci.yml` runs on every push to `main` and every pull
request. Each job is a command from this page:

| Job | Local equivalent |
| --- | --- |
| `format` | `tools/format.sh --check` |
| `gcc`, `clang`, `release`, `asan`, `tsan` | `cmake --preset P && cmake --build --preset P && ctest --preset P` (`release`, `asan` and `tsan` with `CXX=g++`) |
| `clang-tidy` | `cmake --preset clang && tools/tidy.sh -p build/clang` |
| `coverage` | the coverage commands above |
| `source and history audit` | `python3 -m unittest discover -s tools/audit`, then the audit with `--compile-commands build/dev/compile_commands.json` |
| `fuzz smoke` | `cmake --preset fuzz && cmake --build --preset fuzz && ctest --test-dir build/fuzz -L fuzz && tools/fuzz.sh -t 60` |

`.github/workflows/nightly.yml` runs daily and on demand (`workflow_dispatch`,
with the fuzzing time, the stress and SIGKILL seed counts and the soak
duration as inputs):

| Job | Local equivalent |
| --- | --- |
| `fuzz` | as `fuzz smoke`, with `tools/fuzz.sh -t 600` |
| `stress (release)` | `cmake --preset release && cmake --build --preset release && RIVET_STRESS_SEED=<yyyymmdd> RIVET_STRESS_SEEDS=8 ctest --preset stress` |
| `recovery and stress (ASan+UBSan)` | the `asan` build, then `ctest --test-dir build/asan -L 'recovery\|stress'` with the same seed variables |
| `soak (ASan+UBSan)` | the `asan` build, then `RIVET_SIGKILL_SEED=<yyyymmdd>000 RIVET_SIGKILL_SEEDS=40 build/asan/tests/system/rivet_system_test --gtest_filter=SystemTest.AcknowledgedPublishesSurviveSigkillAtSeededPoints`, `ctest --test-dir build/asan -L bench`, and the `rivet-bench` runs listed in the workflow for 120 s each; a benchmark run fails unless `rivetd` exits with 0 after SIGTERM, so a leak or UB report from the server fails it |

Three different claims can be made about a check, and only the evidence for
each establishes it: the check is *configured* (it is in the workflow file);
its command *passed locally* (someone ran it and has the output); it *passed
in CI* (a run on GitHub shows it green for that commit). Reports about Rivet
keep the three apart, and a passing local command is never presented as a CI
result.
