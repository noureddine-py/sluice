# Fuzzing

`fuzz/` holds one libFuzzer target per untrusted-input decoder. Every target
checks properties of what the decoder accepts, not only that it survives the
input; a violated property aborts through `RIVET_ASSERT`, which libFuzzer
reports as a crash.

| Target | Input | Properties |
| --- | --- | --- |
| `frame_decoder` | byte 0 seeds chunk sizes, byte 1 picks the payload limit, rest is a byte stream | no frame or buffered payload exceeds the limit; a chunk without a frame is used up; re-encoded frames equal the bytes consumed; an error consumes nothing and poisons the decoder for good |
| `record_batch` | a batch | staged decoders agree with `validate_batch`; iteration yields `record_count` contiguous records within limits; `BatchBuilder` rebuilds the batch byte for byte; rebasing keeps it valid |
| `metadata_entry` | a metadata-log entry | canonical re-encoding; applying to an empty and a populated state never crashes, a rejected entry changes nothing, the result survives a snapshot round trip |
| `snapshot` | a catalog snapshot | decode, re-encode, decode gives the same state and applied offset; encoding is canonical |
| `offset_index` | u64 base offset, u32 segment size, interval selector, then an index file | entries ordered and inside the segment; `floor()` finds each entry; re-encoding preserves the entries |
| `inspect_fields` | byte 0 picks segment header, index, checkpoint, repair intent or snapshot header; rest is the file | `rivet-admin inspect`'s field readers never read past the input (a stop lies inside it, counts fit, listings stay within their limit); whenever the authoritative decoder accepts the file they read all of it, their checksums match and every field equals the decoder's; escaping stays bounded |

## Building

```sh
cmake --preset fuzz && cmake --build --preset fuzz       # Clang 18: libFuzzer, ASan, UBSan
ctest --test-dir build/fuzz -L fuzz                       # write the seeds and replay them
```

With Clang the targets link libFuzzer, and the libraries they exercise are
compiled with `-fsanitize=fuzzer-no-link` so coverage feedback comes from the
code under test. With any other compiler each target links a replay driver
(`fuzz/replay_main.cpp`) that accepts the same command line and runs every
input once, so GCC can replay the corpus too:

```sh
cmake --preset dev -B build/fuzz-replay -DRIVET_BUILD_FUZZERS=ON
cmake --build build/fuzz-replay && ctest --test-dir build/fuzz-replay -L fuzz
```

## Seeds and regressions

No corpus is checked in. `rivet_fuzz_seeds` (`fuzz/make_seeds.cpp`) writes
33 small seeds (10–1454 bytes) into `<build>/fuzz/seeds/<target>/` with the
real encoders, so the seeds follow the formats: valid inputs of every kind,
plus a few deliberately broken ones (bad magic, a reserved flag, a truncated
frame, a payload over the limit). The CTest fixture `fuzz_seed_corpus`
runs it before the replay tests `fuzz_<target>_corpus`.

A crash found by fuzzing becomes a regression input:

```sh
build/fuzz/fuzz/rivet_fuzz_<target> <artifact>                     # reproduce
build/fuzz/fuzz/rivet_fuzz_<target> -minimize_crash=1 -runs=100000 <artifact>
mkdir -p fuzz/regressions/<target> && cp <minimised> fuzz/regressions/<target>/<what-it-tests>
```

Re-run `cmake` after adding the first file for a target; from then on its
replay test runs the regression inputs as well. Keep them minimised and few.

## Running

```sh
tools/fuzz.sh -t 60                      # every target, 60 s each
tools/fuzz.sh -t 600 frame_decoder       # one target
```

Each target starts from its seeds plus what earlier runs found
(`build/fuzz/fuzz/corpus/<target>/`, kept between runs); crashing inputs go to
`build/fuzz/fuzz/artifacts/`. The script exits 1 if any target failed and
refuses a replay build. On kernels with large mmap randomisation the
sanitizer runtimes may need `sudo sysctl vm.mmap_rnd_bits=28` (see
[building.md](building.md#sanitizers)).

CI runs every target for 60 s (`fuzz smoke` in `ci.yml`) and for 600 s
nightly (`nightly.yml`), uploading crash artifacts on failure and the grown
corpus from the nightly run.
