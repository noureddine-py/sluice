# Dependencies

Rivet keeps its dependency set small: each entry below has a concrete
consumer, and nothing is reimplemented that a maintained library does better
(TLS, general-purpose async I/O, testing). Versions are pinned and verified
against the upstream release before use.

| Dependency | Version | Purpose | Licence | Obtained | Affects |
| --- | --- | --- | --- | --- | --- |
| Asio (standalone) | 1.38.2 | Sockets, timers, strands, thread pool, C++20 coroutines | Boost Software License 1.0 | FetchContent, `https://github.com/chriskohlhoff/asio/archive/refs/tags/asio-1-38-2.tar.gz`, SHA-256 `9f2648fa…f1db` | Server and SDK runtime (private; never in public headers) |
| OpenSSL | 3.0.x (system) | TLS 1.2/1.3 for client and server through `asio::ssl` (`src/security/tls.cpp`); SHA-256 (`EVP_Digest`) and `CRYPTO_memcmp` for credential digests and `RAND_bytes` for tokens (`src/security/token.cpp`); X509/EVP_PKEY APIs to generate certificates in tests; SHA-256 of backup files (`rivet_operations`, via EVP) | Apache-2.0 | `find_package(OpenSSL 3.0 REQUIRED)` in `src/security/CMakeLists.txt`, from the distribution (`libssl-dev`) | Server and SDK runtime (`rivet_security`); `rivet-admin` |
| zstd | 1.5.7 | Batch compression (producers compress, readers decompress; the server validates by decompressing once) | BSD-3-Clause (dual-licensed BSD/GPLv2; used under BSD) | FetchContent, `https://github.com/facebook/zstd/releases/download/v1.5.7/zstd-1.5.7.tar.gz`, SHA-256 `eb33e51f…6fa3` (matches upstream's published `.sha256`) | Server and SDK runtime (static, private) |
| GoogleTest / GoogleMock | 1.17.0 | Unit, integration and concurrency tests | BSD-3-Clause | FetchContent, `https://github.com/google/googletest/archive/refs/tags/v1.17.0.tar.gz`, SHA-256 `65fab701…b27c` | Tests only |

Development tools (not linked): clang-format and clang-tidy 18.1.8, gcovr 8.8,
cloc 2.12, CMake ≥ 3.28, Ninja. CI installs them at the exact versions in
`.github/workflows/ci.yml`.

## Why these, and not something smaller

* **Asio** provides the execution model the server relies on (strands for
  per-partition serialisation, a bounded thread pool for blocking disk work,
  cancellable timers, coroutine integration). Writing an event loop, timer
  wheel and cancellation plumbing locally would be a large, error-prone
  subsystem with no product benefit. The standalone distribution avoids
  pulling Boost. It is header-only, so it adds no shared library to deploy.
* **OpenSSL** is already present on every supported Linux and is the TLS
  implementation operators expect to patch through their distribution.
  Rivet never implements cryptographic primitives itself.
* **GoogleTest** is the de facto C++ test framework; GoogleMock is used only at
  genuine seams.
* **zstd** gives a good ratio at high speed for event payloads; a compression
  codec is exactly the kind of component Rivet must not reimplement. Only the
  static library is built (no programs, legacy formats or threading).

CRC-32C is implemented locally (`src/base/crc32c.cpp`, about 60 lines with
RFC 3720 test vectors) because the algorithm is small, fully specified, and a
dependency would add more build surface than code.

## Portability and upgrades

* Upgrading a FetchContent dependency means changing the URL and SHA-256 in
  `cmake/RivetDependencies.cmake` together, running the full CI matrix, and
  updating this table. Asio occasionally removes deprecated APIs between minor
  versions; the build defines `ASIO_NO_DEPRECATED` so such uses fail at
  compile time rather than at the next upgrade.
* OpenSSL is used through its 3.0 API only; the build requires `>= 3.0`.
* Offline builds point `FETCHCONTENT_SOURCE_DIR_ASIO` and
  `FETCHCONTENT_SOURCE_DIR_GOOGLETEST` at unpacked copies of the pinned
  archives.
