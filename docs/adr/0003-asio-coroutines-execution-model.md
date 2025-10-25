# ADR 0003: Asio with C++20 coroutines as the execution model

Status: accepted (2026-11-15)

## Context

The server multiplexes many connections, long-polling fetches, timers and
blocking disk work. It needs cancellation, bounded concurrency and
predictable lifetimes, without unbounded thread counts.

## Decision

Use standalone Asio 1.38 with `asio::awaitable` coroutines. Network sessions
run on an `io_context` with a small fixed number of threads; blocking work
runs on a separate `asio::thread_pool`. Serialisation uses strands instead of
mutexes where state belongs to one logical actor (a partition writer, a
connection, an HTTP exchange).

## Consequences

* Request handling reads sequentially while remaining asynchronous, which
  keeps error paths and resource release (RAII) visible in the code.
* Coroutine lifetimes need discipline: coroutines hold `shared_ptr` to the
  objects they use, parameters are taken by value, and references into a
  coroutine frame are passed only to operations the frame awaits.
  ThreadSanitizer has already caught one violation (a counter outliving its
  owner), which is why TSan runs in CI.
* `co_spawn` default-constructs results on its exception path, so
  `Result<T>` gained an explicit default state (`internal`, never a value).
* GCC's post-inlining `-Wnull-dereference` reports a false positive inside
  Asio's strand implementation at `-O2`; it is suppressed for Asio-using
  targets only, with the reason recorded in the build.
