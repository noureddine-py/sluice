# C++ style guide

Short and enforced. clang-format (`.clang-format`, version 18.1.8) settles
layout; this file covers what a formatter cannot.

## Language and toolchain

* C++20, no compiler extensions. Do not use C++23 library facilities
  (`std::expected`, `std::print`, `std::flat_map`, ...). Supported compilers:
  GCC 13 and Clang 18 on Linux.
* First-party targets call `rivet_set_warnings()`; presets build with
  `-Werror`. A suppression is local (`// NOLINT(check): reason` or a scoped
  pragma) and says why.

## Naming

* Types and enumerators of scoped enums: `PascalCase` types, `snake_case`
  enumerators (`ErrorCode::offset_out_of_range`).
* Functions, variables, namespaces, files: `snake_case`.
* Data members end in `_`. Constants are `kPascalCase`.
* Domain words are used exactly: topic, partition, offset, batch, segment,
  high watermark (HWM), log start offset, consumer group, generation, member,
  committed position. A committed position is always the *next offset to read*.

## Errors

* Subsystem boundaries return `Result<T>` or `Status`
  (`include/rivet/error.hpp`). Propagate with `RIVET_TRY` and
  `RIVET_ASSIGN_OR_RETURN` (`src/base/try.hpp`); build errors with
  `make_error(code, "format {}", args)`.
* Exceptions are not used for control flow. They may escape only for
  programming errors (`BadResultAccess`) and allocation failure. Nothing may
  throw out of a thread entry point, a coroutine spawned with a detached
  completion, or a destructor.
* `RIVET_ASSERT` guards invariants whose violation would compromise memory
  safety or durability; it aborts. `RIVET_DCHECK` is for expensive checks in
  debug builds.

## Ownership and lifetime

* RAII for every resource. No raw owning pointers, no `new`/`delete`.
* `std::unique_ptr` for exclusive ownership. `std::shared_ptr` only where
  shared lifetime is the design (for example, readers pinning a segment that
  retention may remove); document why at the declaration.
* Non-owning views (`std::span`, `std::string_view`, `ByteSpan`) never outlive
  the buffer they view. Functions returning a view say what it aliases.
* Values over handles: small domain types are copyable structs.

## Integers, bytes and time

* Lengths, offsets and counts read from disk or the network are untrusted.
  Check them with `checked_add`/`checked_mul`/`checked_cast` before
  allocating, indexing or seeking.
* Encode and decode with `ByteWriter`/`ByteReader`. Never `memcpy` a struct or
  `reinterpret_cast` bytes into a native type.
* Elapsed time, deadlines and leases use `SteadyClock` via `Clock`. Wall-clock
  milliseconds are only for record timestamps and time-based retention.

## Concurrency

* Every stateful component documents which executor or mutex owns it.
* Scoped locks only (`std::scoped_lock`, `std::unique_lock`). When a component
  holds more than one mutex, the header documents the order.
* No detached threads. Threads are owned by an object that stops and joins them
  in its destructor or `stop()`.
* No lock-free structures without a profile showing the need.

## Headers and files

* `#pragma once`. Include what you use. Public headers live in
  `include/rivet/` and must not include Asio, OpenSSL or internal headers.
* One cohesive responsibility per translation unit. No `utils` grab-bags.
* Comments explain invariants, ownership and non-obvious decisions; they do
  not restate the code.
