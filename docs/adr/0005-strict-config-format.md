# ADR 0005: A small strict configuration format with a single schema

Status: accepted (2026-11-15)

## Context

`rivetd` needs a configuration file. TOML or YAML would bring a parser
dependency and a far larger grammar than the settings need; every accepted
input is attack surface for an untrusted-input boundary that should be
fuzzed.

## Decision

Use `[section]` headers and `key = value` lines with optional quoting and
comments, parsed strictly (`src/config/config_file.cpp`, about 150 lines).
Declare every option once in a schema table with type, default, range and
description. Unknown keys are errors.

## Consequences

* The parser is small enough to review and fuzz completely.
* Typos fail at startup instead of being ignored.
* The configuration reference is generated from the schema, and a test fails
  when the checked-in reference drifts.
* No nesting, arrays or includes. If a future option needs structure (for
  example ACL rules), it lives in its own file with its own format.
