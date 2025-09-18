# Source and history audit

`tools/audit/rivet_audit.py` measures the checkout it runs in: how many lines
of first-party runtime C++ exist, how the rest of the tree is classified, and
what the commit history reachable from `HEAD` contains. It is the source for
any source-size or commit-count figure quoted about Rivet.

```sh
python3 tools/audit/rivet_audit.py --cloc /path/to/cloc-2.12.pl
python3 tools/audit/rivet_audit.py --json > audit.json        # structured output
python3 tools/audit/rivet_audit.py --list-files                # category of every file
python3 tools/audit/rivet_audit.py --compile-commands build/dev/compile_commands.json
python3 tools/audit/rivet_audit.py --base <rev>                # also count <rev>..HEAD
```

Requirements: Python 3.10 or newer (standard library only), git, and cloc.
The cloc executable comes from `--cloc`, else `$CLOC`, else `cloc` on `PATH`;
a non-executable `*.pl` is run with `perl`. Exit status is 2 when git or cloc
cannot be run.

## Counter

Lines are counted by [cloc](https://github.com/AlDanial/cloc), never by a
local comment-stripping parser. The report records the cloc version and the
options used. Figures quoted for Rivet use cloc 2.12, the version CI
downloads:

```sh
curl -fsSLo cloc-2.12.pl https://github.com/AlDanial/cloc/releases/download/v2.12/cloc-2.12.pl
echo "621592d34f835ef178115a1643f15ebc8e73ec1d47b5484c46376fc15b78f03e  cloc-2.12.pl" | sha256sum -c
```

The tool runs cloc once, over the explicit file list, with
`--by-file --json --quiet --list-file=<files> --ignored=<report>`, then adds
up cloc's per-file results by category. Files cloc does not count (unknown
language, or byte-identical to another file: cloc counts duplicates once) are
listed with cloc's reason, so nothing disappears silently.

## Scope

Only files tracked by git (`git ls-files`) are considered; untracked and
ignored files, including every build tree, are never counted. The working
tree content of those files is what cloc reads, so the report says whether
tracked files have uncommitted changes. Symlinks and tracked paths deleted
from the working tree are skipped and listed.

## Classification

Every tracked file gets exactly one category: the first rule in this table
that matches it. The same table is printed at the top of every report and is
defined once, in `RULES` in the script.

| # | Category | Matches |
| --- | --- | --- |
| 1 | excluded: vendored | top-level `third_party/`, `vendor/`, `external/` |
| 2 | excluded: generated | a `generated` directory, `*.pb.h`, `*.pb.cc`, `*.generated.*` |
| 3 | excluded: build output | top-level `build/`, `out/`, `cmake-build-*/`; any `_deps/` |
| 4 | build config | `CMakeLists.txt`, `*.cmake`, `CMake*Presets.json` |
| 5 | docs | `*.md`, `*.rst`; top-level `LICENSE*`, `NOTICE*` |
| 6 | **runtime** | `include/`, `src/`, `apps/` with a C++ suffix |
| 7 | runtime, non-C++ | other files under `include/`, `src/`, `apps/` |
| 8 | test support | `tests/support/` |
| 9 | tests | `tests/` |
| 10 | fuzz | `fuzz/` (harnesses and corpora) |
| 11 | bench | `bench/` |
| 12 | examples | `examples/` |
| 13 | tools | `tools/` |
| 14 | docs | `docs/` |
| 15 | build config | `cmake/`, `.github/`, top-level dotfiles |
| 16 | other | anything else |

C++ suffixes are `.cpp .cc .cxx .hpp .hh .hxx .h .ipp .inl`.

Only category 6 counts toward the 30,000-line runtime target, and only the
lines cloc attributes to `C++` or `C/C++ Header`: cloc's `code` column, so
comments and blank lines are never included. Every other category is counted
and reported separately so the total scale of the repository stays visible;
`excluded:` categories are listed with file counts but not counted.

With `--compile-commands`, runtime translation units (`.cpp .cc .cxx`) that
the given build does not compile move to `excluded: runtime unit not built`
and are listed by name. Use a build that enables every product target (the
`dev` preset does). Headers cannot be checked this way; an unreferenced header
under a runtime root is still counted, which is why the file list
(`--list-files`) exists for review.

## History

For `HEAD` (and, with `--base REV`, for `REV..HEAD`):

* non-merge commits (`git log --no-merges`); merge commits are counted only
  to show they were excluded;
* non-merge commits that change no file (empty commits), by hash;
* commits per `Rivet-Role:` trailer value, plus commits without one;
* distinct git author identities, verbatim, with a `placeholder` flag for
  template identities such as `Your Name <your@email.com>`;
* `Co-Authored-By:` trailer values;
* the first and last non-merge commit.

The Rivet repository's commits use a placeholder git identity. The author
field therefore names no person; work is attributed by the `Rivet-Role`
trailer, which names an AI agent role (Hassan, 2 or 3). Neither field is
evidence of human contributors, and the report says so whenever it detects a
placeholder.

A shallow clone undercounts history; the report warns when the repository is
shallow, and CI checks out with full history for the audit job.

## JSON output

`--json` prints one object (`schema_version` 1):

* `repository`: root, `head`, `branch`, `tracked_changes_uncommitted`,
  `shallow_clone`;
* `counter`: cloc command, version and options;
* `sources`: `classification_rules`, `categories` (per category: files,
  counted files, code, comment, blank, per-language code), `files` (category
  of every tracked file), `cloc_ignored`, `unbuilt_runtime_units` (`null` when
  not checked), and `runtime` (`code_lines`, `target`, `met`, roots, suffixes);
* `history` and, with `--base`, `since_base`, with the fields listed above.

## What it cannot tell you

The tool measures; it does not judge. Whether a counted line is meaningful,
whether a commit is substantive, or whether a runtime file is dead code that
is still compiled are review questions. cloc's code/comment split is the
standard heuristic per language, not a C++ parser.

## Tests

```sh
CLOC=/path/to/cloc-2.12.pl python3 -m unittest discover -s tools/audit -v
```

The end-to-end tests build a throwaway repository (placeholder identity,
trailers, a merge, an empty commit, an untracked and an unbuilt file) and
check the report against known counts. Without cloc they are skipped with the
reason printed; CI runs them with cloc 2.12.
