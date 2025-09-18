#!/usr/bin/env python3
"""Source-size and history audit for the Rivet repository.

Counts lines with cloc over the files git tracks in the current checkout,
classifies every file by an explicit, printed rule table, and summarises the
commit history reachable from HEAD. See docs/development/audit.md.

Standard library only. Exit status: 0 on success, 2 when git or cloc cannot
be run or the repository cannot be read.
"""

from __future__ import annotations

import argparse
import collections
import dataclasses
import json
import os
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Callable
from pathlib import Path, PurePosixPath

SCHEMA_VERSION = 1
RUNTIME_TARGET_LINES = 30_000
RUNTIME_ROOTS = ("include", "src", "apps")
CXX_SUFFIXES = frozenset({".cpp", ".cc", ".cxx", ".hpp", ".hh", ".hxx", ".h", ".ipp", ".inl"})
CXX_TRANSLATION_UNIT_SUFFIXES = frozenset({".cpp", ".cc", ".cxx"})
CXX_LANGUAGES = frozenset({"C++", "C/C++ Header"})
ROLE_TRAILER = "Rivet-Role"
CO_AUTHOR_TRAILER = "Co-Authored-By"
# Identities that `git config` templates and tutorials suggest. Matching one
# means the author field records no real person.
PLACEHOLDER_NAMES = frozenset({"your name", "you", "user", "unknown"})
PLACEHOLDER_EMAILS = frozenset({"your@email.com", "you@example.com", "user@example.com",
                                "email@example.com"})

EXCLUDED = "excluded"


def _top(path: PurePosixPath) -> str:
    """The first directory component, or "" for a file at the repository root."""
    return path.parts[0] if len(path.parts) > 1 else ""


def _at_root(path: PurePosixPath) -> bool:
    return len(path.parts) == 1


@dataclasses.dataclass(frozen=True)
class Rule:
    category: str
    description: str
    matches: Callable[[PurePosixPath], bool]
    in_runtime_target: bool = False


# Ordered: the first matching rule classifies a file. The description is what
# the report prints; keep it in step with the predicate next to it.
RULES: tuple[Rule, ...] = (
    Rule(f"{EXCLUDED}: vendored", "top-level third_party/, vendor/, external/",
         lambda p: _top(p) in {"third_party", "vendor", "external"}),
    Rule(f"{EXCLUDED}: generated", "a 'generated' directory, *.pb.h, *.pb.cc, *.generated.*",
         lambda p: "generated" in p.parts[:-1] or p.name.endswith((".pb.h", ".pb.cc"))
         or ".generated." in p.name),
    Rule(f"{EXCLUDED}: build output", "top-level build/, out/, cmake-build-*/; any _deps/",
         lambda p: _top(p) in {"build", "out"} or _top(p).startswith("cmake-build-")
         or "_deps" in p.parts[:-1]),
    Rule("build config", "CMakeLists.txt, *.cmake, CMake*Presets.json",
         lambda p: p.name == "CMakeLists.txt" or p.suffix == ".cmake"
         or p.name in {"CMakePresets.json", "CMakeUserPresets.json"}),
    Rule("docs", "*.md, *.rst; top-level LICENSE*, NOTICE*",
         lambda p: p.suffix in {".md", ".rst"}
         or (_at_root(p) and p.name.startswith(("LICENSE", "NOTICE")))),
    Rule("runtime", "include/, src/, apps/ with a C++ suffix",
         lambda p: _top(p) in RUNTIME_ROOTS and p.suffix in CXX_SUFFIXES,
         in_runtime_target=True),
    Rule("runtime, non-C++", "other files under include/, src/, apps/",
         lambda p: _top(p) in RUNTIME_ROOTS),
    Rule("test support", "tests/support/", lambda p: p.parts[:2] == ("tests", "support")),
    Rule("tests", "tests/", lambda p: _top(p) == "tests"),
    Rule("fuzz", "fuzz/", lambda p: _top(p) == "fuzz"),
    Rule("bench", "bench/", lambda p: _top(p) == "bench"),
    Rule("examples", "examples/", lambda p: _top(p) == "examples"),
    Rule("tools", "tools/", lambda p: _top(p) == "tools"),
    Rule("docs", "docs/", lambda p: _top(p) == "docs"),
    Rule("build config", "cmake/, .github/, top-level dotfiles",
         lambda p: _top(p) in {"cmake", ".github"} or (_at_root(p) and p.name.startswith("."))),
    Rule("other", "anything else", lambda p: True),
)

NOT_BUILT = f"{EXCLUDED}: runtime unit not built"


class AuditError(Exception):
    pass


def classify(path: str) -> Rule:
    pure = PurePosixPath(path)
    for rule in RULES:
        if rule.matches(pure):
            return rule
    raise AssertionError("the last rule matches everything")


def run(cmd: list[str], cwd: Path) -> str:
    try:
        done = subprocess.run(cmd, cwd=cwd, check=True, capture_output=True, text=True)
    except FileNotFoundError as exc:
        raise AuditError(f"cannot run {cmd[0]}: {exc}") from exc
    except subprocess.CalledProcessError as exc:
        raise AuditError(f"{' '.join(cmd)} failed ({exc.returncode}): {exc.stderr.strip()}") from exc
    return done.stdout


def git(root: Path, *args: str) -> str:
    return run(["git", *args], root)


# ----------------------------------------------------------------------------
# Source counting


def cloc_command(spec: str) -> list[str]:
    """Resolves --cloc / $CLOC to an argv prefix; a non-executable *.pl runs under perl."""
    found = shutil.which(spec) or (spec if Path(spec).is_file() else None)
    if found is None:
        raise AuditError(f"cloc not found: '{spec}' (pass --cloc PATH or set $CLOC)")
    found = os.path.abspath(found)  # cloc runs from the repository root
    if found.endswith(".pl") and not os.access(found, os.X_OK):
        return ["perl", found]
    return [found]


def count_sources(root: Path, cloc: list[str], files: list[str]) -> tuple[dict, list[dict]]:
    """Runs cloc once over `files` and returns (per-file counts, ignored files)."""
    with tempfile.TemporaryDirectory(prefix="rivet-audit-") as tmp:
        list_file = Path(tmp) / "files.txt"
        ignored_file = Path(tmp) / "ignored.json"
        list_file.write_text("".join(f + "\n" for f in files), encoding="utf-8")
        args = ["--by-file", "--json", "--quiet", f"--list-file={list_file}",
                f"--ignored={ignored_file}"]
        out = run([*cloc, *args], root)
        report = json.loads(out) if out.strip() else {}
        ignored = json.loads(ignored_file.read_text(encoding="utf-8")) if ignored_file.exists() \
            and ignored_file.stat().st_size > 0 else []
    per_file = {k: v for k, v in report.items() if k not in {"header", "SUM"}}
    # cloc writes [{}] when it ignored nothing.
    return per_file, [{"file": e["file"], "reason": e.get("reason", "").strip()}
                      for e in ignored if "file" in e]


def cloc_version(cloc: list[str], root: Path) -> str:
    return run([*cloc, "--version"], root).strip()


def built_units(compile_commands: Path) -> set[str]:
    try:
        entries = json.loads(compile_commands.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise AuditError(f"cannot read {compile_commands}: {exc}") from exc
    units = set()
    for entry in entries:
        path = Path(entry["file"])
        if not path.is_absolute():
            path = Path(entry["directory"]) / path
        units.add(os.path.realpath(path))
    return units


def audit_sources(root: Path, cloc: list[str], compile_commands: Path | None) -> dict:
    tracked = [p for p in git(root, "ls-files", "-z").split("\0") if p]
    present = [p for p in tracked if (root / p).is_file() and not (root / p).is_symlink()]
    skipped = sorted(set(tracked) - set(present))

    unbuilt: list[str] | None = None
    if compile_commands is not None:
        units = built_units(compile_commands)
        unbuilt = sorted(
            p for p in present
            if classify(p).in_runtime_target
            and PurePosixPath(p).suffix in CXX_TRANSLATION_UNIT_SUFFIXES
            and os.path.realpath(root / p) not in units)

    categories: dict[str, dict] = {}

    def bucket(name: str, in_target: bool) -> dict:
        return categories.setdefault(name, {
            "files": 0, "counted_files": 0, "code": 0, "comment": 0, "blank": 0,
            "languages": {}, "in_runtime_target": in_target})

    classification = {}
    for p in present:
        rule = classify(p)
        name, in_target = rule.category, rule.in_runtime_target
        if unbuilt is not None and p in unbuilt:
            name, in_target = NOT_BUILT, False
        classification[p] = name
        bucket(name, in_target)["files"] += 1

    counted = [p for p in present if not classification[p].startswith(EXCLUDED)]
    per_file, ignored = count_sources(root, cloc, counted) if counted else ({}, [])

    unexpected_languages = []
    for p, stats in per_file.items():
        name = classification.get(p)
        if name is None:
            raise AuditError(f"cloc reported a file that was not requested: {p}")
        cat = categories[name]
        cat["counted_files"] += 1
        for key in ("code", "comment", "blank"):
            cat[key] += stats[key]
        lang = cat["languages"].setdefault(stats["language"], {"files": 0, "code": 0})
        lang["files"] += 1
        lang["code"] += stats["code"]
        if cat["in_runtime_target"] and stats["language"] not in CXX_LANGUAGES:
            unexpected_languages.append({"file": p, "language": stats["language"]})

    accounted = set(per_file) | {e["file"] for e in ignored}
    unaccounted = sorted(set(counted) - accounted)

    runtime_code = sum(
        lang["code"]
        for cat in categories.values() if cat["in_runtime_target"]
        for name, lang in cat["languages"].items() if name in CXX_LANGUAGES)

    return {
        "tracked_files": len(tracked),
        "skipped_not_regular_files": skipped,
        "classification_rules": [
            {"order": i + 1, "category": r.category, "matches": r.description,
             "in_runtime_target": r.in_runtime_target} for i, r in enumerate(RULES)],
        "categories": dict(sorted(categories.items())),
        "files": classification,
        "cloc_ignored": ignored,
        "cloc_unaccounted": unaccounted,
        "runtime_non_cxx_language": unexpected_languages,
        "unbuilt_runtime_units": unbuilt,
        "runtime": {
            "roots": [f"{r}/" for r in RUNTIME_ROOTS],
            "suffixes": sorted(CXX_SUFFIXES),
            "cloc_languages": sorted(CXX_LANGUAGES),
            "code_lines": runtime_code,
            "target": RUNTIME_TARGET_LINES,
            "met": runtime_code >= RUNTIME_TARGET_LINES,
        },
    }


# ----------------------------------------------------------------------------
# History

_FIELD = "\x1f"
_RECORD = "\x1e"
_VALUE = "\x1d"


def is_placeholder(identity: str) -> bool:
    name, _, email = identity.rpartition(" <")
    return name.strip().lower() in PLACEHOLDER_NAMES or email.rstrip(">").lower() in PLACEHOLDER_EMAILS


def commit_summary(root: Path, rev: str) -> dict:
    out = git(root, "log", "-1", f"--format=%H{_FIELD}%aI{_FIELD}%s", rev)
    sha, date, subject = out.rstrip("\n").split(_FIELD, 2)
    return {"commit": sha, "author_date": date, "subject": subject}


def audit_history(root: Path, revs: list[str]) -> dict:
    fmt = _FIELD.join([
        "%H", "%an <%ae>", "%cn <%ce>",
        f"%(trailers:key={ROLE_TRAILER},valueonly,separator=%x1d)",
        f"%(trailers:key={CO_AUTHOR_TRAILER},valueonly,separator=%x1d)",
    ]) + _RECORD
    out = git(root, "log", "--no-merges", f"--format={fmt}", *revs, "--")
    records = [r.strip("\n") for r in out.split(_RECORD) if r.strip("\n")]

    roles: collections.Counter[str] = collections.Counter()
    authors: collections.Counter[str] = collections.Counter()
    committers: collections.Counter[str] = collections.Counter()
    co_authors: collections.Counter[str] = collections.Counter()
    shas = []
    for record in records:
        sha, author, committer, role_values, co_values = record.split(_FIELD)
        shas.append(sha)
        authors[author] += 1
        committers[committer] += 1
        values = [v.strip() for v in role_values.split(_VALUE) if v.strip()]
        for value in values or ["(no Rivet-Role trailer)"]:
            roles[value] += 1
        for value in {v.strip() for v in co_values.split(_VALUE) if v.strip()}:
            co_authors[value] += 1

    # A commit whose tree equals its parent's (or, for a root, an empty tree)
    # changes nothing; --shortstat prints no line for it.
    stat_out = git(root, "log", "--no-merges", "--format=%x1e%H", "--shortstat", *revs, "--")
    empty = sorted(chunk.split("\n", 1)[0] for chunk in stat_out.split(_RECORD)
                   if chunk.strip() and not chunk.strip().partition("\n")[2].strip())

    merges = int(git(root, "rev-list", "--count", "--merges", *revs, "--").strip())
    identities = [{"identity": who, "commits": n, "placeholder": is_placeholder(who)}
                  for who, n in authors.most_common()]
    result = {
        "revisions": revs,
        "non_merge_commits": len(records),
        "merge_commits_excluded": merges,
        "empty_non_merge_commits": empty,
        "by_role_trailer": dict(roles.most_common()),
        "author_identities": identities,
        "committer_identities": [{"identity": who, "commits": n} for who, n in committers.most_common()],
        "co_author_trailers": dict(co_authors.most_common()),
        "first": commit_summary(root, shas[-1]) if shas else None,
        "last": commit_summary(root, shas[0]) if shas else None,
    }
    return result


def repository_state(root: Path) -> dict:
    head = git(root, "rev-parse", "HEAD").strip()
    branch = git(root, "rev-parse", "--abbrev-ref", "HEAD").strip()
    dirty = bool(git(root, "status", "--porcelain", "--untracked-files=no").strip())
    shallow = git(root, "rev-parse", "--is-shallow-repository").strip() == "true"
    return {"root": str(root), "head": head, "branch": branch,
            "tracked_changes_uncommitted": dirty, "shallow_clone": shallow}


# ----------------------------------------------------------------------------
# Reporting


def render_text(report: dict) -> str:
    repo, src, hist, counter = report["repository"], report["sources"], report["history"], report["counter"]
    lines = []
    add = lines.append
    state = "uncommitted changes to tracked files are counted" if repo["tracked_changes_uncommitted"] \
        else "working tree matches HEAD"
    add("Rivet source and history audit")
    add(f"  repository  {repo['root']}")
    add(f"  revision    {repo['head'][:12]} ({repo['branch']}); {state}")
    add(f"  counter     cloc {counter['version']}: {' '.join(counter['options'])}")
    add(f"  scope       {src['tracked_files']} files tracked by git (git ls-files); untracked and "
        "ignored files are never counted")
    if src["skipped_not_regular_files"]:
        add(f"  skipped     {len(src['skipped_not_regular_files'])} tracked paths that are not "
            "regular files (symlinks, deleted)")
    add("")
    add("Classification (first matching rule wins)")
    for rule in src["classification_rules"]:
        add(f"  {rule['order']:>2}. {rule['category']:<30} {rule['matches']}")
    if src["unbuilt_runtime_units"] is None:
        add("  runtime translation units not built: not checked (pass --compile-commands)")
    elif not src["unbuilt_runtime_units"]:
        add("  runtime translation units not built: none (checked against --compile-commands)")
    add("")
    add("Lines by category (files: tracked files classified; lines: cloc code, comment, blank)")
    add(f"  {'category':<36} {'files':>6} {'code':>8} {'comment':>8} {'blank':>7}")
    for name, cat in src["categories"].items():
        if name.startswith(EXCLUDED):
            add(f"  {name:<36} {cat['files']:>6} {'not counted':>25}")
        else:
            add(f"  {name:<36} {cat['files']:>6} {cat['code']:>8} {cat['comment']:>8} {cat['blank']:>7}")
    runtime = src["runtime"]
    add("")
    add(f"Runtime C++ ({', '.join(runtime['roots'])}; cloc languages "
        f"{', '.join(runtime['cloc_languages'])}): {runtime['code_lines']} code lines")
    add(f"  target {runtime['target']}: {'met' if runtime['met'] else 'not met'}")
    for cat in src["categories"].values():
        if cat["in_runtime_target"]:
            for lang, stats in sorted(cat["languages"].items()):
                add(f"  {lang:<16} {stats['files']:>4} files {stats['code']:>8} code lines")
    if src["unbuilt_runtime_units"]:
        add(f"  excluded as not built: {', '.join(src['unbuilt_runtime_units'])}")
    if src["runtime_non_cxx_language"]:
        add(f"  warning: cloc did not see C++ in {src['runtime_non_cxx_language']}")
    if src["cloc_ignored"]:
        add(f"  cloc ignored {len(src['cloc_ignored'])} files: "
            + "; ".join(f"{e['file']} ({e['reason']})" for e in src["cloc_ignored"]))
    if src["cloc_unaccounted"]:
        add(f"  warning: cloc neither counted nor ignored {src['cloc_unaccounted']}")
    add("")
    add(f"History ({' '.join(hist['revisions'])})")
    if repo["shallow_clone"]:
        add("  warning: shallow clone; counts cover only the fetched commits")
    add(f"  non-merge commits        {hist['non_merge_commits']}")
    add(f"  merge commits (excluded) {hist['merge_commits_excluded']}")
    add(f"  empty non-merge commits  {len(hist['empty_non_merge_commits'])}")
    add(f"  by {ROLE_TRAILER} trailer:")
    for role, n in hist["by_role_trailer"].items():
        add(f"    {n:>5}  {role}")
    add("  git author identities (verbatim):")
    for ident in hist["author_identities"]:
        mark = "  [placeholder identity]" if ident["placeholder"] else ""
        add(f"    {ident['commits']:>5}  {ident['identity']}{mark}")
    if hist["co_author_trailers"]:
        add(f"  {CO_AUTHOR_TRAILER} trailers:")
        for who, n in hist["co_author_trailers"].items():
            add(f"    {n:>5}  {who}")
    if any(i["placeholder"] for i in hist["author_identities"]):
        add("  note: the git author field holds a placeholder identity, so it names no person.")
        add(f"        Work is attributed by {ROLE_TRAILER} trailers, which name AI agent roles;")
        add("        they are not evidence of human contributors.")
    for label in ("first", "last"):
        c = hist[label]
        if c:
            add(f"  {label:<5} {c['commit'][:12]} {c['author_date']} {c['subject']}")
    if "since_base" in report:
        base = report["since_base"]
        add("")
        add(f"Since base {base['revisions'][-1].lstrip('^')}: {base['non_merge_commits']} non-merge "
            f"commits, {base['merge_commits_excluded']} merges excluded")
        for role, n in base["by_role_trailer"].items():
            add(f"    {n:>5}  {role}")
    return "\n".join(lines) + "\n"


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--repo", type=Path, default=Path(__file__).resolve().parents[2],
                        help="repository root (default: the checkout containing this script)")
    parser.add_argument("--cloc", default=os.environ.get("CLOC", "cloc"),
                        help="cloc executable or cloc-<version>.pl (default: $CLOC, then cloc on PATH)")
    parser.add_argument("--compile-commands", type=Path,
                        help="compile_commands.json of a configured build; runtime translation "
                             "units it does not compile are excluded and listed")
    parser.add_argument("--base", help="also report commits in BASE..HEAD (work since a starting revision)")
    parser.add_argument("--json", action="store_true", help="print the full report as JSON")
    parser.add_argument("--list-files", action="store_true",
                        help="print the category of every tracked file after the summary")
    return parser.parse_args(argv)


def main(argv: list[str]) -> int:
    args = parse_args(argv)
    try:
        root = Path(git(args.repo, "rev-parse", "--show-toplevel").strip())
        cloc = cloc_command(args.cloc)
        report = {
            "tool": "tools/audit/rivet_audit.py",
            "schema_version": SCHEMA_VERSION,
            "repository": repository_state(root),
            "counter": {"name": "cloc", "version": cloc_version(cloc, root),
                        "command": cloc,
                        "options": ["--by-file", "--json", "--quiet", "--list-file=<tracked files>",
                                    "--ignored=<report>"]},
            "sources": audit_sources(root, cloc, args.compile_commands),
            "history": audit_history(root, ["HEAD"]),
        }
        if args.base:
            base = git(root, "rev-parse", "--verify", f"{args.base}^{{commit}}").strip()
            report["since_base"] = audit_history(root, ["HEAD", f"^{base}"])
    except AuditError as exc:
        print(f"rivet_audit: {exc}", file=sys.stderr)
        return 2

    if args.json:
        json.dump(report, sys.stdout, indent=2)
        sys.stdout.write("\n")
    else:
        sys.stdout.write(render_text(report))
        if args.list_files:
            sys.stdout.write("\nFiles\n")
            for path, category in sorted(report["sources"]["files"].items()):
                sys.stdout.write(f"  {category:<36} {path}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
