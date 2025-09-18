"""Tests for rivet_audit.py. Run: python3 -m unittest discover -s tools/audit

The end-to-end test needs cloc ($CLOC or cloc on PATH) and is skipped, with
the reason printed, when it is unavailable; CI provides it.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import rivet_audit  # noqa: E402

SCRIPT = Path(__file__).resolve().parent / "rivet_audit.py"


class ClassifyTest(unittest.TestCase):
    def test_every_rule_on_representative_paths(self) -> None:
        expected = {
            "include/rivet/error.hpp": "runtime",
            "src/base/bytes.cpp": "runtime",
            "apps/rivetd/main.cpp": "runtime",
            "src/CMakeLists.txt": "build config",
            "src/storage/README.md": "docs",
            "src/protocol/schema.json": "runtime, non-C++",
            "tests/support/temp_dir.cpp": "test support",
            "tests/unit/base/bytes_test.cpp": "tests",
            "tests/CMakeLists.txt": "build config",
            "fuzz/frame_decoder_fuzz.cpp": "fuzz",
            "fuzz/corpus/frame/seed-1": "fuzz",
            "bench/publish_bench.cpp": "bench",
            "examples/consumer/main.cpp": "examples",
            "tools/audit/rivet_audit.py": "tools",
            "docs/contracts/delivery.md": "docs",
            "docs/images/layout.svg": "docs",
            "LICENSE": "docs",
            "AGENTS.md": "docs",
            "cmake/RivetWarnings.cmake": "build config",
            "CMakePresets.json": "build config",
            ".github/workflows/ci.yml": "build config",
            ".clang-format": "build config",
            "third_party/lib/x.cpp": "excluded: vendored",
            "src/protocol/generated/messages.hpp": "excluded: generated",
            "src/catalog/catalog.pb.cc": "excluded: generated",
            "build/dev/x.cpp": "excluded: build output",
            "cmake-build-debug/x.cpp": "excluded: build output",
            "tests/_deps/googletest/x.cpp": "excluded: build output",
            "notes.txt": "other",
        }
        for path, category in expected.items():
            with self.subTest(path=path):
                self.assertEqual(rivet_audit.classify(path).category, category)

    def test_only_runtime_rule_counts_toward_the_target(self) -> None:
        counted = [r.category for r in rivet_audit.RULES if r.in_runtime_target]
        self.assertEqual(counted, ["runtime"])

    def test_placeholder_identities(self) -> None:
        self.assertTrue(rivet_audit.is_placeholder("Your Name <your@email.com>"))
        self.assertTrue(rivet_audit.is_placeholder("Someone <you@example.com>"))
        self.assertFalse(rivet_audit.is_placeholder("Ada Lovelace <ada@example.org>"))


def find_cloc() -> str | None:
    spec = os.environ.get("CLOC", "cloc")
    return shutil.which(spec) or (spec if Path(spec).is_file() else None)


@unittest.skipIf(find_cloc() is None, "cloc not available: set $CLOC or put cloc on PATH")
class EndToEndTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory(prefix="rivet-audit-test-")
        self.repo = Path(self.tmp.name) / "repo"
        self.repo.mkdir()
        self.env = {
            **os.environ,
            "GIT_CONFIG_GLOBAL": os.devnull,
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_AUTHOR_NAME": "Your Name",
            "GIT_AUTHOR_EMAIL": "your@email.com",
            "GIT_COMMITTER_NAME": "Your Name",
            "GIT_COMMITTER_EMAIL": "your@email.com",
        }
        self.git("init", "-q", "-b", "main")

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def git(self, *args: str) -> str:
        return subprocess.run(["git", *args], cwd=self.repo, env=self.env, check=True,
                              capture_output=True, text=True).stdout

    def write(self, path: str, text: str) -> None:
        target = self.repo / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(textwrap.dedent(text), encoding="utf-8")

    def commit(self, subject: str, role: str | None, *extra: str) -> None:
        message = subject if role is None else f"{subject}\n\nRivet-Role: {role}\n"
        self.git("add", "-A")
        self.git("commit", "-q", *extra, "-m", message)

    def audit(self, *args: str) -> dict:
        done = subprocess.run(
            [sys.executable, str(SCRIPT), "--repo", str(self.repo), "--cloc", find_cloc(), "--json",
             *args], env=self.env, check=True, capture_output=True, text=True)
        return json.loads(done.stdout)

    def test_counts_tracked_sources_and_history(self) -> None:
        # 3 code lines, 2 comment lines, 1 blank line.
        self.write("src/a.cpp", """\
            // Leading comment.
            int a() {
                /* inline block */
                return 1;

            }
            """)
        self.write("src/unused.cpp", "int unused() { return 0; }\n")
        self.write("tests/a_test.cpp", "int main() { return 0; }\n")
        self.write("docs/a.md", "# Title\n\nText.\n")
        self.commit("src: add a", "Hassan (architecture)")
        base = self.git("rev-parse", "HEAD").strip()

        self.git("checkout", "-q", "-b", "side")
        self.write("tools/x.py", "print('x')\n")
        self.commit("tools: add x", "Noureddine Mermoune (tooling)")
        self.git("checkout", "-q", "main")
        self.write("include/rivet/a.hpp", "#pragma once\nint a();\n")
        self.commit("include: declare a", None)
        self.git("merge", "-q", "--no-ff", "side", "-m", "Merge side")
        self.commit("chore: empty", "Noureddine Mermoune (tooling)", "--allow-empty")

        # Present on disk but untracked: must not be counted.
        self.write("src/untracked.cpp", "int u() { return 2; }\n")

        compile_commands = Path(self.tmp.name) / "compile_commands.json"
        compile_commands.write_text(json.dumps([
            {"directory": str(self.repo), "file": "src/a.cpp", "command": "c++ -c src/a.cpp"},
        ]), encoding="utf-8")

        report = self.audit("--compile-commands", str(compile_commands), "--base", base)
        sources = report["sources"]
        self.assertEqual(report["counter"]["name"], "cloc")
        self.assertTrue(report["counter"]["version"])
        self.assertEqual(sources["tracked_files"], 6)
        self.assertNotIn("src/untracked.cpp", sources["files"])
        self.assertEqual(sources["files"]["src/unused.cpp"], rivet_audit.NOT_BUILT)
        self.assertEqual(sources["unbuilt_runtime_units"], ["src/unused.cpp"])

        runtime = sources["categories"]["runtime"]
        self.assertEqual(runtime["files"], 2)  # src/a.cpp and include/rivet/a.hpp
        self.assertEqual(runtime["comment"], 2)
        self.assertEqual(runtime["blank"], 1)
        self.assertEqual(sources["runtime"]["code_lines"], 3 + 2)
        self.assertFalse(sources["runtime"]["met"])
        self.assertEqual(sources["categories"]["tests"]["code"], 1)
        self.assertEqual(sources["categories"][rivet_audit.NOT_BUILT]["counted_files"], 0)

        history = report["history"]
        self.assertEqual(history["non_merge_commits"], 4)
        self.assertEqual(history["merge_commits_excluded"], 1)
        self.assertEqual(len(history["empty_non_merge_commits"]), 1)
        self.assertEqual(history["by_role_trailer"], {
            "Hassan (architecture)": 1,
            "Noureddine Mermoune (tooling)": 2,
            "(no Rivet-Role trailer)": 1,
        })
        self.assertEqual(history["author_identities"],
                         [{"identity": "Your Name <your@email.com>", "commits": 4,
                           "placeholder": True}])
        self.assertEqual(history["first"]["subject"], "src: add a")
        self.assertEqual(history["last"]["subject"], "chore: empty")
        self.assertEqual(report["since_base"]["non_merge_commits"], 3)

    def test_text_summary_names_the_classification_and_placeholder(self) -> None:
        self.write("src/a.cpp", "int a() { return 1; }\n")
        self.commit("src: add a", "Hassan (architecture)")
        done = subprocess.run([sys.executable, str(SCRIPT), "--repo", str(self.repo), "--cloc",
                               find_cloc()], env=self.env, check=True, capture_output=True,
                              text=True)
        self.assertIn("Classification (first matching rule wins)", done.stdout)
        self.assertIn("[placeholder identity]", done.stdout)
        self.assertIn("1 code lines", done.stdout)

    def test_missing_cloc_is_an_error(self) -> None:
        self.write("src/a.cpp", "int a() { return 1; }\n")
        self.commit("src: add a", None)
        done = subprocess.run([sys.executable, str(SCRIPT), "--repo", str(self.repo), "--cloc",
                               str(Path(self.tmp.name) / "no-such-cloc")], env=self.env,
                              capture_output=True, text=True)
        self.assertEqual(done.returncode, 2)
        self.assertIn("cloc not found", done.stderr)


if __name__ == "__main__":
    unittest.main()
