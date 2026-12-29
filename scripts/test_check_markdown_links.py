"""Exercise the link checker against a real Git index."""

import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


class MarkdownLinkTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.checker = self.root / "scripts" / "check-markdown-links.py"
        self.checker.parent.mkdir()
        shutil.copyfile(Path(__file__).with_name(self.checker.name), self.checker)
        self.git("init", "--quiet")
        self.git("config", "core.quotePath", "true")

    def git(self, *args):
        subprocess.run(["git", *args], cwd=self.root, check=True)

    def check_links(self):
        return subprocess.run(
            [sys.executable, self.checker], cwd=self.root, capture_output=True, text=True
        )

    def test_ignores_untracked_draft(self):
        (self.root / "README.md").write_text("# Project\n", encoding="utf-8")
        self.git("add", "README.md")
        (self.root / "draft.md").write_text("[Draft](missing.md)\n", encoding="utf-8")
        result = self.check_links()
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_checks_staged_unicode_filename(self):
        (self.root / "café.md").write_text("[Link](missing.md)\n", encoding="utf-8")
        self.git("add", "café.md")
        result = self.check_links()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn("café.md:1: missing missing.md", result.stderr)

    def test_root_relative_links_use_repository_root(self):
        (self.root / "docs").mkdir()
        (self.root / "MIGRATION.md").write_text("# Migration\n", encoding="utf-8")
        (self.root / "docs" / "guide.md").write_text(
            "[Migration](/MIGRATION.md#changes)\n[Missing](/missing.md)\n",
            encoding="utf-8",
        )
        self.git("add", "docs/guide.md", "MIGRATION.md")
        result = self.check_links()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn("guide.md:2: missing /missing.md", result.stderr)
        self.assertNotIn("MIGRATION.md", result.stderr)


if __name__ == "__main__":
    unittest.main()
