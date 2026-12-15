"""Unit tests for tools/lint-ratchet: python3 tests/lint_ratchet_test.py

Stdlib only, and runs on Python 3.9 (macOS's /usr/bin/python3) as the script must.
"""

import importlib.machinery
import importlib.util
import json
import os
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPT = os.path.join(HERE, "..", "tools", "lint-ratchet")
_loader = importlib.machinery.SourceFileLoader("lint_ratchet", SCRIPT)
_spec = importlib.util.spec_from_loader("lint_ratchet", _loader)
lr = importlib.util.module_from_spec(_spec)
_loader.exec_module(lr)


def clippy_line(lint, file, text, value):
    """One line of `cargo clippy --message-format=json` output for a size lint."""
    return json.dumps({
        "reason": "compiler-message",
        "message": {
            "code": {"code": "clippy::" + lint},
            "message": "too big (%d/100)" % value,
            "spans": [{"is_primary": True, "file_name": file, "text": [{"text": text}]}],
        },
    })


class ProductionLines(unittest.TestCase):
    def test_blank_lines_comments_and_test_items_do_not_count(self):
        src = "\n".join([
            "//! Module doc.",
            "use std::fs;",
            "",
            "/// A function.",
            "fn a() {",
            "    /* a block",
            "       comment */",
            "    let x = 1;",
            "}",
            "#[cfg(test)]",
            "pub(super) fn helper(",
            "    x: u32,",
            ") -> u32 {",
            "    x",
            "}",
            "#[cfg(test)]",
            "use std::path::Path;",
            "#[cfg(any(target_os = \"linux\", test))]",
            "fn linux_only() {}",
            "#[cfg(test)]",
            "#[derive(Debug)]",
            "struct T {",
            "    f: u8,",
            "}",
            "#[cfg(test)]",
            "mod tests {",
            "    fn t() {",
            "        let s = \"}\";",
            "    }",
            "}",
            "fn b() {}",
        ])
        lines, test_mods = lr.count(src)
        # use, fn a, let, }, the cfg(any(.., test)) attribute and its fn, fn b
        self.assertEqual(lines, 7)
        self.assertEqual(test_mods, set())

    def test_test_only_module_files_are_named(self):
        src = "\n".join([
            "mod engine;",
            "#[cfg(test)]",
            "mod sim;",
            "#[cfg(test)]",
            "#[path = \"main_tests.rs\"]",
            "pub(crate) mod tests;",
        ])
        lines, test_mods = lr.count(src)
        self.assertEqual(lines, 1)
        self.assertEqual(test_mods, {"sim", "main_tests.rs"})


class Offenders(unittest.TestCase):
    def test_reads_each_size_lint_by_file_and_function(self):
        out = [
            json.dumps({"reason": "compiler-artifact"}),
            clippy_line("too_many_lines", "src/a.rs", "pub(crate) fn big(", 230),
            clippy_line("too_many_lines", "src/a.rs", "    pub fn twin(&self) {", 105),
            clippy_line("too_many_lines", "src/a.rs", "    fn twin(", 143),
            clippy_line("cognitive_complexity", "src/a.rs", "fn big(x: u8) {", 30),
            clippy_line("cognitive_complexity", "src/a.rs", "    let f = |x: u8| {", 27),
            json.dumps({"reason": "compiler-message", "message": {"code": None, "message": "unused", "spans": []}}),
        ]
        self.assertEqual(lr.offenders(out), {
            "too_many_lines": {"src/a.rs::big": [230], "src/a.rs::twin": [143, 105]},
            "cognitive_complexity": {"src/a.rs::big": [30], "src/a.rs::<closure>": [27]},
        })


class Compare(unittest.TestCase):
    def test_an_unchanged_tree_passes(self):
        sizes = {"src/a.rs::big": [230]}
        self.assertEqual(lr.compare("too_many_lines", sizes, dict(sizes)), [])

    def test_new_grown_and_stale_entries_each_fail(self):
        base = {"src/a.rs::big": [230], "src/a.rs::gone": [120], "src/a.rs::twin": [143]}
        now = {"src/a.rs::big": [231], "src/a.rs::fresh": [101], "src/a.rs::twin": [143, 105]}
        problems = lr.compare("too_many_lines", base, now)
        self.assertEqual(len(problems), 4, problems)
        joined = "\n".join(problems)
        for word in ("src/a.rs::big", "src/a.rs::gone", "src/a.rs::fresh", "src/a.rs::twin"):
            self.assertIn(word, joined)

    def test_a_shrunk_offender_fails_until_its_entry_is_lowered(self):
        problems = lr.compare("too_many_lines", {"src/a.rs::big": [230]}, {"src/a.rs::big": [200]})
        self.assertEqual(len(problems), 1)
        self.assertIn("lower", problems[0])


if __name__ == "__main__":
    unittest.main()
