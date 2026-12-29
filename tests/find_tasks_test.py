import importlib.machinery
import importlib.util
import io
import os
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPT = os.path.join(HERE, "..", "skills", "configuring-tasks", "scripts", "find-tasks")
_loader = importlib.machinery.SourceFileLoader("find_tasks", SCRIPT)
_spec = importlib.util.spec_from_loader("find_tasks", _loader)
ft = importlib.util.module_from_spec(_spec)
_loader.exec_module(ft)

CARGO_TEST = "-j {cpus} -- --test-threads={cpus}"
NONE = "none -> --cpus 1"


class Classify(unittest.TestCase):
    def check(self, cmd, status, knob=None, in_make=False):
        self.assertEqual(ft.classify(cmd, in_make), (status, knob), cmd)

    def test_wrapped(self):
        self.check("nicely --cpus 1..8 -- cargo test -j {cpus}", "wrapped")
        self.check("exec nicely --cpus 1 -- npm ci", "wrapped")

    def test_heavy_with_a_knob(self):
        self.check("cargo test --workspace", "HEAVY", CARGO_TEST)
        self.check("cargo clippy --all-targets", "HEAVY", "-j {cpus}")
        self.check("uv run pytest -x tests/", "HEAVY", "-n {cpus}")
        self.check("python3 -m pytest", "HEAVY", "-n {cpus}")
        self.check("$VENV/bin/pytest -x", "HEAVY", "-n {cpus}")
        self.check("go test ./...", "HEAVY", "-p {cpus}")
        self.check("npx vitest run", "HEAVY", "--maxWorkers={cpus}")
        self.check("jest --ci", "HEAVY", "--maxWorkers={cpus}")
        self.check("playwright test", "HEAVY", "--workers={cpus}")
        self.check("ninja -C out", "HEAVY", "-j {cpus}")
        self.check("make all", "HEAVY", "-j {cpus}")

    def test_heavy_without_a_knob(self):
        for cmd in ("tsc --noEmit", "webpack", "vite build", "npm ci", "pnpm install",
                    "pip install -e .", "uv sync", "yarn"):
            self.check(cmd, "HEAVY", NONE)

    def test_light(self):
        for cmd in ("git status", "rg -n foo", "cargo fmt --check", "echo hi", "set -eu"):
            self.check(cmd, "light")

    def test_orchestrators(self):
        for cmd in ("mise run test", "moon run :lint", "npm run build", "npm test",
                    "pnpm run lint", "pnpm lint", "yarn test"):
            self.check(cmd, "orchestrator")
        self.check("$(MAKE) -C sub all", "orchestrator", in_make=True)
        self.check("make -C sub", "orchestrator", in_make=True)

    def test_unknown_is_honest(self):
        self.check("./tools/generate out", "?")
        self.check("echo 'unterminated", "?")

    def test_compound_commands_take_their_heaviest_part(self):
        self.check("cd web && cargo build", "HEAVY", "-j {cpus}")
        self.check("nicely --cpus 1 -- true && cargo build", "HEAVY", "-j {cpus}")
        self.check("sh -c 'cargo test'", "HEAVY", CARGO_TEST)
        self.check("RUST_LOG=info cargo build", "HEAVY", "-j {cpus}")
        self.check("if [ -d x ]; then", "light")

    def test_shell_syntax_alone_is_not_a_command(self):
        for cmd in ("fi", "done", "FOO=1", "then", "build() {"):
            self.assertIsNone(ft.classify(cmd), cmd)


class Suggest(unittest.TestCase):
    def test_the_knob_goes_after_the_tool(self):
        self.assertEqual(
            ft.suggest("cargo build --release", "app:build"),
            "nicely --cpus 1..8 --key app:build -- cargo build -j {cpus} --release",
        )

    def test_test_threads_go_after_an_existing_separator(self):
        self.assertEqual(
            ft.suggest("cargo test --locked -- --nocapture", "app:test"),
            "nicely --cpus 1..8 --key app:test -- cargo test -j {cpus} --locked -- "
            "--test-threads={cpus} --nocapture",
        )

    def test_a_tool_without_a_knob_gets_one_cpu(self):
        self.assertEqual(ft.suggest("npm ci", None), "nicely --cpus 1 -- npm ci")

    def test_the_heavy_command_is_wrapped_in_place(self):
        self.assertEqual(
            ft.suggest("RUST_LOG=warn pytest tests/", "k"),
            "RUST_LOG=warn nicely --cpus 1..8 --key k -- pytest -n {cpus} tests/",
        )
        self.assertEqual(
            ft.suggest("cd web && npx vitest run", "k"),
            "cd web && nicely --cpus 1..8 --key k -- npx vitest run --maxWorkers={cpus}",
        )
        self.assertEqual(
            ft.suggest("exec cargo build \"$@\"", "k"),
            'exec nicely --cpus 1..8 --key k -- cargo build -j {cpus} "$@"',
        )
        self.assertEqual(
            ft.suggest("sh -c 'cargo test'", "k"),
            "sh -c 'nicely --cpus 1..8 --key k -- cargo test -j {cpus} -- --test-threads={cpus}'",
        )

    def test_a_worker_count_already_passed_is_replaced(self):
        self.assertEqual(ft.suggest("pytest -n auto -x", None),
                         "nicely --cpus 1..8 -- pytest -n {cpus} -x")
        self.assertEqual(ft.suggest("make -j8 all", None), "nicely --cpus 1..8 -- make -j {cpus} all")
        self.assertEqual(ft.suggest('make -j "$JOBS" all', None),
                         "nicely --cpus 1..8 -- make -j {cpus} all")
        self.assertEqual(ft.suggest("make -j all", None), "nicely --cpus 1..8 -- make -j {cpus} all")
        self.assertEqual(ft.suggest('make -j "$@"', None), 'nicely --cpus 1..8 -- make -j {cpus} "$@"')

    def test_a_prefix_keeps_its_options(self):
        self.assertEqual(ft.suggest("nohup -- make all", None),
                         "nohup -- nicely --cpus 1..8 -- make -j {cpus} all")
        self.assertEqual(ft.suggest("exec -c -l make all", None),
                         "exec -c -l nicely --cpus 1..8 -- make -j {cpus} all")
        self.assertEqual(ft.suggest("jest --maxWorkers=50% --ci", None),
                         "nicely --cpus 1..8 -- jest --maxWorkers={cpus} --ci")


class Parse(unittest.TestCase):
    def test_mise_forms(self):
        text = (
            '[tasks]\n'
            'a = "cargo build"\n'
            'b = { run = "npm ci", description = "x" }\n'
            '[tasks."c:d"]\n'
            "run = ['make', \"echo \\\"hi\\\"\"]\n"
            '[tasks.e]\n'
            "run = '''\n"
            'go test \\\n'
            '  ./...\n'
            "'''\n"
            '[tools]\n'
            'run = "not a task"\n'
        )
        self.assertEqual(ft.parse_mise(text), [
            (2, "a", "cargo build", None),
            (3, "b", "npm ci", None),
            (5, "c:d", "make", None),
            (5, "c:d", 'echo "hi"', None),
            (8, "e", "go test ./...", None),
        ])

    def test_mise_task_references_are_orchestrators(self):
        text = '[tasks.ci]\nrun = [\n  { task = "lint" },\n  "cargo test",\n]\n'
        self.assertEqual(ft.parse_mise(text), [
            (3, "ci", '{ task = "lint" }', "orchestrator"),
            (4, "ci", "cargo test", None),
        ])

    def test_mise_array_elements_on_one_line_are_each_read(self):
        text = '[tasks.ci]\nrun = [{ task = "lint" }, "cargo test"]\n'
        self.assertEqual(ft.parse_mise(text), [
            (2, "ci", '{ task = "lint" }', "orchestrator"),
            (2, "ci", "cargo test", None),
        ])

    def test_mise_value_it_cannot_read(self):
        self.assertEqual(ft.parse_mise("[tasks.x]\nrun = something\n"),
                         [(2, "x", "something", "?")])

    def test_make(self):
        text = (
            "CARGO := cargo\n"
            "X ?= 1\n"
            ".PHONY: all\n"
            "all: build\n"
            "\t@echo start\n"
            "build:\n"
            "\t-$(CARGO) build \\\n"
            "\t  --release\n"
            "\n"
            "# comment\n"
        )
        self.assertEqual(ft.parse_make(text), [
            (5, "all", "@echo start", None),
            (7, "build", "-$(CARGO) build --release", None),
        ])

    def test_moon(self):
        text = (
            "tasks:\n"
            "  a:\n"
            "    command: \"cargo build\"\n"
            "    args: --release\n"
            "  b:\n"
            "    command: [cargo, test]\n"
            "  c:\n"
            "    command:\n"
            "    - npm\n"
            "    - ci\n"
            "  d:\n"
            "    script: >\n"
            "      go test\n"
            "      ./...\n"
            "fileGroups:\n"
            "  command: [not, a, task]\n"
        )
        self.assertEqual(ft.parse_moon(text), [
            (3, "a", "cargo build", None),
            (6, "b", "cargo test", None),
            (8, "c", "npm ci", None),
            (13, "d", "go test ./...", None),
        ])

    def test_package_json_lines(self):
        text = '{\n  "name": "test",\n  "scripts": {\n    "test": "jest",\n    "b": "tsc"\n  }\n}\n'
        self.assertEqual(ft.parse_package(text), [
            (4, "test", "jest", None),
            (5, "b", "tsc", None),
        ])

    def test_shell_skips_comments_shebang_and_syntax(self):
        text = "#!/bin/sh\n# hi\n\nfi\ncargo build \\\n  --release\n"
        self.assertEqual(ft.parse_shell(text), [(5, None, "cargo build --release", None)])


class Main(unittest.TestCase):
    def run_main(self, *argv):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = ft.main(list(argv))
        return code, out.getvalue(), err.getvalue()

    def test_a_directory_is_walked_and_a_script_named(self):
        with tempfile.TemporaryDirectory() as d:
            os.makedirs(os.path.join(d, "node_modules", "x"))
            with open(os.path.join(d, "node_modules", "x", "package.json"), "w") as f:
                f.write('{"scripts": {"t": "jest"}}')
            os.makedirs(os.path.join(d, "wt"))
            with open(os.path.join(d, "wt", ".git"), "w") as f:
                f.write("gitdir: elsewhere\n")
            with open(os.path.join(d, "wt", "Makefile"), "w") as f:
                f.write("t:\n\tcargo build\n")
            with open(os.path.join(d, "Makefile"), "w") as f:
                f.write("t:\n\tgit status\n")
            with open(os.path.join(d, "run.sh"), "w") as f:
                f.write("cargo build\n")
            code, out, err = self.run_main(d, os.path.join(d, "run.sh"))
        self.assertEqual((code, err), (0, ""))
        lines = out.splitlines()
        self.assertEqual(len(lines), 2, out)
        self.assertTrue(lines[0].endswith("Makefile:2  t  git status  light  -"), lines[0])
        self.assertTrue(lines[1].endswith("run.sh:1  run  cargo build  HEAVY  -j {cpus}"), lines[1])

    def test_only_a_moon_task_goes_without_a_key(self):
        with tempfile.TemporaryDirectory() as d:
            for name, text in (("moon.yml", "tasks:\n  b:\n    command: cargo build\n"),
                               ("Makefile", "b:\n\tcargo build\n")):
                with open(os.path.join(d, name), "w") as f:
                    f.write(text)
            moon, make = (ft.scan(os.path.join(d, n))[0]["suggest"] for n in ("moon.yml", "Makefile"))
        self.assertNotIn("--key", moon)
        self.assertIn("--key", make)


if __name__ == "__main__":
    unittest.main()
