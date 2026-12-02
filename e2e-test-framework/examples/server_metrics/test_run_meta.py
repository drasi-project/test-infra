import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

RUN_META = str(Path(__file__).with_name("run_meta.py"))
GIT_ENV = {
    "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.com",
    "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@example.com",
}


def git(repo, *args):
    env = {**os.environ, **GIT_ENV}
    return subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True,
                          text=True, env=env).stdout.strip()


def make_repo(path, branch):
    path.mkdir(parents=True)
    git(path, "init", "-q", "-b", branch)
    (path / ".gitignore").write_text("target/\n")
    (path / "README.md").write_text("x\n")
    git(path, "add", ".")
    git(path, "commit", "-q", "-m", "init")
    return git(path, "rev-parse", "HEAD")


def make_binary(path, version="drasi-server 9.9.9"):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"#!/bin/sh\necho '{version}'\n")
    path.chmod(0o755)
    return path


class MetaTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.out = self.root / "meta.json"

    def tearDown(self):
        self.tmp.cleanup()

    def meta(self, *args, env=None):
        run_env = {k: v for k, v in os.environ.items() if k != "RUNNER_LABEL"}
        run_env.update(env or {})
        subprocess.run([sys.executable, RUN_META, "meta", "--out", str(self.out), *args],
                       check=True, capture_output=True, text=True, env=run_env)
        return json.loads(self.out.read_text())

    def test_labels_server_and_core_from_the_checkouts_next_to_the_binary(self):
        server_sha = make_repo(self.root / "drasi-server", "issue-106-server")
        core_sha = make_repo(self.root / "drasi-core", "issue-106-core")
        infra_sha = make_repo(self.root / "test-infra", "collect-server-metrics")
        binary = make_binary(self.root / "drasi-server/target/release/drasi-server")

        meta = self.meta(
            "--server-bin", str(binary), "--repo-root", str(self.root / "test-infra"),
            "--scenario", "building_comfort", "--variant", "http_standard",
            "--config", "persist_index=false", "--config", "query_tuning=10000",
            "--config", "bootstrap_size=",
        )

        self.assertEqual(meta["drasi_server"]["sha"], server_sha)
        self.assertEqual(meta["drasi_server"]["branch"], "issue-106-server")
        self.assertIs(meta["drasi_server"]["dirty"], False)
        self.assertEqual(meta["drasi_server"]["version"], "drasi-server 9.9.9")
        self.assertEqual(meta["drasi_core"]["sha"], core_sha)
        self.assertEqual(meta["drasi_core"]["branch"], "issue-106-core")
        self.assertEqual(meta["test_infra"]["sha"], infra_sha)
        self.assertEqual((meta["scenario"], meta["variant"]), ("building_comfort", "http_standard"))
        self.assertEqual(meta["config"], {"persist_index": False, "query_tuning": 10000, "bootstrap_size": None})

    def test_explicit_dirs_and_refs_win(self):
        make_repo(self.root / "elsewhere/server", "main")
        core_sha = make_repo(self.root / "elsewhere/core", "main")
        binary = make_binary(self.root / "bin/drasi-server")

        meta = self.meta(
            "--server-bin", str(binary), "--server-dir", str(self.root / "elsewhere/server"),
            "--core-dir", str(self.root / "elsewhere/core"), "--server-ref", "my-ref",
            "--scenario", "s", "--variant", "v",
        )

        self.assertEqual(meta["drasi_server"]["branch"], "my-ref")
        self.assertEqual(meta["drasi_core"]["sha"], core_sha)

    def test_dirty_means_tracked_changes(self):
        make_repo(self.root / "drasi-server", "b")
        binary = make_binary(self.root / "drasi-server/target/release/drasi-server")
        (self.root / "drasi-server/untracked-plan.md").write_text("notes\n")
        self.assertIs(self.meta("--server-bin", str(binary), "--scenario", "s", "--variant", "v")
                      ["drasi_server"]["dirty"], False)

        (self.root / "drasi-server/README.md").write_text("edited\n")
        self.assertIs(self.meta("--server-bin", str(binary), "--scenario", "s", "--variant", "v")
                      ["drasi_server"]["dirty"], True)

    def test_core_falls_back_to_the_git_source_in_cargo_lock(self):
        make_repo(self.root / "drasi-server-src", "main")
        binary = make_binary(self.root / "drasi-server-src/target/release/drasi-server")
        (self.root / "drasi-server-src/Cargo.lock").write_text(
            '[[package]]\nname = "drasi-core"\nversion = "0.6.0"\n'
            'source = "git+https://github.com/drasi-project/drasi-core?branch=main#0123456789abcdef0123456789abcdef01234567"\n'
        )

        core = self.meta("--server-bin", str(binary), "--scenario", "s", "--variant", "v")["drasi_core"]

        self.assertEqual(core, {"sha": "0123456789abcdef0123456789abcdef01234567", "branch": "main",
                                "repo": "drasi-project/drasi-core", "from": "Cargo.lock"})

    def test_release_binary_outside_git_has_no_shas(self):
        binary = make_binary(self.root / "download/drasi-server", "drasi-server 0.2.4")

        meta = self.meta("--server-bin", str(binary), "--server-source", "release v0.2.4 (drasi-project/drasi-server)",
                         "--scenario", "s", "--variant", "v")

        self.assertIsNone(meta["drasi_server"]["sha"])
        self.assertEqual(meta["drasi_server"]["source"], "release v0.2.4 (drasi-project/drasi-server)")
        self.assertEqual(meta["drasi_server"]["version"], "drasi-server 0.2.4")
        self.assertIsNone(meta["drasi_core"])

    def test_runner_comes_from_runner_label_when_set(self):
        self.assertEqual(self.meta("--scenario", "s", "--variant", "v",
                                   env={"RUNNER_LABEL": "ubuntu-latest"})["runner"], "ubuntu-latest")
        self.assertRegex(self.meta("--scenario", "s", "--variant", "v")["runner"], r"^local-[a-z]+-\w+$")


class EventTest(unittest.TestCase):
    def test_appends_one_typed_line_per_event(self):
        with tempfile.TemporaryDirectory() as tmp:
            events = Path(tmp) / "events.jsonl"
            before = time.time()
            for args in (["server_started", "pid=4242"],
                         ["load_ended", "how=settle", "last_change_at=1796180299", "approximate=true"]):
                subprocess.run([sys.executable, RUN_META, "event", "--file", str(events), *args], check=True)

            first, second = [json.loads(line) for line in events.read_text().splitlines()]

        self.assertEqual((first["event"], first["pid"]), ("server_started", 4242))
        self.assertGreaterEqual(first["t"], round(before, 3))
        self.assertLessEqual(first["t"], second["t"])
        self.assertEqual(
            {k: second[k] for k in ("event", "how", "last_change_at", "approximate")},
            {"event": "load_ended", "how": "settle", "last_change_at": 1796180299, "approximate": True},
        )


if __name__ == "__main__":
    unittest.main()
