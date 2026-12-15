import json
import os
import subprocess
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory


EXAMPLES = Path(__file__).resolve().parents[1]
COMFORT = EXAMPLES / "building_comfort"


class DriverEvidenceTest(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory(dir="."))).resolve()
        self.art = self.root / "artifacts"

    def test_variant_records_resolved_configuration_before_launch(self):
        # Exercise the production config resolution/patching, stopping at the first service launch.
        stop = self.root / "stop-before-launch"
        stop.write_text("""trap 'case "$BASH_COMMAND" in start_drasi_server|start_test_service) trap - EXIT; exit 0;; esac' DEBUG\n""")
        for variant, bootstrap, rooms_only, selection, queries, ids in (
            ("http_standard", "", "false", "building-comfort-floor-agg", ["building-comfort-floor-agg"],
             ["building-comfort-floor-agg"]),
            ("http_standard", "10k", "true", "", ["building-comfort"], ["building-comfort"]),
            ("http_standard", "10k", "false", "", ["building-comfort", "building-comfort-floor-agg"],
             ["building-comfort", "building-comfort-floor-agg"]),
            ("drasi_lib", "1m", "true", "building-comfort", ["all-rooms", "floor-agg"],
             ["building-comfort", "building-comfort-floor-agg"]),
        ):
            with self.subTest(variant=variant, bootstrap=bootstrap, selection=selection, rooms_only=rooms_only):
                artifact = self.art / variant
                path = artifact / "effective-config.json"
                path.unlink(missing_ok=True)
                result = subprocess.run(["bash", COMFORT / "run_variant.sh"], capture_output=True, text=True,
                    env=dict(os.environ, VARIANT=variant, ARTIFACTS_DIR=str(artifact), WORK_DIR=str(self.root / "work"),
                             BOOTSTRAP_SIZE=bootstrap, BOOTSTRAP_ROOMS_ONLY=rooms_only, QUERIES=selection,
                             DRASI_SERVER_BIN="/usr/bin/false", SERVER_TELEMETRY="off", BASH_ENV=str(stop)), timeout=20)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertTrue(path.is_file(), "resolved configuration not recorded")
                config = json.loads(path.read_text())
                self.assertEqual((config["queries"], config["expected_reaction_ids"]), (queries, ids))
                if variant == "drasi_lib":
                    self.assertEqual(config["test_config"], "ci/drasi_lib/config.json")
                    self.assertEqual(config["model"]["change_count"], 100000)
                    self.assertNotIn("bootstrap_size", config)

    def remote(self, *, source, failure=""):
        # All machine setup, downloads, repository operations and compiles stay offline.
        tools = self.root / "tools"
        tools.mkdir(exist_ok=True)
        for tool, script in {
            "sudo": "exit 0", "rustup": "exit 0", "nproc": "echo 4",
            "awk": 'case "$*" in *"/proc/meminfo"*) echo 4096;; *) exec /usr/bin/awk "$@";; esac',
            "find": 'if [ "$1" = /usr/lib ]; then echo /usr/lib/libjq.so; else exec /usr/bin/find "$@"; fi',
            "curl": '''case "$*" in *metadata/instance*) echo "{}";;
                *) [ "$FAIL" != release ] || exit 22; touch "$DRASI_SERVER_BIN";; esac''',
            "git": '''case "$*" in
                clone*) mkdir -p "$SUITE_WORK_DIR/drasi-server-src"
                        echo 'source = "git+https://github.com/drasi-project/drasi-core#123456789abcdef0"' \
                            > "$SUITE_WORK_DIR/drasi-server-src/Cargo.lock";;
                *drasi-server-src*"rev-parse HEAD") echo abcd1234;;
                *) exit 1;;
            esac''',
            "cargo": '''case "$PWD" in *drasi-server-src) phase=server;; *) phase=service;; esac
                if [ "$FAIL" = "$phase" ]; then
                    echo "error[E0277]: PRIVATE_TOKEN_DO_NOT_STORE" >&2; exit 101
                fi
                mkdir -p target/release
                printf '#!/bin/sh\\necho v1.2.3\\n' > target/release/drasi-server
                chmod +x target/release/drasi-server''',
        }.items():
            path = tools / tool
            path.write_text("#!/bin/sh\n" + script + "\n")
            path.chmod(0o700)
        (self.root / ".cargo").mkdir(exist_ok=True)
        (self.root / ".cargo/env").touch()
        suite = self.root / "e2e-test-framework/examples/building_comfort/dynamic/run_test_suite.sh"
        suite.parent.mkdir(parents=True, exist_ok=True)
        suite.write_text('"$PYTHON" "$META" meta --scenario s --variant v --server-bin "$DRASI_SERVER_BIN" '
                         '--server-dir "${DRASI_SERVER_DIR:-}" --out "$SUITE_ARTIFACTS_DIR/meta.json"\n')
        envfile = self.root / "remote.env"
        envfile.touch()
        return subprocess.run(["bash", COMFORT / "dynamic/run_remote_test.sh", self.root, envfile, self.art],
            cwd=self.root, capture_output=True, text=True, timeout=15,
            env=dict(PATH=f"{tools}:{os.environ['PATH']}", HOME=str(self.root), SUITE_WORK_DIR=str(self.root / "work"),
                     SUITE_ARTIFACTS_DIR=str(self.art), PERF_PROFILE_ID="test", VARIANTS="http_standard",
                     DRASI_SERVER_BIN=str(self.root / "bin/drasi-server"), DRASI_SERVER_REF="main" if source else "",
                     DRASI_SERVER_VERSION="v1.2.3", FAIL=failure, PYTHON=sys.executable,
                     META=str(EXAMPLES / "server_metrics/run_meta.py"), TMPDIR=str(self.root)))

    def test_only_successfully_built_source_labels_copied_binary_and_lock_revision(self):
        for source in (True, False):
            with self.subTest(source=source):
                result = self.remote(source=source)
                self.assertEqual(result.returncode, 0, result.stderr)
                meta = json.loads((self.art / "meta.json").read_text())
                self.assertEqual(meta["drasi_server"]["sha"], "abcd1234" if source else None)
                self.assertEqual((meta["drasi_core"] or {}).get("sha"), "123456789abcdef0" if source else None)
                self.assertFalse((self.art / "build-failure.json").exists())

    def test_cargo_failure_keeps_phase_and_error_code_not_output(self):
        for target, phase in (("server", "server_build"), ("service", "test_service_build")):
            with self.subTest(target=target):
                result = self.remote(source=True, failure=target)
                self.assertEqual(result.returncode, 101, result.stderr)
                self.assertFalse((self.art / "meta.json").exists())
                path = self.art / "build-failure.json"
                self.assertTrue(path.is_file(), "missing private pre-suite build diagnostic")
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)
                self.assertEqual(json.loads(path.read_text()), {"phase": phase, "tool": "cargo", "exit_code": 101,
                                                                "rust_error_code": "E0277"})
                path.unlink()

    def test_release_failure_keeps_exit_code_without_inventing_a_compiler_error(self):
        result = self.remote(source=False, failure="release")
        self.assertEqual(result.returncode, 22)
        self.assertEqual(json.loads((self.art / "build-failure.json").read_text()),
                         {"phase": "server_release", "tool": "curl", "exit_code": 22})
