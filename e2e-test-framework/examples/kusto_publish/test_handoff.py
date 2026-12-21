import contextlib
import io
import json
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch

import convert
import handoff
import publish
from fixtures import START, write_artifact, write_json, write_source_summary


ROOT = Path(__file__).resolve().parents[3]
VM = "Standard_D4s_v6"
NAME = f"runs/123/1/{VM}/bundle.zip"
MARKER = "PRIVATE_PAYLOAD_DO_NOT_SHARE"


class HandoffTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(dir=".")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.remote = self.root / "download"
        self.archive = self.root / "bundle.zip"
        self.out = self.root / "artifacts"
        self.labels = self.root / "controller-labels.json"

    def fixture(self, **kw):
        write_artifact(self.remote, **kw)
        shutil.copyfile(self.remote / "workflow-labels.json", self.labels)

    def test_temporary_github_runner_roundtrip_is_manual_only(self):
        self.fixture(variants=("http_standard",))
        name = "runs/123/1/github_ubuntu_latest/bundle.zip"
        labels = dict(json.loads(self.labels.read_text()), vm_size="github_ubuntu_latest",
                      workflow="e2e-building-comfort.yml", perf_profile="github-hosted")
        write_json(self.labels, labels)
        handoff.pack(self.remote, self.labels, self.archive, name, "0")
        handoff.restore(self.archive, self.out, name)
        folder, = self.out.iterdir()
        rows = convert.convert_artifact(folder, "t")
        self.assertEqual(rows["Runs"][0]["RunKey"], "123.1.github_ubuntu_latest.http_standard")
        self.assertTrue(rows["ReactionResults"])
        with self.assertRaises(handoff.HandoffError):
            handoff.read_labels(json.dumps(dict(labels, event_name="schedule")).encode(), name)

    def test_roundtrip_keeps_evidence_not_cache_or_remote_identity(self):
        self.fixture(tracing=True, exit_codes={"http_standard": 1})
        write_json(self.remote / "workflow-labels.json", {"run_id": "999"})
        for path in ["test_ssh", "http_standard/logs/debug.log", "http_standard/server_metrics/env",
                     "http_standard/test_data_cache/private.json", "summary.md"]:
            (self.remote / path).write_text(MARKER)
        handoff.pack(self.remote, self.labels, self.archive, NAME)
        handoff.restore(self.archive, self.out, NAME)
        folder, = self.out.iterdir()
        rows = convert.convert_artifact(folder, "t")
        self.assertEqual([(r["RunKey"], r["Status"], r["TotalRecordsPerSec"]) for r in rows["Runs"]],
                         [(f"123.1.{VM}.drasi_lib", "success", None), (f"123.1.{VM}.http_standard", "failure", None)])
        self.assertEqual(len(rows["Spans"]), 1)
        self.assertTrue(all(rows.values()))
        self.assertFalse(any(MARKER.encode() in p.read_bytes() for p in folder.rglob("*") if p.is_file()))

    def test_attempts_and_missing_vs_empty_variants(self):
        self.fixture(present=())
        (self.remote / "drasi_lib").mkdir()
        for attempt in (1, 2):
            write_json(self.labels, dict(json.loads(self.labels.read_text()), run_attempt=attempt))
            name = f"runs/123/{attempt}/{VM}/bundle.zip"
            handoff.pack(self.remote, self.labels, self.archive, name)
            handoff.restore(self.archive, self.out, name)
            self.archive.unlink()
        self.assertEqual(sorted((r["RunKey"], r["Status"]) for folder in self.out.iterdir()
                                for r in convert.convert_artifact(folder, "t")["Runs"]),
                         [(f"123.{i}.{VM}.{v}", s) for i in (1, 2)
                          for v, s in (("drasi_lib", "failure"), ("http_standard", "not_run"))])

    def test_build_failure_roundtrip_is_private_and_never_ingested(self):
        self.fixture(present=())
        diag = {"phase": "test_service_build", "tool": "cargo", "exit_code": 101, "rust_error_code": "E0277"}
        write_json(self.remote / "build-failure.json", diag)
        (self.remote / "build.log").write_text(MARKER)
        handoff.pack(self.remote, self.labels, self.archive, NAME, exit_code="101")
        handoff.restore(self.archive, self.out, NAME)
        folder, = self.out.iterdir()
        self.assertFalse((folder / "build.log").exists())
        self.assertTrue((folder / "build-failure.json").is_file())
        self.assertEqual(json.loads((folder / "build-failure.json").read_text()), diag)
        rows = convert.convert_artifact(folder, "t")
        self.assertEqual([r["Status"] for r in rows["Runs"]], ["not_run", "not_run"])
        self.assertNotIn("E0277", json.dumps(rows))

    def test_successful_bundle_does_not_include_stale_build_failure(self):
        self.fixture()
        write_json(self.remote / "build-failure.json", {"phase": "server_build", "tool": "cargo", "exit_code": 101})
        handoff.pack(self.remote, self.labels, self.archive, NAME, exit_code="0")
        with zipfile.ZipFile(self.archive) as z:
            self.assertNotIn("build-failure.json", z.namelist())

    def test_only_bounded_structured_diagnostic_can_cross_pack_and_restore(self):
        self.fixture(present=())
        diag = {"phase": "server_build", "tool": "cargo", "exit_code": 101}
        for bad in (diag | {"stderr": MARKER}, diag | {"tool": MARKER}, diag | {"phase": MARKER},
                    diag | {"rust_error_code": "E0001\n" + MARKER}, diag | {"exit_code": True},
                    diag | {"exit_code": 0}, diag | {"tool": "git"}, diag | {"padding": "x"*4096}):
            with self.subTest(fields=bad.keys()):
                path = self.remote / "build-failure.json"
                write_json(path, bad)
                self.archive.unlink(missing_ok=True)
                with self.assertRaises(handoff.HandoffError):
                    handoff.pack(self.remote, self.labels, self.archive, NAME, exit_code="101")
                with zipfile.ZipFile(self.archive, "w") as archive:
                    archive.writestr(handoff.member("workflow-labels.json"), self.labels.read_bytes())
                    archive.writestr(handoff.member("build-failure.json"), path.read_bytes())
                with self.assertRaises(handoff.HandoffError):
                    handoff.restore(self.archive, self.out, NAME)
                self.assertFalse(list(self.out.iterdir()))

    def test_rejects_relabel_links_unapproved_names_and_partial_restore(self):
        self.fixture()
        folder = self.remote / "drasi_lib"
        (folder / "determinism_verdict.json").unlink()
        (folder / "determinism_verdict.json").symlink_to(self.labels)
        with self.assertRaises(ValueError):
            handoff.pack(self.remote, self.labels, self.archive, NAME)
        for path, mode in [("../escape", stat.S_IFREG), ("/absolute", stat.S_IFREG),
                           ("http_standard/logs/drasi-server.log", stat.S_IFLNK),
                           ("test.env", stat.S_IFREG)]:
            with self.subTest(path=path):
                with zipfile.ZipFile(self.archive, "w") as archive:
                    archive.writestr(handoff.member("workflow-labels.json"), self.labels.read_bytes())
                    info = zipfile.ZipInfo(path)
                    info.external_attr = (mode | 0o600) << 16
                    archive.writestr(info, b"")
                with self.assertRaises(ValueError):
                    handoff.restore(self.archive, self.out, NAME)
                self.assertFalse(self.out.exists() and list(self.out.iterdir()))
        with zipfile.ZipFile(self.archive, "w") as archive:
            archive.writestr(handoff.member("workflow-labels.json"), self.labels.read_bytes())
        for name in (NAME.replace("123", "124"), NAME.replace("/1/", "/2/"), NAME.replace("v6", "v3")):
            with self.assertRaises(ValueError):
                handoff.restore(self.archive, self.out, name)

    def test_transfer_validates_prefix_before_azure_and_never_echoes_vendor_body(self):
        with patch.dict(os.environ, KUSTO_STAGE_ACCOUNT="privateacct"), patch.object(subprocess, "run") as az:
            for value in ("0", "0123", "../123", "123\n", "https://other.invalid"):
                with self.assertRaises(ValueError):
                    handoff.download(value, self.out)
            az.assert_not_called()
            for names in ([], [NAME.replace("123", "1234")], [NAME.replace("/1/", "/../")],
                          [NAME.replace("bundle.zip", "partial.zip")]):
                az.return_value = subprocess.CompletedProcess([], 0, json.dumps(names).encode(), b"")
                with self.assertRaises(ValueError):
                    handoff.download("123", self.out)
            az.return_value = subprocess.CompletedProcess([], 1, MARKER.encode(), MARKER.encode())
            output = io.StringIO()
            with contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
                self.assertNotEqual(handoff.main(["download", "123", str(self.out)]), 0)
            self.assertIn("::warning::", output.getvalue())
            self.assertNotIn(MARKER, output.getvalue())

    def test_public_failure_summary_keeps_metrics_and_digest_not_private_text(self):
        self.fixture()
        folder = self.remote / "http_standard"
        path = folder / "final_reaction_state__building-comfort.json"
        state = json.loads(path.read_text())
        observer = state["reaction_observer"]
        observer.update(error_message=MARKER, status=MARKER)
        digest = "12" * 32
        observer["logger_results"][0]["summary"]["sha256"] = digest
        write_json(path, state)
        (folder / "logs").mkdir()
        (folder / "logs/drasi-server.log").write_text(f"Version: {MARKER}\n")
        output = self.root / "public.json"
        result = subprocess.run([sys.executable, ROOT / ".github/scripts/emit_summary.py", "--shareable-azure",
                                 "--variant", "http_standard", "--scenario", "building_comfort", "--job-status",
                                 "failure", "--artifacts", folder, "--output", output],
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn(MARKER, result.stdout + result.stderr + output.read_text())
        doc = json.loads(output.read_text())
        self.assertEqual(doc["status"], "failure")
        self.assertEqual(doc["totals"]["records_per_sec"], 10)
        self.assertEqual(doc["reactions"][0]["sha256"], digest)
        self.assertEqual(doc["reactions"][0]["status"], "Error")

    def test_completed_test_cannot_silently_stage_absent_or_partial_results(self):
        self.fixture(present=("drasi_lib",))
        with self.assertRaises(ValueError):
            handoff.pack(self.remote, self.labels, self.archive, NAME, exit_code="0")
        (self.remote / "http_standard").mkdir()
        self.archive.unlink(missing_ok=True)
        with self.assertRaises(ValueError):
            handoff.pack(self.remote, self.labels, self.archive, NAME, exit_code="0")

    def test_upload_is_create_only_and_duplicate_requires_matching_digest(self):
        import hashlib
        self.fixture()
        handoff.pack(self.remote, self.labels, self.archive, NAME)
        digest = hashlib.sha256(self.archive.read_bytes()).hexdigest().encode()
        with patch.dict(os.environ, KUSTO_STAGE_ACCOUNT="privateacct"), patch.object(subprocess, "run") as az:
            for existing in (b"other", digest):
                az.side_effect = [subprocess.CompletedProcess([], 1), subprocess.CompletedProcess([], 0, existing)]
                if existing != digest:
                    with self.assertRaises(ValueError):
                        handoff.upload(self.archive, NAME)
                else:
                    handoff.upload(self.archive, NAME)
                args = az.call_args_list[-2].args[0]
                for flag, value in (("--if-none-match", "*"), ("--overwrite", "false"), ("--auth-mode", "login"),
                                    ("--account-name", "privateacct"), ("--container-name", "perf-runs")):
                    self.assertEqual(args[args.index(flag) + 1], value)

    def test_replay_fetches_only_original_prefix_and_warns_for_missing_scheduled_vm(self):
        self.fixture(tracing=True)
        objects = {}
        for attempt, vm in ((1, VM), (2, VM), (1, "Standard_D4s_v3"), (1, "Standard_F4as_v7")):
            name = f"runs/123/{attempt}/{vm}/bundle.zip"
            write_json(self.labels, dict(json.loads(self.labels.read_text()), run_attempt=attempt, vm_size=vm,
                                         event_name="schedule"))
            handoff.pack(self.remote, self.labels, self.archive, name)
            objects[name] = self.archive.read_bytes()
            self.archive.unlink()

        def fake_az(argv, **kwargs):
            flag = lambda name: argv[argv.index(name) + 1]
            self.assertEqual((flag("--auth-mode"), flag("--account-name")), ("login", "privateacct"))
            if argv[3] == "list":
                self.assertEqual(flag("--prefix"), "runs/123/")
                return subprocess.CompletedProcess([], 0, json.dumps(list(objects)))
            self.assertEqual(argv[3], "download")
            Path(flag("--file")).write_bytes(objects[flag("--name")])
            return subprocess.CompletedProcess([], 0)

        with patch.dict(os.environ, KUSTO_STAGE_ACCOUNT="privateacct", GITHUB_RUN_ATTEMPT="99"), \
                patch.object(subprocess, "run", fake_az):
            handoff.download("123", self.out)
            self.assertFalse(list(self.out.rglob("requests.jsonl.gz")))
            self.assertEqual({p.name for p in self.out.iterdir()},
                             {"123.1.Standard_D4s_v3", f"123.1.{VM}", f"123.2.{VM}", "123.1.Standard_F4as_v7"})
            objects.pop("runs/123/1/Standard_D4s_v3/bundle.zip")
            partial = self.root / "partial"
            output = io.StringIO()
            with contextlib.redirect_stdout(output):
                handoff.download("123", partial)
                spool = self.root / "spool"
                self.assertEqual(publish.main(["--dry-run", "--artifacts", str(partial), "--out", str(spool)]), 0)
            self.assertRegex(output.getvalue(), r"::warning::[^\n]*Standard_D4s_v3")
            self.assertEqual({json.loads(path.read_text())["RunKey"] for path in spool.glob("*/Runs.jsonl")},
                             {f"123.{identity}.{variant}" for identity in
                              (f"1.{VM}", f"2.{VM}", "1.Standard_F4as_v7")
                              for variant in ("drasi_lib", "http_standard")})

    def test_source_summaries_survive_the_handoff(self):
        self.fixture()  # drasi_lib + http_standard
        kept = [write_source_summary(self.remote / "http_standard", start_ns=START - 500_000_000,
                                     end_ns=START + 9_500_000_000, cache="test_data_cache/test_runs/repo.test.run"),
                write_source_summary(self.remote / "drasi_lib", start_ns=START - 500_000_000,
                                     end_ns=START + 9_500_000_000)]
        log = self.remote / "http_standard/test_data_cache/sources/facilities-db/source_change_log/log_0.jsonl"
        log.parent.mkdir(parents=True)
        log.write_text(MARKER)
        handoff.pack(self.remote, self.labels, self.archive, NAME)
        handoff.restore(self.archive, self.out, NAME)
        folder, = self.out.iterdir()
        for path in kept:
            self.assertEqual((folder / path.relative_to(self.remote)).read_bytes(), path.read_bytes())
        self.assertFalse(any(MARKER.encode() in p.read_bytes() for p in folder.rglob("*") if p.is_file()))


class WorkflowTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        def load(name):
            return json.loads(subprocess.check_output(
                ["ruby", "-ryaml", "-rjson", "-e", "puts JSON.generate(YAML.load_file(ARGV[0]))",
                 ROOT / f".github/workflows/{name}.yml"]))
        cls.benchmark = load("building-comfort-azure")
        cls.suite = load(Path(cls.benchmark["jobs"]["test"]["uses"]).stem)
        cls.publisher = load("publish-kusto")
        cls.smoke = load("e2e-building-comfort")["jobs"]["kusto-test"]
        cls.steps = {s["name"]: s for s in cls.suite["jobs"]["test"]["steps"]}
        cls.steps.update({s["name"]: s for s in cls.publisher["jobs"]["publish"]["steps"] if "name" in s})
        cls.steps.update({s["name"]: s for s in cls.publisher["jobs"]["resolve"]["steps"]})

    def setUp(self):
        tmp = tempfile.TemporaryDirectory(dir=".")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.data = self.root / "remote"
        for cmd in ("az", "curl", "ssh", "scp", "sftp"):
            (self.root / cmd).write_text("#!/bin/sh\nexit 9\n")
            (self.root / cmd).chmod(0o700)
        self.env = dict(PATH=f"{self.root}:{os.environ['PATH']}", PYTHONDONTWRITEBYTECODE="1", RUNNER_TEMP=str(self.root),
                        GITHUB_ENV=str(self.root / "env"), GITHUB_OUTPUT=str(self.root / "outputs"),
                        GITHUB_STEP_SUMMARY=str(self.root / "summary"), LOCAL_ARTIFACTS_DIR=str(self.data),
                        GITHUB_RUN_ID="1", GITHUB_RUN_ATTEMPT="1", GITHUB_SHA="a"*40, GITHUB_REF_NAME="main",
                        GITHUB_SERVER_URL="https://github.com", GITHUB_REPOSITORY="drasi-project/test-infra",
                        GITHUB_EVENT_NAME="workflow_dispatch", VM_SIZE=VM)

    def recovery_smoke(self, driver_script, **env):
        step = next(s for s in self.smoke["steps"] if s.get("name") == "Run private Building Comfort test")
        driver = self.root / "recovery-infra/e2e-test-framework/examples/building_comfort"
        base = driver / "dynamic/base"
        base.mkdir(parents=True)
        (base / "drasi_server.empty.yaml").write_text("port: 8080\n")
        (driver / "run_variant.sh").write_text(driver_script)
        examples = self.root / "test-infra/e2e-test-framework/examples"
        examples.mkdir(parents=True)
        (examples / "server_metrics").symlink_to(ROOT / "e2e-test-framework/examples/server_metrics")
        artifacts = self.root / "suite/http_standard"
        env = dict(self.env, GITHUB_WORKSPACE=str(self.root), BENCHMARK_ROOT="recovery-infra",
                   VM_SIZE="github_ubuntu_latest", VARIANT="http_standard", ARTIFACTS_DIR=str(artifacts),
                   QUERIES="building-comfort building-comfort-floor-agg", DRASI_SERVER_BIN="/bin/false",
                   DRASI_SERVER_REF="recovery", TEST_CORE_REF="recovery", CORE_SHA="b"*40,
                   BENCHMARK_SHA="c"*40, METRICS_ENDPOINT="http://127.0.0.1:0/metrics", **env)
        result = subprocess.run(["bash", "-ec", step["run"]], cwd=self.root / "test-infra", env=env,
                                capture_output=True, text=True, check=True)
        return result, artifacts, env

    def test_recovery_smoke_uses_matching_driver_and_keeps_failure_evidence(self):
        result, artifacts, env = self.recovery_smoke('echo private; exit 7\n')
        self.assertNotIn("private", result.stdout)
        self.assertEqual(json.loads((artifacts.parent / "suite-results.jsonl").read_text())["exit_code"], 7)
        self.assertEqual(json.loads((artifacts / "effective-config.json").read_text())["expected_reaction_ids"],
                         env["QUERIES"].split())
        labels = json.loads((self.root / "labels.json").read_text())
        self.assertEqual((labels["inputs"]["benchmark_sha"], labels["inputs"]["tracing"]), ("c"*40, "off"))
        self.assertIs(json.loads((artifacts / "server_metrics/meta.json").read_text())["config"]["tracing"], False)

    def test_traced_recovery_smoke_publishes_spans(self):
        from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest

        request = ExportTraceServiceRequest()
        request.resource_spans.add().scope_spans.add().spans.add(
            name="query.process", trace_id=b"t" * 16, span_id=b"s" * 8,
            start_time_unix_nano=START, end_time_unix_nano=START + 1_000_000)
        body = self.root / "export.bin"
        body.write_bytes(request.SerializeToString())
        # A stand-in server: it needs the tracing block in its config and exports to the receiver.
        driver = (
            'cfg="$(dirname "$0")/dynamic/base/drasi_server.empty.yaml"\n'
            "grep -qx '    sampleRatio: 0.01' \"$cfg\" || exit 3\n"
            'port=$(cat "$ARTIFACTS_DIR/server_traces/receiver.port") || exit 4\n'
            'python3 -c "import sys, urllib.request as u; u.urlopen(u.Request('
            "f'http://127.0.0.1:{sys.argv[1]}/v1/traces', data=open(sys.argv[2], 'rb').read(), "
            "headers={'Content-Type': 'application/x-protobuf'}), timeout=5).read()\" \"$port\" \"$SPANS_BODY\"\n")
        _, artifacts, _ = self.recovery_smoke(driver, KUSTO_TRACING="0.01", SERVER_TRACING="on",
                                              TRACE_SAMPLE_RATIO="0.01", TRACE_RECEIVER_PORT="0",
                                              SPANS_BODY=str(body))
        self.assertEqual(json.loads((artifacts.parent / "suite-results.jsonl").read_text())["exit_code"], 0)
        labels = self.root / "labels.json"
        self.assertEqual(json.loads(labels.read_text())["inputs"]["tracing"], "0.01")
        name = "runs/1/1/github_ubuntu_latest/bundle.zip"
        archive, out = self.root / "bundle.zip", self.root / "restored"
        handoff.pack(self.root / "suite", labels, archive, name, "0")
        handoff.restore(archive, out, name)
        rows = convert.convert_artifact(next(out.iterdir()), "t")
        run, = rows["Runs"]
        self.assertEqual((run["Tracing"], run["TraceSampleRatio"], run["SpansReceived"]), (True, 0.01, 1))
        self.assertEqual([s["Name"] for s in rows["Spans"]], ["query.process"])

    def step(self, name, *, pre="", ok=True, **env):
        command = [sys.executable, "-c"] if self.steps[name].get("shell") == "python" else ["bash", "-ec"]
        result = subprocess.run([*command, pre + "\n" + self.steps[name]["run"]], cwd=ROOT, text=True,
                                capture_output=True, env=self.env | env)
        if ok:
            self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        return result

    def test_resolved_workflow_labels_and_remote_trace_settings(self):
        resolve = "Resolve test inputs"
        env = dict.fromkeys(self.steps[resolve]["env"], "")
        env.update(V_DRASI_LIB="true", V_HTTP_STD="true", IN_PERSIST_INDEX="true")
        for event, choice, want, ratio in (("schedule", "1.0", "off", "0.01"),
                                           ("workflow_dispatch", "0.1", "on", "0.1")):
            with self.subTest(event=event):
                self.env["GITHUB_EVENT_NAME"] = event
                self.step(resolve, **(env | {"IN_TRACING": choice}))
                resolved = dict(line.split("=", 1) for line in (self.root / "env").read_text().splitlines())
                self.env.update(resolved)
                self.step("Write workflow labels")
                labels = json.loads((self.data / "workflow-labels.json").read_text())
                expected = write_artifact(self.root / "fixture")
                template = json.loads((expected / "workflow-labels.json").read_text())
                self.assertEqual(labels.keys(), template.keys())
                self.assertEqual(labels["inputs"].keys(), template["inputs"].keys())
                self.assertEqual(labels["inputs"]["tracing"], "off" if want == "off" else ratio)
                self.assertIs(labels["inputs"]["persist_index"], True)
                self.assertEqual((labels["variants"], labels["queries"], labels["run_attempt"], labels["os_disk_size_gb"]),
                                 (["drasi_lib", "http_standard"], template["queries"], 1, 128))
                shutil.copyfile(self.data / "workflow-labels.json", expected / "workflow-labels.json")
                keys = [r["RunKey"] for r in convert.convert_artifact(expected, "t")["Runs"]]
                self.assertEqual(keys, [f"1.1.{VM}.drasi_lib", f"1.1.{VM}.http_standard"])
                self.step("Package test workspace", pre="git() { return 0; }", REMOTE_ROOT="/opt/drasi-test",
                          KUSTO_CLIENT_ID=MARKER)
                remote = (self.root / "test.env").read_text()
                self.assertIn(f"SERVER_TRACING={want}\nTRACE_SAMPLE_RATIO={ratio}\n", remote)
                self.assertNotIn(MARKER, remote)
        self.assertNotEqual(self.step(resolve, ok=False, **(env | {"IN_TRACING": "invalid"})).returncode, 0)

    def test_exact_stage_and_publish_gates(self):
        for event, flag, enabled in (("schedule", "", False), ("schedule", "TRUE", False),
                                     ("schedule", "true", True), ("workflow_dispatch", "", True),
                                     ("pull_request", "true", False)):
            self.env.update(GITHUB_EVENT_NAME=event, SCHEDULE_GATE=flag)
            out = self.root / "outputs"
            out.write_text("")
            self.step("Check private staging", ACCOUNT="account", CLIENT="id", TENANT="id", CLEANUP="success",
                      LABELS="success", BENCHMARK="success", DOWNLOAD="success")
            self.assertEqual("stage=true" in out.read_text(), enabled)
        self.env["GITHUB_EVENT_NAME"] = "workflow_dispatch"
        out.write_text("")
        absent = self.step("Check private staging", ACCOUNT="", CLIENT="", TENANT="", CLEANUP="success",
                           LABELS="success", BENCHMARK="success", DOWNLOAD="success")
        self.assertIn("::notice::", absent.stdout)
        self.assertNotIn("stage=true", out.read_text())
        for overrides in ({"CLEANUP": "failure"}, {"DOWNLOAD": "failure"}, {"CLIENT": ""}):
            (self.root / "outputs").write_text("")
            args = dict(ACCOUNT="acct", CLIENT="id", TENANT="id", CLEANUP="success",
                        LABELS="success", BENCHMARK="success", DOWNLOAD="success")
            result = self.step("Check private staging", ok=False, **(args | overrides))
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("::warning::", result.stdout)
            self.assertNotIn("stage=true", (self.root / "outputs").read_text())

    def test_callable_run_id_is_optional_and_isolated_from_dispatch_text(self):
        triggers = self.publisher["true"]
        override = (triggers["workflow_call"] or {}).get("inputs", {}).get("run_id", {})
        self.assertEqual((override.get("type"), override.get("default"), override.get("required", False)),
                         ("number", 0, False))
        self.assertEqual(triggers["workflow_dispatch"]["inputs"]["run_id"]["type"], "string")
        # A called workflow retains its caller's workflow_ref even for workflow_dispatch.
        # For a direct dispatch, the expression must short-circuit before reading inputs.run_id.
        source = self.steps["Validate original run before approval"]["env"]["REQUESTED_RUN"]
        self.assertEqual(" ".join(source.split()), "${{ startsWith(github.workflow_ref, "
                         "format('{0}/.github/workflows/publish-kusto.yml@', github.repository)) "
                         "&& 'dispatch' || inputs.run_id }}")
        self.assertEqual(str(self.publisher).count("inputs.run_id"), 1)

    def test_only_validated_original_id_reaches_protected_job(self):
        resolve = self.publisher["jobs"].get("resolve", {})
        self.assertEqual(resolve.get("permissions"), {})
        self.assertNotIn("environment", resolve)
        validate, = resolve["steps"]
        path = self.root / "event.json"
        out = self.root / "outputs"
        blob_args = self.root / "blob-args"
        (self.root / "python").symlink_to(sys.executable)
        (self.root / "az").write_text('#!/bin/sh\nprintf "%s\\n" "$@" > "$RUNNER_TEMP/blob-args"\nexit 9\n')
        repo = self.env["GITHUB_REPOSITORY"]
        for requested, event, inputs, flag, expected, ok in (
                ("dispatch", "workflow_dispatch", {"run_id": "9007199254740993"}, "", "9007199254740993", True),
                ("dispatch", "workflow_dispatch", {}, "", None, False),
                ("0", "workflow_dispatch", {"run_id": "789"}, "", "1", True),
                ("456", "workflow_dispatch", {"run_id": "789"}, "", "456", True),
                ("0", "schedule", {}, "true", "1", True),
                ("456", "schedule", {}, "true", "456", True),
                ("456", "schedule", {}, "TRUE", None, True),
                *((value, "workflow_dispatch", {}, "", None, False)
                  for value in ("-1", "1.5", "9007199254740992")),
                *(("dispatch", "workflow_dispatch", {"run_id": value}, "", None, False)
                  for value in ("", "0", "0123", 123, "123\n", f"https://{MARKER}", f"1\nrun_id={MARKER}"))):
            with self.subTest(requested=requested, event=event, inputs=inputs, flag=flag):
                workflow = "publish-kusto" if requested == "dispatch" else "building-comfort-azure"
                out.write_text("")
                write_json(path, {"inputs": inputs} if event != "schedule" else {})
                result = self.step(validate["name"], GITHUB_EVENT_NAME=event, GITHUB_EVENT_PATH=str(path),
                                   GITHUB_WORKFLOW_REF=f"{repo}/.github/workflows/{workflow}.yml@refs/heads/main",
                                   REQUESTED_RUN=requested, SCHEDULE_GATE=flag, ok=False)
                self.assertEqual(result.returncode == 0, ok, result.stderr)
                self.assertNotIn(MARKER, result.stdout + result.stderr)
                self.assertEqual(out.read_text().splitlines(), [] if expected is None else [f"run_id={expected}"])
                if expected is not None:
                    original = out.read_text().strip().removeprefix("run_id=")
                    self.step("Restore original private bundles", ORIGINAL_RUN=original, KUSTO_STAGE_ACCOUNT="account",
                              ok=False)
                    args = blob_args.read_text().splitlines()
                    self.assertEqual(args[args.index("--prefix") + 1], f"runs/{expected}/")
                    blob_args.unlink()
        self.assertEqual(resolve["outputs"]["run_id"], "${{ steps.validate.outputs.run_id }}")
        publish = self.publisher["jobs"]["publish"]
        self.assertEqual(publish["needs"], "resolve")
        self.assertEqual(publish["concurrency"]["group"], "kusto-original-run-${{ needs.resolve.outputs.run_id }}")
        restore = self.steps["Restore original private bundles"]
        self.assertEqual(restore["env"]["ORIGINAL_RUN"], "${{ needs.resolve.outputs.run_id }}")

    def test_failure_logs_summary_and_only_public_upload(self):
        variant = "http_standard"
        write_artifact(self.data, variants=(variant,), exit_codes={variant: 19})
        path = self.data / variant / "final_reaction_state__building-comfort.json"
        state = json.loads(path.read_text())
        state["reaction_observer"]["error_message"] = MARKER
        write_json(path, state)
        (self.data / "summary.md").write_text(MARKER)
        self.env.update(SSH_PRIVATE_KEY="unused", ADMIN_USERNAME="user", VM_PUBLIC_IP="unused", REMOTE_ROOT="root",
                        VARIANTS=variant)
        remote = self.step("Run test", pre=f"ssh() {{ echo {MARKER}; echo {MARKER} >&2; return 19; }}")
        self.assertNotIn(MARKER, remote.stdout + remote.stderr)
        self.assertIn("TEST_EXIT_CODE=19", (self.root / "env").read_text())
        verify = self.step("Verify test result", ok=False, TEST_EXIT_CODE="19")
        self.assertEqual(verify.returncode, 19)
        self.assertIn("build-failure.json", verify.stderr)
        logs = self.step("Build result summaries")
        self.assertNotIn(MARKER, logs.stdout + logs.stderr)
        self.step("Publish test summary", SUMMARY_OUTCOME="success")
        summary = (self.root / "summary").read_text()
        self.assertNotIn(MARKER, summary)
        self.assertIn("| http_standard | failure | pass | 100 | 10", summary)
        for workflow in (self.benchmark, self.publisher):
            self.assertFalse({"pull_request", "pull_request_target"} & workflow.get("on", workflow.get("true")).keys())
        uploads = [s for s in self.steps.values() if s.get("uses", "").startswith("actions/upload-artifact@")]
        self.assertEqual(len(uploads), 1)
        pattern = uploads[0]["with"]["path"].replace("${{ runner.temp }}/", "").replace("${{ matrix.vm_size }}", VM)
        uploaded = list(self.root.glob(pattern))
        self.assertEqual(uploaded, [self.root / "public-summary" / f"building_comfort__{variant}__{VM}.json"])
        self.assertNotIn(MARKER, uploaded[0].read_text())
        # A failed summary builder must not render a leftover or half-written record.
        write_json(uploaded[0], {"dimensions": {"variant": MARKER}})
        self.step("Publish test summary", SUMMARY_OUTCOME="failure")
        self.assertNotIn(MARKER, (self.root / "summary").read_text())

    def test_failed_variant_cannot_expose_partial_or_stale_output_or_hide_its_sibling(self):
        variants = ("drasi_lib", "http_standard")
        write_artifact(self.data, variants=variants)
        public = self.root / "public-summary"
        public.mkdir()
        (public / f"building_comfort__grpc_adaptive__{VM}.json").write_text(MARKER)
        # Simulate the builder failing after opening/writing its output.
        builder = '''
          python3() {
            if [[ "$*" == *"--variant drasi_lib "* ]]; then
              printf '%s' "$PRIVATE" > "${@: -1}"
              if compgen -G "$RUNNER_TEMP/public-summary/building_comfort__drasi_lib__*.json" >/dev/null; then
                touch "$RUNNER_TEMP/partial-was-public"
              fi
              echo "$PRIVATE" >&2
              return 19
            fi
            command python3 "$@"
          }
        '''
        result = self.step("Build result summaries", pre=builder, VARIANTS=" ".join(variants), PRIVATE=MARKER)
        self.assertIn("::warning::", result.stdout)
        self.assertNotIn(MARKER, result.stderr + result.stdout)
        self.assertFalse((self.root / "partial-was-public").exists())
        published, = public.glob("building_comfort__*.json")
        self.assertEqual(json.loads(published.read_text())["dimensions"]["variant"], "http_standard")
        self.step("Publish test summary", SUMMARY_OUTCOME="success")
        summary = (self.root / "summary").read_text()
        self.assertIn("| http_standard | success |", summary)
        self.assertNotIn(MARKER, summary)

    def test_resource_lock_encloses_matrix_but_not_approval(self):
        self.assertNotIn("concurrency", self.benchmark)
        call = self.benchmark["jobs"]["test"]
        self.assertEqual(call["concurrency"], {"group": "azure-resource-group-drasi-e2e-test-infra",
                                               "cancel-in-progress": False})
        self.assertNotIn("strategy", call)
        self.assertNotIn("if", call)  # Forks and tags can still use their own test-tenant credentials.
        self.assertEqual(set(call["secrets"]), {"AZURE_CLIENT_ID", "AZURE_TENANT_ID", "AZURE_SUBSCRIPTION_ID"})
        matrix = self.suite["jobs"]["test"]
        self.assertNotIn("if", matrix)
        self.assertNotIn("concurrency", self.suite)
        self.assertNotIn("concurrency", matrix)
        self.assertEqual((matrix["strategy"]["max-parallel"], matrix["strategy"]["fail-fast"]), (1, False))
        self.assertEqual(matrix["timeout-minutes"], 360)
        inputs = self.benchmark["true"]["workflow_dispatch"]["inputs"]
        self.assertEqual(len(inputs), 23)
        expressions = str(self.steps["Resolve test inputs"]["env"]) + str(matrix["strategy"]["matrix"])
        for key in inputs:
            self.assertIn(f"github.event.inputs.{key}", expressions)

    def test_only_private_jobs_require_staging_configuration_and_trusted_ref(self):
        private_call = self.benchmark["jobs"]["publish-kusto"]
        validation = self.publisher["jobs"]["resolve"]
        stage = self.steps["Check private staging"]
        for predicate in ("github.repository == 'drasi-project/test-infra'", "github.ref_type == 'branch'"):
            for entry in (private_call, validation, stage):
                self.assertIn(predicate, entry["if"].split(" && "))
        for entry in (private_call, validation):
            self.assertIn("vars.KUSTO_STAGE_ACCOUNT != ''", entry["if"].split(" && "))
        for var in ("CLIENT_ID", "TENANT_ID"):
            self.assertIn(f"vars.KUSTO_STAGE_{var} != ''", private_call["if"].split(" && "))
            self.assertNotIn(f"vars.KUSTO_STAGE_{var}", validation["if"])
        self.assertEqual(self.publisher["jobs"]["publish"]["environment"], "kusto")
        self.assertEqual(self.publisher["jobs"]["publish"]["if"], "needs.resolve.outputs.run_id != ''")
        self.step("Check publisher config", CLUSTER="https://cluster.example", DATABASE="perf", ACCOUNT="account")
        self.assertEqual((self.root / "outputs").read_text(), "enabled=true\n")

    def test_logins_use_distinct_identities_on_the_controller(self):
        logins = [s for s in self.steps.values() if s.get("uses") == "azure/login@v3"]
        self.assertEqual(len(logins), 3)
        provision, stage, publish = logins
        self.assertEqual(provision["with"], {f"{key}-id": "${{ secrets.AZURE_%s_ID }}" % key.upper()
                                             for key in ("client", "tenant", "subscription")})
        self.assertEqual(stage["with"], {"client-id": "${{ vars.KUSTO_STAGE_CLIENT_ID }}",
                                         "tenant-id": "${{ vars.KUSTO_STAGE_TENANT_ID }}",
                                         "allow-no-subscriptions": True})
        self.assertEqual(publish["with"], {"client-id": "${{ secrets.KUSTO_CLIENT_ID }}",
                                           "tenant-id": "${{ secrets.KUSTO_TENANT_ID }}",
                                           "allow-no-subscriptions": True})
        self.assertLess(list(self.steps).index("Delete per-run Azure resources"), list(self.steps).index(stage["name"]))
        self.assertIn(f"steps.{stage['id']}.outcome == 'success'", self.steps["Stage private publisher inputs"]["if"])
