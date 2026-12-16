"""Transfer one immutable, data-only ZIP per original benchmark attempt and VM."""

import argparse
import gzip
import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path


VMS = {"Standard_D4s_v3", "Standard_D4s_v6", "Standard_F4as_v7"}
# TEMPORARY: never count a manual GitHub smoke test as a scheduled Azure SKU.
SMOKE_RUNNER = "github_ubuntu_latest"
VARIANTS = {"drasi_lib", "http_standard", "http_adaptive", "grpc_standard", "grpc_adaptive"}
REACTION = r"building-comfort(?:-floor-agg)?"
ROOT_FILES = {"suite-results.json", "suite-results.jsonl", "suite-results.jsonl.gz",
              "environment-metadata.json", "plugin-manifest.json"}
SERVER_FILES = {"server_metrics/meta.json", "server_metrics/summary.json", "logs/drasi-server.log",
                *(f"server_metrics/{name}.jsonl{ext}" for name in ("samples", "events") for ext in ("", ".gz"))}
PERF_FILE = re.compile(r"test_data_cache/(?:test_runs/[a-zA-Z0-9_][a-zA-Z0-9_.-]*/)?reactions/"
                       + REACTION + r"/output_log/performance_metrics/performance_metrics_[0-9]+(?:_[0-9]+)?\.json")
SOURCE_FILE = re.compile(r"test_data_cache/(?:test_runs/[a-zA-Z0-9_][a-zA-Z0-9_.-]*/)?sources/"
                         r"[a-zA-Z0-9_][a-zA-Z0-9_.-]*/test_run_summary\.json")
LABELS = "workflow-labels.json"
BUILD_FAILURE = "build-failure.json"
BUILD_STEPS = (("dependencies", "apt-get"), ("dependencies", "libjq"), ("toolchain", "rustup"),
               ("setup", "metadata"), ("server_checkout", "git"), ("server_build", "cargo"),
               ("server_install", "install"), ("server_release", "curl"), ("test_service_build", "cargo"))
POSITIVE = r"[1-9][0-9]{0,18}"


class HandoffError(ValueError):
    """Only these controller-authored messages may be logged."""


def identity(name):
    match = re.fullmatch(rf"runs/({POSITIVE})/({POSITIVE})/([A-Za-z0-9_]+)/bundle\.zip", name)
    if not match or match[3] not in VMS | {SMOKE_RUNNER}:
        raise HandoffError("Unexpected Blob path; inspect the original run prefix privately")
    return match[1], int(match[2]), match[3]


def read_labels(raw, name):
    run, attempt, vm = identity(name)
    if len(raw) > 65536:
        raise HandoffError("Invalid workflow labels")
    labels = json.loads(raw)
    if not (type(labels) is dict and type(labels.get("schema_version")) is int and labels["schema_version"] == 1
            and labels.get("run_id") == run and type(labels.get("run_attempt")) is int
            and labels["run_attempt"] == attempt and labels.get("vm_size") == vm
            and labels.get("event_name") in ("schedule", "workflow_dispatch")):
        raise HandoffError("Workflow labels do not identify the original benchmark bundle")
    variants = labels.get("variants")
    if vm == SMOKE_RUNNER and (labels["event_name"] != "workflow_dispatch"
                               or labels.get("workflow") != "e2e-building-comfort.yml"
                               or variants != ["http_standard"]):
        raise HandoffError("Unexpected GitHub smoke test labels")
    if not isinstance(variants, list) or not variants or any(v not in VARIANTS for v in variants) or \
            len(set(variants)) != len(variants):
        raise HandoffError("Invalid selected variants in workflow labels")
    return labels


def allowed(name, labels):
    if name in ROOT_FILES or name in (LABELS, BUILD_FAILURE):
        return True
    variant, sep, path = name.partition("/")
    if not sep or variant not in labels["variants"]:
        return False
    if path in ("", "determinism_verdict.json", "effective-config.json") or re.fullmatch(f"final_reaction_state__{REACTION}\\.json", path):
        return True
    if PERF_FILE.fullmatch(path) or SOURCE_FILE.fullmatch(path):
        return True
    return variant != "drasi_lib" and (path in SERVER_FILES or (
        labels["event_name"] == "workflow_dispatch" and labels["inputs"]["tracing"] in ("0.01", "0.1", "1.0")
        and path in ("server_traces/requests.jsonl", "server_traces/requests.jsonl.gz")))


def regular(path):
    s = path.lstat()
    if not stat.S_ISREG(s.st_mode) or s.st_nlink != 1:
        raise HandoffError("Refusing a linked or non-regular input")


def build_diagnostic(stream):
    raw = stream.read(513)
    try:
        data = json.loads(raw) if len(raw) <= 512 else None
    except ValueError:
        data = None
    if (not isinstance(data, dict) or set(data) - {"phase", "tool", "exit_code", "rust_error_code"}
            or (data.get("phase"), data.get("tool")) not in BUILD_STEPS
            or type(data.get("exit_code")) is not int or not 1 <= data["exit_code"] <= 255
            or ("rust_error_code" in data and not (data["tool"] == "cargo"
                and isinstance(data["rust_error_code"], str) and re.fullmatch(r"E[0-9]{4}", data["rust_error_code"])))):
        raise HandoffError("Invalid private build diagnostic")
    # Never relay the original bytes, including duplicate JSON keys or noncanonical strings.
    return (json.dumps(data, sort_keys=True, separators=(",", ":")) + "\n").encode()


def member(name, directory=False):
    info = zipfile.ZipInfo(name)  # Fixed timestamps/permissions make identical retries byte-identical.
    info.create_system = 3
    info.external_attr = ((stat.S_IFDIR | 0o700) if directory else (stat.S_IFREG | 0o600)) << 16
    if not directory and not name.endswith(".gz"):
        info.compress_type = zipfile.ZIP_DEFLATED
    return info


def pack(root, controller_labels, archive, name, exit_code=None):
    if not stat.S_ISDIR(root.lstat().st_mode):
        raise HandoffError("Private input directory unavailable")
    regular(controller_labels)
    raw = controller_labels.read_bytes()
    labels = read_labels(raw, name)
    # Never use the copy from the remote tree, even if it looks valid.
    with zipfile.ZipFile(archive, "x") as z:
        z.writestr(member(LABELS), raw)

        def add(path):
            regular(path)
            rel = path.relative_to(root).as_posix()
            with path.open("rb") as src, z.open(member(rel), "w", force_zip64=True) as dst:
                shutil.copyfileobj(src, dst)

        for key in sorted(ROOT_FILES):
            if os.path.lexists(root / key):
                add(root / key)
        if exit_code and exit_code != "0" and os.path.lexists(root / BUILD_FAILURE):
            regular(root / BUILD_FAILURE)
            with (root / BUILD_FAILURE).open("rb") as src:
                z.writestr(member(BUILD_FAILURE), build_diagnostic(src))
        for variant in labels["variants"]:
            folder = root / variant
            if not os.path.lexists(folder):
                continue  # Selected but never started.
            if not stat.S_ISDIR(folder.lstat().st_mode):
                raise HandoffError("Invalid variant directory")
            z.writestr(member(variant + "/", True), b"")  # Empty != not_run.
            for base, dirs, files in os.walk(folder, onerror=_raise):
                dirs.sort()
                if any((Path(base) / d).is_symlink() for d in dirs):
                    raise HandoffError("Refusing a linked input directory")
                for f in sorted(files):
                    path = Path(base) / f
                    if allowed(path.relative_to(root).as_posix(), labels):
                        add(path)
        if exit_code == "0":
            suite = root / "suite-results.jsonl"
            opener = open
            if not suite.is_file():
                suite, opener = root / "suite-results.jsonl.gz", gzip.open
            if not suite.is_file():
                raise HandoffError("Successful benchmark is missing suite results; refusing an incomplete upload")
            results = {}
            with opener(suite, "rb") as src:
                for line in src:
                    if line.strip():
                        row = json.loads(line)
                        results[row["variant"]] = row.get("exit_code")
            for v in labels["variants"]:
                if type(results.get(v)) is not int or results[v] != 0 or v + "/" not in z.namelist():
                    raise HandoffError("Incomplete results for a successful benchmark; check collection before replay")
                if not any(n.startswith(v + "/final_reaction_state__") for n in z.namelist()):
                    print("::warning::Completed variant has no final reaction states; inspect the private collection")
        elif exit_code is not None and any(v + "/" not in z.namelist() for v in labels["variants"]):
            print("::warning::No collected directory for a selected variant; recording not_run from controller labels")


def _raise(exc):
    raise exc


def restore(archive, out, name):
    run, attempt, vm = identity(name)
    regular(archive)
    out.mkdir(mode=0o700, parents=True, exist_ok=True)
    dest = out / f"{run}.{attempt}.{vm}"
    if os.path.lexists(dest):
        raise HandoffError("Duplicate original VM/attempt directory")
    # No extractall, executable bits, links, or partially restored inputs in the publisher's directory.
    with zipfile.ZipFile(archive) as z, tempfile.TemporaryDirectory(dir=out.parent) as tmp:
        entries = z.infolist()
        if (len(entries) > 20000 or sum(i.file_size for i in entries) > 16 * 1024**3
                or len({i.filename for i in entries}) != len(entries) or LABELS not in z.namelist()
                or z.getinfo(LABELS).file_size > 65536):
            raise HandoffError("Incomplete, duplicate or oversized archive; inspect private staging")
        labels = read_labels(z.read(LABELS), name)
        stage = Path(tmp) / "bundle"
        stage.mkdir()
        for i in entries:
            if (i.orig_filename != i.filename or not allowed(i.filename, labels) or i.create_system != 3
                    or stat.S_IFMT(i.external_attr >> 16) != (stat.S_IFDIR if i.is_dir() else stat.S_IFREG)
                    or (i.is_dir() and i.file_size != 0)):
                raise HandoffError("Refusing a non-allowlisted or linked archive member")
            path = stage / i.filename
            if i.is_dir():
                path.mkdir(exist_ok=True)
            else:
                path.parent.mkdir(parents=True, exist_ok=True)
                with z.open(i) as src, path.open("xb") as dst:
                    if i.filename == BUILD_FAILURE:
                        dst.write(build_diagnostic(src))
                    else:
                        shutil.copyfileobj(src, dst)
        stage.rename(dest)
    return labels


def blob(op, *args):
    account = os.environ.get("KUSTO_STAGE_ACCOUNT", "")
    if not re.fullmatch("[a-z0-9]{3,24}", account):
        raise HandoffError("Set KUSTO_STAGE_ACCOUNT to the stable storage account name")
    return subprocess.run(["az", "storage", "blob", op, "--auth-mode", "login", "--account-name", account,
                           "--container-name", "perf-runs", "--only-show-errors", *args],
                          stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)


def upload(archive, name):
    identity(name)
    with archive.open("rb") as src:
        digest = hashlib.file_digest(src, "sha256").hexdigest()
    if blob("upload", "--name", name, "--file", str(archive), "--type", "block", "--if-none-match", "*",
            "--overwrite", "false", "--metadata", "sha256=" + digest, "-o", "none").returncode:
        existing = blob("show", "--name", name, "--query", "metadata.sha256", "-o", "tsv")
        if existing.returncode or existing.stdout.strip() != digest.encode():
            raise HandoffError("Upload not confirmed; check Blob Contributor access or conflicting original bundle. "
                               "Nothing was overwritten")
        print("Identical completed bundle already staged; no overwrite.")


def download(run, out):
    if not re.fullmatch(POSITIVE, run):
        raise HandoffError("Supply the original positive decimal benchmark run ID")
    listing = blob("list", "--prefix", f"runs/{run}/", "--num-results", "*", "--query", "[].name", "-o", "json")
    if listing.returncode:
        raise HandoffError("Cannot list private bundles; check stable account, container and Blob Reader access")
    names = json.loads(listing.stdout)
    if not isinstance(names, list) or not names:
        raise HandoffError("No completed bundles for this run; check original ID, staging job and 90-day expiry")
    if len(set(names)) != len(names) or any(identity(n)[0] != run for n in names):
        raise HandoffError("Unexpected Blob listing for the original run")
    available = set()
    scheduled = False
    out.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=out.parent) as tmp:
        archive = Path(tmp) / "bundle.zip"
        for name in sorted(names):
            if blob("download", "--name", name, "--file", str(archive), "-o", "none").returncode:
                raise HandoffError("Cannot download completed bundle; check Blob Reader access and retry")
            labels = restore(archive, out, name)
            available.add(labels["vm_size"])
            scheduled |= labels["event_name"] == "schedule"
            archive.unlink()
    if scheduled and available != VMS:
        print(f"::warning::Missing scheduled VM bundle(s): {', '.join(sorted(VMS - available))}; "
              "publishing the completed bundles. Check staging for the missing VM(s) before replay.")
    print(f"Restored {len(names)} completed private bundle(s).")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    subs = parser.add_subparsers(dest="action", required=True)
    stage = subs.add_parser("stage")
    stage.add_argument("source", type=Path)
    stage.add_argument("labels", type=Path)
    fetch = subs.add_parser("download")
    fetch.add_argument("run")
    fetch.add_argument("out", type=Path)
    args = parser.parse_args(argv)
    try:
        if args.action == "stage":
            name = "runs/{GITHUB_RUN_ID}/{GITHUB_RUN_ATTEMPT}/{VM_SIZE}/bundle.zip".format_map(os.environ)
            with tempfile.TemporaryDirectory(dir=args.labels.parent) as tmp:
                archive = Path(tmp) / "bundle.zip"
                pack(args.source, args.labels, archive, name, os.environ.get("TEST_EXIT_CODE"))
                upload(archive, name)
            print("Private bundle staged.")
        else:
            download(args.run, args.out)
    except Exception as exc:
        detail = str(exc) if isinstance(exc, HandoffError) else "Invalid or unreadable private bundle; inspect staging"
        print(f"::warning::{detail}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
