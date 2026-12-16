"""Publish completed private VM bundles to Azure Data Explorer, or spool them offline."""

import argparse
import gzip
import json
import logging
import math
import re
import shutil
import stat
import sys
import tempfile
import time
from collections import Counter, defaultdict
from contextlib import ExitStack, contextmanager, redirect_stderr
from datetime import UTC, datetime, timedelta
from pathlib import Path

import convert
from tables import RUN_KEY_RE, TABLES


_COLUMNS = {table: dict(columns) for table, columns in TABLES.items()}
_LABEL_ERRORS = {
    "Unreadable workflow-labels.json", "Expected workflow-labels.json to be a regular file",
    "Unsupported workflow label schema_version", "Invalid run_id", "Invalid run_attempt",
    "Invalid vm_size", "Invalid or duplicate workflow variants", "Invalid workflow queries",
    "Invalid workflow inputs", "Artifact links are not supported", "Artifact contains a non-regular file",
    "Expected an artifact directory, not a link or file", "Expected a variant directory",
    "Invalid reaction or performance data",
}


class PublishError(ValueError):
    """Only publisher-controlled diagnostics may reach the CI log."""


def _key(value):
    if not isinstance(value, str) or not RUN_KEY_RE.fullmatch(value) or value in (".", ".."):
        raise PublishError("Invalid RunKey")
    return value


def _table(name):
    if name not in TABLES:
        raise PublishError("Unknown Kusto table")
    return name


def ingest_uri_for(cluster_uri: str) -> str:
    match = re.fullmatch(r"https://((?!ingest-)(?:[a-zA-Z0-9-]+\.)+kusto\.windows\.net)/?", cluster_uri)
    if not match:
        raise PublishError("Expected an HTTPS Azure Data Explorer query endpoint")
    return "https://ingest-" + match[1]


class KustoSink:
    def __init__(self, cluster_uri: str, database: str):
        from azure.kusto.data import ClientRequestProperties, DataFormat, KustoClient, KustoConnectionStringBuilder
        from azure.kusto.ingest import IngestionProperties, QueuedIngestClient

        ingest_uri = ingest_uri_for(cluster_uri)
        auth = KustoConnectionStringBuilder.with_az_cli_authentication
        self.database = database
        self.query = KustoClient(auth(cluster_uri))
        self.request_properties = ClientRequestProperties
        self.queue = QueuedIngestClient(auth(ingest_uri))
        self.properties = IngestionProperties
        self.format = DataFormat.MULTIJSON

    def _query(self, query, properties=None):
        response = self.query.execute_query(self.database, query, properties)
        if response.errors_count:
            raise PublishError("Kusto returned incomplete query results")
        return response.primary_results[0]

    def tables_with_rows(self, run_key: str) -> set[str]:
        tables = ", ".join(TABLES)
        rows = self._query(f"union withsource=T {tables} | where RunKey == '{_key(run_key)}' | distinct T")
        return {_table(row["T"]) for row in rows}

    def columns(self, table: str) -> dict[str, str]:
        rows = self._query(f"{_table(table)} | getschema | project ColumnName, ColumnType")
        return {row["ColumnName"]: row["ColumnType"] for row in rows}

    def counts(self, table: str, run_keys: list[str]) -> dict[str, int]:
        return self.counts_with_timeout(table, run_keys, None)

    def counts_with_timeout(self, table, run_keys, timeout_s):
        keys = ", ".join(f"'{_key(k)}'" for k in run_keys)
        properties = None
        if timeout_s is not None:
            timeout = timedelta(seconds=timeout_s)
            if not timeout:  # A zero timedelta selects the SDK's default timeout.
                raise PublishError("Verification query deadline expired")
            properties = self.request_properties()
            properties.set_option(properties.request_timeout_option_name, timeout)
        rows = self._query(f"{_table(table)} | where RunKey in ({keys}) | summarize Rows=count() by RunKey",
                           properties)
        return {row["RunKey"]: row["Rows"] for row in rows}

    def ingest(self, table: str, path: Path) -> None:
        tag = f"drasi:{_table(table)}:{_key(path.parent.name)}"
        props = self.properties(database=self.database, table=table, data_format=self.format,
                                ingest_by_tags=[tag], ingest_if_not_exists=[tag])
        # 6.0.6 compresses a plain MULTIJSON file into an in-memory BytesIO.
        # Precompress on disk so a large trace file stays bounded during upload too.
        with tempfile.NamedTemporaryFile(dir=path.parent, suffix=".jsonl.gz") as compressed:
            with path.open("rb") as source, gzip.GzipFile(fileobj=compressed, mode="wb", compresslevel=1) as dest:
                shutil.copyfileobj(source, dest)
            compressed.flush()
            self.queue.ingest_from_file(compressed.name, ingestion_properties=props)


class _ConverterWarnings:
    # Upstream readers may include a private path or decompressor error in stderr.
    seen = False

    def write(self, text):
        self.seen |= bool(text.strip())
        return len(text)


def _valid_value(kind, value):
    if value is None or kind == "dynamic":
        return True
    if kind == "string":
        return isinstance(value, str)
    if kind == "datetime":
        return (isinstance(value, str) and value.endswith("Z")
                and datetime.fromisoformat(value).isoformat(timespec="microseconds") == value[:-1] + "+00:00")
    if kind == "bool":
        return type(value) is bool
    if kind == "real":
        return type(value) in (float, int) and math.isfinite(value)
    bits = {"long": 64, "int": 32}[kind]
    return type(value) is int and -(2**(bits - 1)) <= value < 2**(bits - 1)


def _separate_output(source, output):
    root, out = source.resolve(), output.resolve()
    if out.is_relative_to(root) or root.is_relative_to(out) or output.is_symlink():
        raise PublishError("Spool directory must be separate from input bundles")


def _write_rows(bundle, stage, published_at):
    counts = Counter()
    with ExitStack() as stack:
        files = {}
        for table, row in convert.iter_artifact_rows(bundle, published_at):
            columns = _COLUMNS[_table(table)]
            key = _key(row.get("RunKey"))
            try:
                if any(name not in columns or not _valid_value(columns[name], v) for name, v in row.items()):
                    raise ValueError
                line = json.dumps(row, allow_nan=False)
            except (TypeError, ValueError, OverflowError, RecursionError):
                raise PublishError(f"{table} {key}: invalid row for the JSON table schema") from None
            pair = table, key
            if pair not in files:
                folder = stage / key
                folder.mkdir(mode=0o700, exist_ok=True)
                files[pair] = stack.enter_context((folder / f"{table}.jsonl").open("x", encoding="utf-8"))
            files[pair].write(line + "\n")
            counts[pair] += 1
    if not counts:
        raise PublishError("Labelled bundle produced no rows")
    return counts


def _spool(bundle, work_dir, published_at, label="Bundle", claimed_keys=None):
    warnings = _ConverterWarnings()
    _separate_output(bundle, work_dir)
    work_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    try:
        # Concurrent replays must never open a half-written spool, even with the same --out.
        with tempfile.TemporaryDirectory(dir=work_dir) as staging:
            stage = Path(staging)
            with redirect_stderr(warnings):
                counts = _write_rows(bundle, stage, published_at)
            if claimed_keys is not None:
                keys = {key for _, key in counts}
                if duplicates := keys & claimed_keys:
                    raise PublishError(f"Duplicate RunKey {min(duplicates)} across bundles; inspect before replay")
                claimed_keys.update(keys)
            for table, key in counts:
                folder = work_dir / key
                if folder.is_symlink():
                    raise PublishError("Spool directory contains a link")
                folder.mkdir(mode=0o700, exist_ok=True)
                file = stage / key / f"{table}.jsonl"
                file.chmod(0o600)
                file.replace(folder / file.name)
        return counts
    finally:
        if warnings.seen:
            print(f"::warning::{label}: converter reported damaged or unreadable optional data; inspect privately")


@contextmanager
def _service_call(operation):
    # Identity and HTTP libraries can log credential/URL details even on a caught exception.
    previous = logging.root.manager.disable
    logging.disable(max(previous, logging.CRITICAL))
    try:
        yield
    except PublishError as exc:
        raise PublishError(f"{operation}: {exc}") from None
    except Exception as exc:
        raise PublishError(f"{operation} failed ({type(exc).__name__})") from None
    finally:
        logging.disable(previous)


def _mismatch(table, key, wanted, found):
    return f"{table} {key}: expected {wanted} rows, found {found}"


def _check_schema(sink):
    """MULTIJSON ingestion silently drops properties a table lacks, so compare live columns first."""
    for table, columns in TABLES.items():
        with _service_call(f"{table} schema query"):
            found = sink.columns(table)
        if not isinstance(found, dict):
            raise PublishError(f"{table} schema query returned invalid columns")
        if bad := [name for name, kind in columns if found.get(name) != kind]:
            raise PublishError(f"{table}: Kusto table is missing or retypes {', '.join(bad)}; "
                               "redeploy schema.kql before publishing")


def _counts(sink, table, keys, purpose, timeout_s=None):
    with _service_call(f"{table} {purpose} query"):
        if timeout_s is not None and (timed_counts := getattr(sink, "counts_with_timeout", None)):
            result = timed_counts(table, list(keys), timeout_s)
        else:
            result = sink.counts(table, list(keys))
    if (not isinstance(result, dict) or result.keys() - keys
            or any(type(n) is not int or n < 0 for n in result.values())):
        raise PublishError(f"{table} {purpose} query returned invalid counts")
    return result


def _submit(sink, work_dir, counts):
    pending = dict(counts)
    existing = defaultdict(list)
    for key in sorted({k for _, k in counts}):
        with _service_call(f"Table discovery for {key}"):
            for table in sink.tables_with_rows(key):
                existing[_table(table)].append(key)
    for table, keys in existing.items():
        found = _counts(sink, table, keys, "existing-count")
        for key in keys:
            pair = table, key
            n = found.get(key)
            if not n:
                raise PublishError(f"{table} {key}: discovery reported rows but fresh count is missing or zero; "
                                   "inspect before replay")
            if n != counts.get(pair, 0):
                raise PublishError(_mismatch(table, key, counts.get(pair, 0), n) + "; inspect before replay")
            pending.pop(pair)
    for (table, key), n in pending.items():
        with _service_call(f"Queueing {table} {key}"):
            sink.ingest(table, work_dir / key / f"{table}.jsonl")
        yield (table, key), n


def publish_artifact(artifact_dir: Path, sink, work_dir: Path, published_at: str) -> dict[tuple[str, str], int]:
    """Spool and validate the entire immutable bundle, then submit only missing groups."""
    counts = _spool(artifact_dir, work_dir, published_at)
    return dict(_submit(sink, work_dir, counts))


def verify(sink, expected, timeout_s=600.0, poll_s=15.0, sleep=time.sleep, clock=time.monotonic) -> list[str]:
    deadline = clock() + timeout_s
    pending = defaultdict(dict)
    for (table, key), n in expected.items():
        pending[_table(table)][_key(key)] = n
    errors = []
    checked = set()

    def timed_out():
        return errors + [_mismatch(table, key, n, 0 if table in checked else "no count before deadline")
                         for table, wanted in pending.items() for key, n in wanted.items()]

    while pending:
        for table, wanted in list(pending.items()):
            remaining = deadline - clock()
            if remaining <= 0:
                return timed_out()
            try:
                found = _counts(sink, table, wanted, "verification", remaining)
            except PublishError as exc:
                errors.append(str(exc))
                del pending[table]
                continue
            if clock() >= deadline:
                return timed_out()
            checked.add(table)
            for key, n in list(wanted.items()):
                actual = found.get(key, 0)
                if actual == n:
                    del wanted[key]
                elif actual:
                    errors.append(_mismatch(table, key, n, actual) + "; inspect before replay")
                    del wanted[key]
            if not wanted:
                del pending[table]
        if pending:
            remaining = deadline - clock()
            if remaining <= 0:
                return timed_out()
            sleep(min(poll_s, remaining))
    return errors


def _run(args, work_dir, bundles, sink_factory):
    published_at = datetime.now(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")
    sink = None
    claimed_keys = set()
    queued = {}
    eligible = 0
    failed = False
    for i, bundle in enumerate(bundles, 1):
        try:
            counts = _spool(bundle, work_dir, published_at, label=f"Bundle {i}", claimed_keys=claimed_keys)
            eligible += 1
            if args.dry_run:
                for (table, key), n in sorted(counts.items()):
                    print(table, key, n)
                continue
            if sink is None:
                if not args.cluster or not args.database:
                    raise PublishError("Live publishing requires --cluster and --database")
                with _service_call("Kusto client initialization"):
                    candidate = sink_factory(args.cluster, args.database)
                _check_schema(candidate)  # Leaves sink unset on failure, so no bundle is queued.
                sink = candidate
            # update consumes incrementally: still verify accepted requests if a later enqueue fails.
            queued.update(_submit(sink, work_dir, counts))
        except convert.MissingLabels:
            print(f"::warning::Bundle {i}: missing workflow-labels.json; skipping legacy bundle")
        except Exception as exc:
            detail = (str(exc) if isinstance(exc, PublishError) or
                      (type(exc) is ValueError and str(exc) in _LABEL_ERRORS)
                      else f"Conversion or spooling failed ({type(exc).__name__})")
            print(f"::warning::Bundle {i}: {detail}")
            failed = True
    if eligible == 0:
        print("No eligible bundles.")
    if queued:
        for problem in verify(sink, queued):
            print(f"::warning::{problem}")
            failed = True
    if eligible and not args.dry_run and not failed:
        print(f"Verified {len(queued)} queued table/run groups; other nonempty groups already matched.")
    return int(failed)


class _Parser(argparse.ArgumentParser):
    def error(self, message):
        self.exit(2, "::warning::Invalid publisher arguments; use --help\n")


def main(argv=None, sink_factory=KustoSink) -> int:
    parser = _Parser(description=__doc__)
    parser.add_argument("--artifacts", required=True, type=Path, help="Parent of private VM/attempt directories")
    parser.add_argument("--out", type=Path, help="Private JSONL output directory (required for --dry-run)")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--cluster")
    parser.add_argument("--database", default="drasi_perf")
    args = parser.parse_args(argv)
    try:
        if not stat.S_ISDIR(args.artifacts.lstat().st_mode):
            raise PublishError("Input bundle directory is missing or unreadable")
        bundles = sorted(p for p in args.artifacts.iterdir()
                         if stat.S_IFMT(p.lstat().st_mode) in (stat.S_IFDIR, stat.S_IFLNK))
        if not bundles:
            print("No bundle directories found.")
            return 0
        with ExitStack() as stack:
            work_dir = args.out
            if work_dir is None:
                if args.dry_run:
                    raise PublishError("Dry run requires a private --out directory")
                if Path.cwd().is_relative_to(args.artifacts.resolve()):
                    raise PublishError("Run from outside the input directory or specify a separate --out")
                work_dir = Path(stack.enter_context(tempfile.TemporaryDirectory(dir=".", prefix=".kusto-spool-")))
            _separate_output(args.artifacts, work_dir)
            return _run(args, work_dir, bundles, sink_factory)
    except PublishError as exc:
        print(f"::warning::{exc}")
    except Exception as exc:
        print(f"::warning::Publisher setup or verification failed ({type(exc).__name__})")
    return 1


if __name__ == "__main__":
    sys.exit(main())
