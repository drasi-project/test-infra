"""Small private artifact trees for converter and publisher tests."""

import base64
import gzip
import json
from pathlib import Path


START = 1_796_233_709_000_000_000
QUERY = "building-comfort"


def write_json(path, obj):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj) + "\n", encoding="utf-8")


def _jsonl(path, records):
    path.parent.mkdir(parents=True, exist_ok=True)
    data = "".join(json.dumps(r) + "\n" for r in records).encode()
    path.write_bytes(gzip.compress(data) if path.suffix == ".gz" else data)


def _write_server(folder, tracing, crash):
    sm = folder / "server_metrics"
    write_json(sm / "meta.json", {
        "started_at_unix": START // 10**9 - 1, "telemetry_profile": "basic",
        "config": {"tracing": tracing, "trace_sample_ratio": "0.01" if tracing else None},
        "drasi_server": {"sha": "abc123"}, "drasi_core": {"sha": "def456"},
    })
    events = [{"t": 1796233719.25, "ts": "2026-12-02T17:48:39.250Z",
               "event": "load_ended", "how": "marker"}]
    if crash:
        events.insert(0, {"event": "crash_sigkill", "t": 1796233712, "pid": 42})
    _jsonl(sm / "events.jsonl", events)
    _jsonl(sm / "samples.jsonl.gz", [{
        "t": 1796233715, "ok": True, "status": 200, "duration_ms": 1.5, "body": (
            'drasi_component_info{component_id="c1",component_name="building-comfort"} 1\n'
            "# TYPE elapsed histogram\n"
            'elapsed_bucket{le="+Inf"} 10\nelapsed_sum 2\nelapsed_count 10\n'
        ),
    }])
    write_json(sm / "summary.json", {
        "window": {"start_iso": "2026-12-02T17:48:29.000Z", "end_iso": "2026-12-02T17:48:39.000Z",
                   "seconds": 10, "approximate": False},
        "process": {"rss_peak_mib": 12.5},
        "histograms": {"elapsed": [{"labels": {"component_id": "c1"}, "names": {"component_name": QUERY},
                                    "count": 10, "sum": 2, "mean": 0.2, "p50": 0.1, "p90": 0.4,
                                    "p99": 0.5, "quantiles_capped": ["p99"]}]},
        "counters": {"records": [{"increase": 100}]}, "gauges": {"depth": [{"peak": 3, "avg": 0.5}]},
        "coverage": {"ok": 4, "gaps": [{"seconds": 2}, {"seconds": 3}], "lifetimes": [{}]},
        "crash": {"killed_pid": 42} if crash else None,
    })
    if tracing:
        from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest

        request = ExportTraceServiceRequest()
        span = request.resource_spans.add().scope_spans.add().spans.add(
            name="query.process", trace_id=b"t" * 16, span_id=b"s" * 8,
            start_time_unix_nano=START, end_time_unix_nano=START + 1_000_000,
        )
        span.attributes.add(key="component_id").value.string_value = "c1"
        _jsonl(folder / "server_traces/requests.jsonl.gz", [{
            "body_b64": base64.b64encode(request.SerializeToString()).decode("ascii"),
        }])
        (folder / "logs").mkdir()
        (folder / "logs/drasi-server.log").write_text(
            "Version: 0.2.4\n" + ("" if crash else
            "Trace delivery summary: TraceLossSnapshot { full: 0, oversized: 0, closed: 0, "
            "export_failed: 0, collector_rejected: 0, shutdown_discarded: 0 }\n"), encoding="utf-8")


def write_source_summary(folder: Path, *, start_ns: int, end_ns: int, events: int = 1060, skipped: int = 10,
                         run_id: str = "repo.test.run", source: str = "facilities-db",
                         cache: str = "test_data_cache") -> Path:
    """The test service's per-source result summary, written when its generator finishes."""
    path = folder / cache / "sources" / source / "test_run_summary.json"
    write_json(path, {
        "actual_start_time_ns": start_ns, "actual_end_time_ns": end_ns,
        "num_source_change_events": events, "num_skipped_source_events": skipped,
        "test_run_source_id": f"{run_id}.{source}",
    })
    return path


def write_artifact(root: Path, *, variants=("drasi_lib", "http_standard"), present=None,
                   exit_codes=None, tracing=False, crash=False) -> Path:
    present = variants if present is None else present
    write_json(root / "workflow-labels.json", {
        "schema_version": 1, "scenario": "building_comfort", "workflow": "building-comfort-azure.yml",
        "event_name": "workflow_dispatch", "ref_name": "drasi-kusto-results", "sha": "abc",
        "run_id": "123", "run_attempt": 1, "run_url": "https://github.com/drasi-project/test-infra/actions/runs/123",
        "region": "westus3", "vm_size": "Standard_D4s_v6", "os_disk_type": "Premium_LRS", "os_disk_size_gb": 128,
        "perf_profile": "azure-ephemeral-Standard_D4s_v6-Premium_LRS-128gb",
        "variants": list(variants), "queries": [QUERY, "building-comfort-floor-agg"],
        "inputs": {"batching_speed": "10000", "query_tuning": "10000", "persist_index": False,
                   "state_store": False, "bootstrap_size": "", "drasi_server_version": "",
                   "drasi_server_repo": "", "drasi_server_ref": "", "plugin_registry": "",
                   "plugin_tag": "", "tracing": "0.01" if tracing else "off"},
    })
    write_json(root / "environment-metadata.json", {
        "hardware": {"cpu_model": "Test CPU", "cpu_count": 4, "mem_total_kb": 16000000},
    })
    write_json(root / "suite-results.json", {"drasi_server": {"version": "drasi-server 0.2.4"}})
    write_json(root / "plugin-manifest.json", [{"file": "libdrasi_source_grpc.so", "sha256": "ab"}])
    _jsonl(root / "suite-results.jsonl", [
        {"variant": variant, "exit_code": (exit_codes or {}).get(variant, 0),
         "started_at": "2026-12-02T17:48:25Z", "completed_at": "2026-12-02T17:48:41Z"}
        for variant in present
    ])
    for variant in present:
        folder = root / variant
        # A collected server observer can be an intentional single-query run;
        # the same snapshot alone is incomplete for the fixed embedded instance.
        config = {"queries": [QUERY], "expected_reaction_ids": [QUERY]}
        if variant == "drasi_lib":
            config = {"test_config": "ci/drasi_lib/config.json", "queries": ["all-rooms", "floor-agg"],
                      "expected_reaction_ids": [QUERY, "building-comfort-floor-agg"]}
        write_json(folder / "effective-config.json", config)
        write_json(folder / f"final_reaction_state__{QUERY}.json", {"reaction_observer": {
            "status": "Stopped", "result_summary": {"reaction_invocation_count": 100},
            "logger_results": [{"logger_name": "DeterminismHash", "summary": {"sha256": "ef"}}],
        }})
        write_json(folder / "determinism_verdict.json", {"results": {QUERY: {"passed": True}}})
        perf_dir = folder / "test_data_cache/reactions" / QUERY / "output_log/performance_metrics"
        write_json(perf_dir / "performance_metrics_1.json", {
            "test_run_reaction_id": f"repo.test.run.{QUERY}", "timestamp": "2026-12-02T17:48:39Z",
            "start_time_ns": START, "end_time_ns": START + 10_000_000_000, "duration_ns": 10_000_000_000,
            "record_count": 100, "records_per_second": 10.0,
            "bootstrap": {"record_count": 10, "duration_ns": 1_234_000_000,
                          "records_per_second": 8.1037, "start_time_ns": START, "end_time_ns": START + 1_234_000_000},
        })
        if variant != "drasi_lib":
            _write_server(folder, tracing, crash)
    return root
