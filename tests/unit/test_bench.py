"""REL-06: the pure parts of the unified bench (src/tools/bench/)."""
import json, pathlib, re, sys

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import ROOT, load

BENCH = ROOT / "src" / "tools" / "bench"
machine = load(BENCH / "machine.py", "machine")
bench = load(BENCH / "bench.py", "bench")


def facts(host="laptop.local", cpus=6, mem=6_212_349_952):
    return {"host": host, "docker": {"cpus": cpus, "mem_bytes": mem}}


MACHINES = [{"id": "M-x", "host": "laptop.local", "docker_cpus": 6, "docker_mem_bytes": 6_212_349_952}]


def test_machine_matches_on_host_and_docker_vm():
    assert machine.machine_id(facts(), MACHINES) == "M-x"


def test_a_resized_docker_vm_is_another_machine():
    """Same laptop, Docker Desktop given more memory: its numbers are not comparable."""
    assert machine.machine_id(facts(mem=8 * 2**30), MACHINES) is None
    assert machine.machine_id(facts(cpus=8), MACHINES) is None
    assert machine.machine_id(facts(host="other.local"), MACHINES) is None


def test_no_docker_matches_nothing():
    assert machine.machine_id({"host": "laptop.local", "docker": None}, MACHINES) is None


def test_every_known_machine_has_a_benchmarks_row():
    """machines.json ids must be machine rows in docs/benchmarks.md, so a result's id
    always leads to its hardware."""
    rows = set(re.findall(r"^\| (M[-\w]*) \|", (ROOT / "docs" / "benchmarks.md").read_text(), re.M))
    known = {m["id"] for m in machine.load_machines()}
    assert known and known <= rows, known - rows


@pytest.mark.parametrize("text,expected", [
    ("0B", 0), ("512MiB", 512 * 2**20), ("1.5GiB", 1.5 * 2**30), ("12.3kB", 12_300), ("2MB", 2e6),
])
def test_docker_stats_sizes(text, expected):
    assert bench.parse_size(text) == pytest.approx(expected)


def test_a_size_with_no_unit_fails():
    with pytest.raises(ValueError):
        bench.parse_size("512")


def test_docker_stats_line():
    line = json.dumps({"Name": "pulse-kafka", "MemUsage": "431.2MiB / 1GiB", "CPUPerc": "12.50%"})
    assert bench.parse_stats_line(line) == ("pulse-kafka", pytest.approx(431.2), 1024, 12.5)


def test_stages_sql_follows_the_metrics_contract_and_skips_replays():
    sql = bench.stages_sql("run-1", 100.0, 200.0)
    for expr in ("ingested_at - ts", "validated_at - ingested_at", "stored_at - validated_at",
                 "stored_at - ts"):
        assert expr in sql
    assert "origin <> 'dlq_replay'" in sql and "source_id <> 'sample'" in sql
    assert "ts >= to_timestamp(100.0)" in sql and "ts < to_timestamp(200.0)" in sql


def test_stages_sql_refuses_a_quoted_run_id():
    with pytest.raises(ValueError):
        bench.stages_sql("x' OR '1'='1")


def stage_row(rows="1800", devices="10"):
    return [rows, devices, "1000", "1180",
            "{0.004,0.006,0.009}", "0.05",       # ingest
            "{0.002,0.010,0.020}", "0.5",        # validate
            "{0.150,0.360,0.500}", "1.2",        # store
            "{0.160,0.380,0.530}", "1.3"]        # end to end


def test_parse_stages():
    out = bench.parse_stages(stage_row(), window_s=12)
    assert out["rows"] == 1800 and out["devices"] == 10
    assert out["events_per_s"] == 150.0                     # rows over the window, not over ts
    assert out["store"] == {"p50": 0.15, "p95": 0.36, "p99": 0.5, "max": 1.2}
    assert list(out)[-4:] == ["ingest", "validate", "store", "end_to_end"]


def test_parse_stages_with_no_window_uses_the_ts_span():
    assert bench.parse_stages(stage_row())["events_per_s"] == 10.0     # 1800 rows over 180 s


def test_parse_stages_of_an_empty_run():
    assert bench.parse_stages(["0", "0", "", ""] + [""] * 8) == {"rows": 0, "devices": 0}


def test_memory_total_is_the_worst_sample_not_the_sum_of_peaks():
    """Containers peak at different times; the target is about what runs at once."""
    samples = [(0, {"a": (100.0, 256, 10.0), "b": (50.0, 256, 0.0)}),
               (1, {"a": (60.0, 256, 30.0), "b": (120.0, 256, 2.0)})]
    out = bench.summarize_samples(samples)
    assert out["total_mem_max_mib"] == 180.0                # not 100 + 120
    assert out["containers"]["a"] == {"mem_max_mib": 100.0, "limit_mib": 256,
                                      "cpu_mean_pct": 20.0, "cpu_max_pct": 30.0}
    assert out["target_mib"] == 3584


# ------------------------------------------------------------ REL-07 profiling
def test_pyspy_top_splits_self_from_inclusive():
    raw = ["main (job.py:10);parse (job.py:20);loads (json/__init__.py:346) 6",
           "main (job.py:10);parse (job.py:21) 2",
           "main (job.py:12);flush (db.py:5) 2",
           ""]
    out = bench.pyspy_top(raw)
    assert out["samples"] == 10
    assert out["self_pct"][0] == ["loads (json/__init__.py)", 60.0]
    assert ["parse (job.py)", 20.0] in out["self_pct"]       # lines 20 and 21 are one function
    assert ["main (job.py)", 100.0] in out["inclusive_pct"]
    assert ["parse (job.py)", 80.0] in out["inclusive_pct"]


def test_pyspy_top_counts_a_recursive_frame_once_per_stack():
    out = bench.pyspy_top(["f (a.py:1);f (a.py:1);g (a.py:2) 4"])
    assert out["inclusive_pct"][0][1] == 100.0


def test_pyspy_top_of_nothing():
    assert bench.pyspy_top([]) == {"samples": 0}


def test_pg_stat_statements_query_keeps_a_pipe():
    rows = [["120", "45.5", "0.379", "120000", "SELECT a || b FROM t", " c"]]
    assert bench.parse_pgss(rows) == [{"calls": 120, "total_ms": 45.5, "mean_ms": 0.379,
                                       "rows": 120000, "query": "SELECT a || b FROM t| c"}]


def test_flink_task_names_are_readable():
    name = "KEYED_PROCESS_____Map____Sink:_telemetry__Map____Sink:_device_state"
    assert bench.flink_task_name(name) == "KEYED PROCESS Map Sink: telemetry Map Sink: device state"


def test_db_counters_query_returns_every_counter():
    cols = bench.DB_COUNTERS_SQL.split("FROM")[0].removeprefix("SELECT").split(",")
    assert [c.strip().split(".")[1] for c in cols] == list(bench.DB_COUNTERS)


def test_counter_rates_are_per_second_over_the_window():
    before = dict.fromkeys(bench.DB_COUNTERS, 100)
    after = dict(before, xact_commit=1900, wal_sync=160)
    r = bench.counter_rates(before, after, 1800.0)
    assert r["xact_commit"] == {"delta": 1800, "per_s": 1.0}
    assert r["wal_sync"]["delta"] == 60 and r["tup_inserted"]["delta"] == 0


def test_parse_db_counters():
    row = [["1", "0", "300000", "2", "900000", "40", "123456789", "50", "49"]]
    assert bench.parse_db_counters(row)["wal_bytes"] == 123456789


def test_job_settings_keep_only_the_job_knobs():
    env = ["PATH=/usr/bin", "FLUSH_MS=200", "KAFKA_BOOTSTRAP=kafka:9092", "JAVA_OPTS=-Da=b=c"]
    assert bench.parse_job_settings(env) == {"FLUSH_MS": "200"}


def _soak(p95, commits, flush, sha="abc", dirty=False):
    return {"machine": {"id": "M-tamir", "git": {"sha": sha, "dirty": dirty}}, "minutes": 30,
            "profile": "soak-200", "stack": {"flink_job": {"FLUSH_MS": flush}},
            "stages": {"end_to_end": {"p95": p95}}, "db": {"xact_commit": {"per_s": commits}}}


def test_compare_takes_the_median_and_range_of_each_set():
    before = [_soak(0.41, 15, "200"), _soak(0.40, 16, "200"), _soak(0.44, 15, "200")]
    after = [_soak(0.30, 60, "50"), _soak(0.29, 61, "50"), _soak(0.31, 59, "50")]
    rows = {r[0]: r for r in bench.compare(before, after)}
    assert rows["end to end p95 s"] == ("end to end p95 s", 0.41, 0.40, 0.44, 0.30, 0.29, 0.31, -26.8)
    assert rows["db commits/s"][1] == 15 and rows["db commits/s"][4] == 60
    assert "store p95 s" not in rows           # missing in the results: left out, not 0
    assert bench.compare_problems(before, after) == []


def test_compare_flags_runs_that_are_not_comparable():
    before = [_soak(0.41, 15, "200", sha="abc")]
    after = [_soak(0.30, 60, "50", sha="def", dirty=True)]
    after[0]["stack"]["flink_job"]["BATCH_ROWS"] = "500"
    problems = bench.compare_problems(before, after)
    assert any(p.startswith("commit differs") for p in problems)
    assert "a run was taken on a dirty tree" in problems
    assert any(p.startswith("job settings other than FLUSH_MS differ") for p in problems)
