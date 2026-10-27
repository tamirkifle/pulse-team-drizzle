"""Check a job's output against input/expected.json.

    python check.py output/spark-none   # a directory of JSON-lines part files (spark-none, spark-event)
    python check.py output/flink        # or the Flink output folder, or one file

Passes when every input event comes out exactly once, and the late flags, duplicate
flags, gaps and gap fills are exactly the expected ones. Exit code 1 on any mismatch.
"""
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent


def records(path):
    """Every JSON line in a file, or in every file under a folder.

    Skips Spark's _spark_metadata/ and .crc files.
    """
    files = sorted(p for p in path.rglob("*") if p.is_file()
                   and not any(part.startswith((".", "_")) for part in p.relative_to(path).parts)) \
        if path.is_dir() else [path]
    for f in files:
        for line in f.read_text().splitlines():
            if line.strip():
                yield json.loads(line)


def key(r):
    """A record's ADR-0002 key, as a list so it compares with expected.json."""
    return [r["source_id"], r["run_id"], r["device_id"]]


def check(rows, expected):
    """[(name, passed, detail)] for a job's output rows."""
    events, gaps, fills = [], [], []
    for r in rows:
        {"event": events, "gap": gaps, "gap_fill": fills}[r["kind"]].append(r)

    got = {
        "late": sorted(key(e) + [e["seq"]] for e in events if e["is_late"]),
        "duplicates": sorted(key(e) + [e["seq"]] for e in events if e["is_duplicate"]),
        "gaps": sorted(key(g) + [g["first_missing_seq"], g["last_missing_seq"]] for g in gaps),
        "gap_fills": sorted(key(f) + [f["seq"]] for f in fills),
    }
    line_nos = sorted(e["line_no"] for e in events)
    checks = [
        ("every event kept, once", line_nos == list(range(1, expected["events"] + 1)),
         f"{len(events)} events, {len(set(line_nos))} distinct line_no, expected {expected['events']}"),
    ]
    for name in ("late", "duplicates", "gaps", "gap_fills"):
        checks.append((name, got[name] == sorted(expected[name]), f"got {got[name]}, expected {expected[name]}"))
    not_late = {tuple(k) for k in expected["out_of_order_not_late"]}
    hits = [e for e in events if tuple(key(e) + [e["seq"]]) in not_late]
    checks.append(("out of order inside the bound: kept, not late",
                   len(hits) == len(not_late) and not any(e["is_late"] for e in hits),
                   f"{[(e['seq'], e['is_late']) for e in hits]}"))
    return checks


def main(path):
    """Print one PASS/FAIL line per check and the overall result. 0 if all pass, else 1."""
    expected = json.loads((HERE / "input/expected.json").read_text())
    ok = True
    for name, passed, detail in check(records(Path(path)), expected):
        ok &= passed
        print(f"{'PASS' if passed else 'FAIL'}  {name}: {detail}")
    print("RESULT:", "PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
