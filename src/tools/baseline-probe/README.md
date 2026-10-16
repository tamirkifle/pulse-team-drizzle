# Baseline Probe

Measures what a **naive consumer** sees with no platform behind it. Produces the
"From X" column of the Section 9 success criteria.

```bash
python3 baseline_probe.py --duration 120
python3 baseline_probe.py --duration 120 --disconnect-at 60 --disconnect-for 5
python3 baseline_probe.py --duration 120 --slow-reader 50
```

Scenario results land in `results/`. These are the numbers the project is
measured against, so re-run them only with the runbook rules applied.
