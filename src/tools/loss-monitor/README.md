# Loss Monitor

Terminal detector. Reads the stream, classifies every failure (L1-L7), and
prints a reconciliation report at the end.

```bash
python3 loss_monitor.py --duration 120
./demo.sh                 # 60-second scripted demo: dropout, schema, corrupt
```

`demo.sh` is the Friday-review demo: it starts clean with `POST /reset`, injects
three failures on a timer, then prints the detector's numbers beside the
emulator's control record so they can be compared directly.

Verified 2026-10-09: 50 missing events decomposed exactly into 27 dropout +
5 malformed + 18 late. A seq gap alone is **not** data loss - treating it as loss
over-reports by 56 %.
