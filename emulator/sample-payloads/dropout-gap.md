# Dropout — what it looks like on the wire

A dropout is the **absence** of data: there is no payload to show. For a
`dropout` scenario (default window: 10 s) the affected device simply stops
emitting. What you will observe for that `device_id`:

1. A time gap with no events (e.g. nothing between `12:00:01.123Z` and
   `12:00:11.4xxZ`).
2. A jump in `seq`: the device's internal counter keeps running while silent,
   so the first event after the gap has `seq` ≈ 10 higher than the last event
   before it.

Example (device `pulse-dev-003`, 10 s dropout at 1 Hz):

```
... {"device_id":"pulse-dev-003","ts":"2026-10-01T12:00:01.123Z","seq":4812,...}
    (no events for pulse-dev-003 for ~10 s; other devices keep streaming)
... {"device_id":"pulse-dev-003","ts":"2026-10-01T12:00:11.431Z","seq":4822,...}
```

The ground truth is in `control-record.jsonl` — a `dropout` anomaly entry
records `device_id`, `window_s`, and `first_missing_seq`, and a follow-up
`dropout_end` entry records `last_missing_seq` when the device resumes.
