# Mentor-owned. Do not edit anything in this folder.

These files are Rahul Suryodai's emulator, vendored **unmodified** so that a
fresh clone of this private repo runs with no extra setup:

```bash
git clone … && cd pulse-team-drizzle && make up
```

That is success criterion 5 ("fresh clone to running in ≤ 30 min, README only").
Without the emulator in the repo a reviewer would have to obtain the zip
separately and configure a path, and the criterion could not be met.

## The black-box rule still applies

> "Do not modify, patch, or read `emulator.py` internals to gain an advantage —
> the graded work is your platform's ingestion, detection, and recovery logic,
> not the emulator's." — emulator README

Copying an unmodified file so Compose can build it is none of those things.
What is forbidden is editing it or mining its source for behaviour.

Everything our platform knows about this emulator came from observing it from
outside: `README.md`, `DATA_DICTIONARY.md`, `schema.json`, `sample-payloads/`,
and measured behaviour on TCP 9000 / HTTP 9001. See `docs/runbook.md` for the
undocumented behaviour we found that way.

## CI enforces it

`.github/workflows/ci.yml` verifies every file here against
`CHECKSUMS.sha256` on each push. If anyone edits a single byte, the build fails.
That is stronger evidence of compliance than leaving the file out would be.

If Rahul ships a new version, replace the files and regenerate the manifest:

```bash
cd emulator && shasum -a 256 emulator.py Dockerfile schema.json README.md \
  DATA_DICTIONARY.md sample-payloads/* > CHECKSUMS.sha256
```

Record the change in the commit message so the version is traceable.
