# Windows environment handover

Running the Pulse stack on Windows 11 (Traditional Chinese locale) with Docker Desktop and WSL 2 hit two problems. This branch fixes them, and macOS and Linux behave exactly as before. A third problem, `localhost` resolving to IPv6, is listed under known issues and is not changed here.

## What changed

| File | Change |
|---|---|
| `.gitattributes` (new) | `* text=auto eol=lf`: every text file is checked out with LF line endings on every OS |
| `tests/smoke/test_stack.py` | `subprocess.run(..., text=True)` now passes `encoding="utf-8"` |

No other file changed: no Docker, Compose or documentation edits.

## Why

### 1. Line endings: shell scripts would not run inside the containers

**Symptom** (seen on `feat/rel-02-compose-skeleton` with `docker compose up`):

```
pulse-topics       /create-topics.sh: line 7: set: pipefail\r: invalid option name   (exit 2)
pulse-timescaledb  010_pulse_schema.sh: cannot execute: required file not found      (unhealthy)
```

**Cause**
- The repo had no `.gitattributes`. Git for Windows installs with `core.autocrlf=true` by default, so it converts LF to CRLF on checkout.
- These `.sh` files are mounted or copied into **Linux containers** and run there. With CRLF the shebang becomes `#!/bin/bash\r`, so Linux looks for a program literally named `bash\r` and fails. The trailing `\r` on every line also turns `set -o pipefail` into an invalid option name.

**Why this fix**
- Every file in the git index is already LF (`git ls-files --eol` shows `i/lf`). Only the Windows checkout conversion was wrong, so this commit changes no file contents.
- `eol=lf` lives in the repo and overrides each machine's `core.autocrlf`, so nobody has to change their own git config.
- `text=auto` lets git detect binary files and leave them untouched.
- CI's `sha256sum -c emulator/CHECKSUMS.sha256` hashes the LF bytes. With LF checkouts the check also passes on a Windows machine.

### 2. Chinese locale: smoke tests decoded Docker output as cp950

**Symptom** (seen in `test_every_core_service_is_healthy` on the REL-02 branch):

```
UnicodeDecodeError: 'cp950' codec can't decode byte 0xe2 ...
```

**Cause**
- Without an `encoding`, `subprocess.run(..., text=True)` decodes child output with the system locale encoding. That is UTF-8 on macOS and Linux, but **cp950 (Big5) on Traditional Chinese Windows**, cp936 on Simplified Chinese and cp932 on Japanese.
- `docker compose` writes UTF-8 on every platform. A single non-ASCII character in its output (for example `→`, `…`, or a localized status or error message) makes the cp950 decode fail.

**Why this fix**
- Stating `encoding="utf-8"` matches how Docker actually writes its output, whatever the system language.
- macOS and Linux already default to UTF-8, so nothing changes there.

> **Follow-up for REL-02:** `tests/smoke/test_core_services.py` on `feat/rel-02-compose-skeleton` has 8 more `text=True` calls with the same problem. That file is not on `development` yet, so this branch cannot fix it. Once REL-02 merges, add `encoding="utf-8"` to those calls too. Until then, set `PYTHONUTF8=1` on Windows to work around it.

## Known issue (not changed here): `localhost` hangs on Windows

**Symptom** on `development`: `tests/smoke/test_stack.py::test_control_api_answers` fails with `TimeoutError`.

**Cause:** Windows resolves `localhost` to IPv6 `::1` first. On `development`, Compose publishes ports on `[::]`. Docker Desktop accepts the IPv6 connection but never answers. Measured against the emulator control API:

| Address | Result |
|---|---|
| `127.0.0.1:9001/status` | 200 in 31 ms |
| `[::1]:9001/status` | no response, timed out at 8 s |
| `localhost:9001/status` | no response, timed out at 8 s |

**Resolution:** REL-02 (`feat/rel-02-compose-skeleton`) binds published ports to `127.0.0.1` only. Then `::1` is refused immediately and Python falls back to IPv4, which is why this test passes on that branch. No change is needed once REL-02 merges. Until then, run `pytest -m "not smoke"` on Windows, or treat this single failure as expected.

## Impact on macOS developers: none

- macOS already uses LF, and `core.autocrlf` is off by default. Checkouts produce the same bytes as before. The index did not change, so nothing shows as modified after a pull.
- If an editor saves a file with CRLF, git converts it back to LF on commit.
- `encoding="utf-8"` is already the default on macOS, so no behaviour changes.
- Docker images and Compose settings are unchanged, so the built containers are identical.

## What Windows developers need to do

1. Install Docker Desktop. It needs WSL 2: run `wsl --install --no-distribution` as administrator.
2. If you cloned before this commit, your files may still be CRLF on disk. Refresh them once, with **no uncommitted changes**:
   ```
   git rm --cached -r -q .
   git reset --hard
   git ls-files --eol    # every line should show w/lf (empty files show w/none)
   ```
3. If a container already failed its first start because of CRLF (TimescaleDB keeps a half-initialised volume), remove the volumes and start again: `docker compose down -v`, then `docker compose up -d --build --wait`.

## Verification (2026-10-20, Windows 11 Pro 26200, Docker Desktop 4.96.0 / engine 29.9.1, Python 3.12.10)

- **This branch (based on `development`):** `docker compose up -d --build --wait` succeeded. emulator, kafka and connector were healthy and `pulse-topics` exited 0. `pytest` without `PYTHONUTF8`: 90 passed, 1 failed, and the failure is `test_control_api_answers` (the known IPv6 issue above), the same in 3 runs. `sha256sum -c CHECKSUMS.sha256` in `emulator/`: all OK.
- **`feat/rel-02-compose-skeleton` (`ad2d4aa`) with the same `.gitattributes`:** all 8 services healthy and `pulse-topics` exited 0. `pytest` with `PYTHONUTF8=1`: 102 passed. Without `PYTHONUTF8`, `test_every_core_service_is_healthy` failed on cp950 (problem 2).
