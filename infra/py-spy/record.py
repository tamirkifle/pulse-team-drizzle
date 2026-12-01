"""Sample every Python process in this PID namespace with py-spy, all at once.

    record.py <label> <seconds> <rate>    -> /out/<label>-<pid>.txt (py-spy raw format)

Run with --pid container:<target>, so /proc lists the target's processes (and this
one's, which are skipped). Raw format is one collapsed stack per line with its
sample count; the bench summarises it.
"""
import os
import pathlib
import subprocess
import sys

label, seconds, rate = sys.argv[1], sys.argv[2], sys.argv[3]
me = {os.getpid(), os.getppid()}
targets = []
for d in pathlib.Path("/proc").iterdir():
    if not d.name.isdigit() or int(d.name) in me:
        continue
    try:
        cmd = (d / "cmdline").read_bytes().split(b"\0")
    except OSError:
        continue
    exe = os.path.basename(cmd[0].decode(errors="replace")) if cmd and cmd[0] else ""
    if exe.startswith("python") and b"/record.py" not in cmd[1:2]:
        targets.append((int(d.name), b" ".join(cmd).decode(errors="replace")[:200]))

procs = []
for pid, cmdline in targets:
    out = f"/out/{label}-{pid}.txt"
    print(f"{label} pid {pid}: {cmdline}", flush=True)
    procs.append(subprocess.Popen(["py-spy", "record", "--pid", str(pid), "--duration", seconds,
                                   "--rate", rate, "--format", "raw", "--nonblocking",
                                   "--output", out]))
codes = [p.wait() for p in procs]
print(f"{label}: {len(targets)} processes, exit codes {codes}", flush=True)
sys.exit(0 if targets and not any(codes) else 1)
