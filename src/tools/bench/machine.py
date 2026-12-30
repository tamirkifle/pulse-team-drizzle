"""The machine block every bench and drill result carries (REL-06).

A number is only comparable with another from the same machine with the same Docker
VM, so the block is read from the machine itself, never typed in. `machines.json`
maps it to a machine id in docs/benchmarks.md#machines. The same laptop with a
resized Docker VM is a different machine there, so the match is on the host name and
the Docker VM's CPUs and memory together.

    python3 src/tools/bench/bench.py machine     # print this machine's block and id
"""
import hashlib
import json
import os
import pathlib
import platform
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parents[3]
MACHINES = pathlib.Path(__file__).resolve().parent / "machines.json"


def _run(*cmd):
    try:
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
    except (OSError, subprocess.TimeoutExpired):
        return None
    return out.stdout.strip() if out.returncode == 0 else None


def cpu_name():
    if sys.platform == "darwin":
        return _run("sysctl", "-n", "machdep.cpu.brand_string")
    try:
        for line in pathlib.Path("/proc/cpuinfo").read_text().splitlines():
            if line.lower().startswith(("model name", "hardware")):
                return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor() or None


def ram_bytes():
    if sys.platform == "darwin":
        v = _run("sysctl", "-n", "hw.memsize")
        return int(v) if v else None
    try:
        return os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
    except (ValueError, OSError, AttributeError):
        return None


def os_name():
    if sys.platform == "darwin":
        return f"macOS {platform.mac_ver()[0]}"
    return platform.platform()


def docker():
    """The Docker engine and the VM it runs in: what the containers actually get."""
    raw = _run("docker", "info", "--format", "{{json .}}")
    if not raw:
        return None
    d = json.loads(raw)
    return {"cpus": d.get("NCPU"), "mem_bytes": d.get("MemTotal"),
            "engine": d.get("ServerVersion"), "kernel": d.get("KernelVersion"),
            "os": d.get("OperatingSystem"), "arch": d.get("Architecture"),
            "compose": _run("docker", "compose", "version", "--short")}


def git():
    sha = _run("git", "-C", str(ROOT), "rev-parse", "--short=12", "HEAD")
    dirty = _run("git", "-C", str(ROOT), "status", "--porcelain", "--untracked-files=no")
    return {"sha": sha, "dirty": bool(dirty)} if sha else None


def emulator_sha256():
    """The hash CI checks (emulator/CHECKSUMS.sha256). The file is hashed, never read."""
    try:
        return hashlib.sha256((ROOT / "emulator" / "emulator.py").read_bytes()).hexdigest()
    except OSError:
        return None


def facts():
    return {"host": platform.node(), "cpu": cpu_name(), "cores": os.cpu_count(),
            "ram_bytes": ram_bytes(), "os": os_name(), "python": platform.python_version(),
            "docker": docker(), "git": git(), "emulator_sha256": emulator_sha256()}


def machine_id(f, machines):
    """The id whose host and Docker VM match these facts, or None."""
    d = f.get("docker") or {}
    for m in machines:
        if (m["host"] == f.get("host") and m["docker_cpus"] == d.get("cpus")
                and m["docker_mem_bytes"] == d.get("mem_bytes")):
            return m["id"]
    return None


def load_machines():
    return json.loads(MACHINES.read_text())["machines"]


def resolve(allow_unknown=False):
    """facts() plus the id. An unknown machine stops the run, so no result is filed
    under the wrong machine, unless allow_unknown is set (then id is None)."""
    f = facts()
    f["id"] = machine_id(f, load_machines())
    if f["id"] is None and not allow_unknown:
        d = f.get("docker") or {}
        sys.exit(f"  this machine is not in {MACHINES.relative_to(ROOT)}:\n"
                 f"    host {f['host']!r}, Docker VM {d.get('cpus')} CPU, {d.get('mem_bytes')} bytes\n"
                 f"  add it there and as a row in docs/benchmarks.md#machines (a resized Docker VM\n"
                 f"  is a new machine), or pass --allow-unknown-machine for a check you will not cite")
    return f
