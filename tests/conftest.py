"""Shared fixtures. Nothing here imports emulator internals."""
import importlib.util, json, pathlib, socket, sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
SCHEMA = ROOT / "emulator" / "schema.json"
SAMPLES = ROOT / "emulator" / "sample-payloads"

# connector.py imports its sibling runs.py, as it does in the pulse-py image (/app)
sys.path.insert(0, str(ROOT / "src" / "ingestion"))


def load(path, name):
    """Import a module by path. Needed because some tool folders are hyphenated."""
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def schema():
    return json.loads(SCHEMA.read_text())


def sample(name):
    return (SAMPLES / name).read_text().strip()


def port_open(host, port, timeout=1.0):
    try:
        socket.create_connection((host, port), timeout=timeout).close()
        return True
    except OSError:
        return False
