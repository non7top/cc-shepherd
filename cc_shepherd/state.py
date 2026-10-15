"""
Shared "when was each session last poked" log. The poke loop and the
--watch-list viewer are separate processes - the loop's own in-memory
last_poked_at dict (daemon.py) is just for its interval math and isn't
visible to anything else - so this is the only way the viewer can show a
"last poked" column at all.
"""
import os
import json
import tempfile

STATE_DIR = os.path.join(os.path.expanduser("~"), ".cache", "cc-shepherd")
POKE_LOG_PATH = os.path.join(STATE_DIR, "last_poked.json")


def _read_raw() -> dict:
    try:
        with open(POKE_LOG_PATH, "r", encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return {}


def read_last_poked() -> dict:
    """session name -> unix timestamp (float) of the last successful poke."""
    return _read_raw()


def record_poke(session_name: str, when: float) -> None:
    os.makedirs(STATE_DIR, exist_ok=True)
    data = _read_raw()
    data[session_name] = when
    # Write-then-rename so a concurrent reader never sees a half-written file.
    fd, tmp_path = tempfile.mkstemp(dir=STATE_DIR, prefix=".last_poked-")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f)
        os.replace(tmp_path, POKE_LOG_PATH)
    except OSError:
        try:
            os.remove(tmp_path)
        except OSError:
            pass
