"""Shared session-table formatting for the one-shot list, --watch-list, and the combined UI."""
import time


def format_ago(timestamp):
    if timestamp is None:
        return "never"
    delta = max(0, time.time() - timestamp)
    if delta < 60:
        return f"{int(delta)}s ago"
    if delta < 3600:
        return f"{int(delta // 60)}m ago"
    return f"{int(delta // 3600)}h ago"


def session_rows(peers, last_poked):
    rows = []
    for name, peer in sorted(peers.items()):
        rows.append((name, str(peer.get("pid")), str(peer.get("status")), format_ago(last_poked.get(name)), peer.get("socket") or ""))
    return rows


COLUMN_HEADER = f"{'NAME':<30} {'PID':<10}{'STATUS':<10}{'LAST POKED':<12}SOCKET"


def format_row(name, pid, status, poked, socket):
    return f"{name:<30} {pid:<10}{status:<10}{poked:<12}{socket}"
