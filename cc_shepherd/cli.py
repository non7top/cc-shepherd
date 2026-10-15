import sys
import time
import curses
import signal
import asyncio
import argparse
import logging

from .protocol import ClaudeMessagingProtocol
from .daemon import run_poke_loop, DEFAULT_INTERVAL_SECONDS, DEFAULT_WATCH_INTERVAL_SECONDS, DEFAULT_POKE_MESSAGE
from .state import read_last_poked

logging.basicConfig(level=logging.INFO, stream=sys.stderr, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("cc_shepherd")

DEFAULT_LIST_REFRESH_SECONDS = 60  # 1 minute


def _format_ago(timestamp):
    if timestamp is None:
        return "never"
    delta = max(0, time.time() - timestamp)
    if delta < 60:
        return f"{int(delta)}s ago"
    if delta < 3600:
        return f"{int(delta // 60)}m ago"
    return f"{int(delta // 3600)}h ago"


def _session_rows(peers, last_poked):
    rows = []
    for name, peer in sorted(peers.items()):
        rows.append((name, str(peer.get("pid")), str(peer.get("status")), _format_ago(last_poked.get(name)), peer.get("socket") or ""))
    return rows


def _print_session_table(peers, last_poked=None):
    last_poked = last_poked or {}
    print(f"{'NAME':<30}{'PID':<10}{'STATUS':<10}{'LAST POKED (GIT TEST)':<24}SOCKET")  # TEMP marker: verifying git+file:// refresh, revert after test
    for name, pid, status, poked, socket in _session_rows(peers, last_poked):
        print(f"{name:<30}{pid:<10}{status:<10}{poked:<12}{socket}")


def _run_watch_list(protocol, refresh_seconds):
    """
    A real top/htop-style live view: redraws in place via curses (no
    scrollback flicker from clear-and-reprint), responds to 'q' immediately
    instead of being stuck inside a sleep() until the next refresh tick, and
    shows each session's last-poked time from the shared state log (state.py)
    - data this process has no other way to see, since poking happens in a
    separate daemon process.
    """
    def _loop(stdscr):
        curses.curs_set(0)
        stdscr.nodelay(True)
        stdscr.timeout(200)  # ms: how often to poll for a keypress between redraws
        next_draw = 0.0
        while True:
            now = time.time()
            if now >= next_draw:
                peers = asyncio.run(protocol.discover_sessions())
                last_poked = read_last_poked()
                max_y, max_x = stdscr.getmaxyx()
                stdscr.erase()
                header = f"cc-shepherd  |  {len(peers)} active  |  refresh {refresh_seconds}s  |  {time.strftime('%H:%M:%S')}  |  q to quit"
                stdscr.addstr(0, 0, header[: max_x - 1])
                col_header = f"{'NAME':<30}{'PID':<10}{'STATUS':<10}{'LAST POKED':<12}SOCKET"
                stdscr.addstr(2, 0, col_header[: max_x - 1])
                row = 3
                for name, pid, status, poked, socket in _session_rows(peers, last_poked):
                    if row >= max_y - 1:
                        break
                    line = f"{name:<30}{pid:<10}{status:<10}{poked:<12}{socket}"
                    stdscr.addstr(row, 0, line[: max_x - 1])
                    row += 1
                stdscr.refresh()
                next_draw = now + refresh_seconds
            ch = stdscr.getch()
            if ch in (ord("q"), ord("Q")):
                return

    curses.wrapper(_loop)


def main():
    parser = argparse.ArgumentParser(
        prog="cc-shepherd",
        description="Standalone daemon that periodically pokes idle Claude Code sessions so they check their inbox.",
    )
    parser.add_argument("--name", help="Session name to announce (default: derived from cwd)")
    parser.add_argument("--socket", help="Bridge socket path override")
    parser.add_argument("--interval", type=int, default=DEFAULT_INTERVAL_SECONDS, help="Seconds between periodic re-pokes of a still-idle session (default: 600)")
    parser.add_argument("--watch-interval", type=int, default=DEFAULT_WATCH_INTERVAL_SECONDS, help="Seconds between checks for got-to-idle transitions (default: 20)")
    parser.add_argument("--message", default=DEFAULT_POKE_MESSAGE, help="Poke message text sent to each idle session")
    parser.add_argument("--list", action="store_true", help="List active sessions once and exit (no loop)")
    parser.add_argument(
        "--watch-list", action="store_true",
        help=f"Keep reprinting the active-session list, refreshed every --list-refresh seconds (default: {DEFAULT_LIST_REFRESH_SECONDS}), until Ctrl-C. Read-only: does not poke anyone.",
    )
    parser.add_argument("--list-refresh", type=int, default=DEFAULT_LIST_REFRESH_SECONDS, help="Seconds between refreshes for --watch-list (default: 60)")
    parser.add_argument("--send", nargs=2, metavar=("SESSION", "MESSAGE"), help="Send one message and exit (no loop)")
    args = parser.parse_args()

    protocol = ClaudeMessagingProtocol(bridge_socket_path=args.socket, session_name=args.name)

    if args.list:
        peers = asyncio.run(protocol.discover_sessions())
        _print_session_table(peers, read_last_poked())
        return

    if args.watch_list:
        try:
            _run_watch_list(protocol, args.list_refresh)
        except KeyboardInterrupt:
            pass
        return

    if args.send:
        session, message = args.send
        result = asyncio.run(protocol.send_to_claude(session, message))
        print(result)
        sys.exit(0 if result.get("success") else 1)

    async def _run():
        stop_event = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                loop.add_signal_handler(sig, stop_event.set)
            except (NotImplementedError, RuntimeError):
                pass
        await run_poke_loop(
            protocol,
            interval_seconds=args.interval,
            watch_interval_seconds=args.watch_interval,
            poke_message=args.message,
            stop_event=stop_event,
        )

    asyncio.run(_run())


if __name__ == "__main__":
    main()
