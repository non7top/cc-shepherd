import sys
import time
import curses
import signal
import asyncio
import argparse
import logging

from claude_chatter import ClaudeClient

from .daemon import (
    run_poke_loop,
    DEFAULT_IDLE_THRESHOLD_SECONDS,
    DEFAULT_MAX_EARLY_POKES,
    DEFAULT_BACKOFF_INTERVAL_SECONDS,
    DEFAULT_WATCH_INTERVAL_SECONDS,
    DEFAULT_POKE_MESSAGE,
)
from .state import read_last_poked
from .display import session_rows, COLUMN_HEADER, format_row
from .tui import run_with_ui

logging.basicConfig(level=logging.INFO, stream=sys.stderr, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("cc_shepherd")
# The library logs every session scan at INFO.
logging.getLogger("claude_chatter").setLevel(logging.WARNING)

DEFAULT_LIST_REFRESH_SECONDS = 60  # 1 minute


def _set_terminal_title(title):
    if sys.stdout.isatty():
        sys.stdout.write(f"\033]0;{title}\007")
        sys.stdout.flush()


def _print_session_table(peers, last_poked=None):
    last_poked = last_poked or {}
    print(COLUMN_HEADER)
    for name, pid, status, poked, socket in session_rows(peers, last_poked):
        print(format_row(name, pid, status, poked, socket))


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
                peers = asyncio.run(protocol.verify_and_purge_sessions())
                last_poked = read_last_poked()
                max_y, max_x = stdscr.getmaxyx()
                stdscr.erase()
                header = f"cc-shepherd  |  {len(peers)} active  |  refresh {refresh_seconds}s  |  {time.strftime('%H:%M:%S')}  |  q to quit"
                stdscr.addstr(0, 0, header[: max_x - 1])
                stdscr.addstr(2, 0, COLUMN_HEADER[: max_x - 1])
                row = 3
                for name, pid, status, poked, socket in session_rows(peers, last_poked):
                    if row >= max_y - 1:
                        break
                    stdscr.addstr(row, 0, format_row(name, pid, status, poked, socket)[: max_x - 1])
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
    parser.add_argument("--name", default="shepherd-monitor", help="Session name to announce (default: shepherd-monitor)")
    parser.add_argument("--socket", help="Bridge socket path override")
    parser.add_argument(
        "--idle-threshold", type=int, default=DEFAULT_IDLE_THRESHOLD_SECONDS,
        help="Seconds a session must stay continuously idle before it's first poked, and the poke cadence for the first --max-early-pokes pokes (default: 900 / 15min)",
    )
    parser.add_argument(
        "--max-early-pokes", type=int, default=DEFAULT_MAX_EARLY_POKES,
        help="How many pokes to send at --idle-threshold cadence before backing off to --backoff-interval (default: 4)",
    )
    parser.add_argument(
        "--backoff-interval", type=int, default=DEFAULT_BACKOFF_INTERVAL_SECONDS,
        help="Poke cadence, in seconds, once --max-early-pokes has been reached while still idle (default: 3600 / 1h)",
    )
    parser.add_argument("--watch-interval", type=int, default=DEFAULT_WATCH_INTERVAL_SECONDS, help="Seconds between checks of session status (default: 20)")
    parser.add_argument("--message", default=DEFAULT_POKE_MESSAGE, help="Poke message text sent to each idle session")
    parser.add_argument("--list", action="store_true", help="List active sessions once and exit (no loop)")
    parser.add_argument(
        "--watch-list", action="store_true",
        help=f"Keep reprinting the active-session list, refreshed every --list-refresh seconds (default: {DEFAULT_LIST_REFRESH_SECONDS}), until Ctrl-C. Read-only: does not poke anyone.",
    )
    parser.add_argument("--list-refresh", type=int, default=DEFAULT_LIST_REFRESH_SECONDS, help="Seconds between refreshes for --watch-list (default: 60)")
    parser.add_argument("--send", nargs=2, metavar=("SESSION", "MESSAGE"), help="Send one message and exit (no loop)")
    parser.add_argument(
        "--ui", dest="ui", action="store_true", default=None,
        help="Show the live session table alongside the poke loop, in the same process (default: on when stdout is a terminal)",
    )
    parser.add_argument("--no-ui", dest="ui", action="store_false", help="Plain scrolling log output instead of the live table")
    args = parser.parse_args()

    protocol = ClaudeClient(bridge_socket_path=args.socket, session_name=args.name, enable_storage=False)

    if args.list:
        peers = asyncio.run(protocol.verify_and_purge_sessions())
        _print_session_table(peers, read_last_poked())
        return

    if args.watch_list:
        _set_terminal_title(f"cc-shepherd --watch-list ({args.name})")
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

    _set_terminal_title(f"cc-shepherd ({args.name})")

    use_ui = args.ui if args.ui is not None else sys.stdout.isatty()
    if use_ui:
        run_with_ui(
            protocol, args.idle_threshold, args.max_early_pokes, args.backoff_interval,
            args.watch_interval, args.message, args.list_refresh,
        )
        return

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
            idle_threshold_seconds=args.idle_threshold,
            max_early_pokes=args.max_early_pokes,
            backoff_interval_seconds=args.backoff_interval,
            watch_interval_seconds=args.watch_interval,
            poke_message=args.message,
            stop_event=stop_event,
            list_log_interval_seconds=args.list_refresh,
        )

    asyncio.run(_run())


if __name__ == "__main__":
    main()
