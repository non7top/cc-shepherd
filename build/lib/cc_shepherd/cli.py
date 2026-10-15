import sys
import time
import signal
import asyncio
import argparse
import logging

from .protocol import ClaudeMessagingProtocol
from .daemon import run_poke_loop, DEFAULT_INTERVAL_SECONDS, DEFAULT_WATCH_INTERVAL_SECONDS, DEFAULT_POKE_MESSAGE

logging.basicConfig(level=logging.INFO, stream=sys.stderr, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("cc_shepherd")

DEFAULT_LIST_REFRESH_SECONDS = 60  # 1 minute

_CLEAR_SCREEN = "\033[2J\033[H"


def _print_session_table(peers):
    print(f"{'NAME':<30}{'PID':<10}{'STATUS':<10}SOCKET")
    for name, peer in sorted(peers.items()):
        print(f"{name:<30}{str(peer.get('pid')):<10}{str(peer.get('status')):<10}{peer.get('socket')}")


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
        _print_session_table(peers)
        return

    if args.watch_list:
        try:
            while True:
                peers = asyncio.run(protocol.discover_sessions())
                print(_CLEAR_SCREEN, end="")
                print(f"cc-shepherd: active sessions as of {time.strftime('%Y-%m-%d %H:%M:%S')} (refresh every {args.list_refresh}s, Ctrl-C to quit)\n")
                _print_session_table(peers)
                time.sleep(args.list_refresh)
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
