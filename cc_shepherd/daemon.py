"""
Standalone watcher: a watcher process over coding sessions, per project.md.
It "subscribes" to other Claude Code sessions' got-to-idle transitions and
also pokes idle sessions every 10 minutes regardless.

There's no real subscribe/push primitive in the wire protocol (see
protocol.py) - an idle session only ever sees an inbound message if
something makes it look. So "subscribe to got-to-idle events" is
implemented here, not on the wire: a short watch tick polls session status
and diffs it against what it saw last tick, firing a poke the moment a
session's status flips to "idle" (the event), independently of the slower
10-minute periodic nag that keeps re-poking a session that stays idle.

Generic to any Claude Code session, unlike claude_chatter's --prime hack,
which exists only because Antigravity specifically has no native wake path.
"""
import os
import time
import asyncio
import logging

from .protocol import ClaudeMessagingProtocol
from .state import record_poke

logger = logging.getLogger("cc_shepherd")

DEFAULT_INTERVAL_SECONDS = 600  # 10 minutes: periodic re-poke of a still-idle session
DEFAULT_WATCH_INTERVAL_SECONDS = 20  # how often to check for got-to-idle transitions
DEFAULT_LIST_LOG_INTERVAL_SECONDS = 60  # how often to log the current session list, independent of poking
DEFAULT_POKE_MESSAGE = (
    "Automated check-in from cc-shepherd, a background watcher - not a request for a status report, "
    "a prompt to keep working. Do not just describe where things stand; act, then end your turn:\n\n"
    "- If you have a read_messages tool, call it now and act on anything relevant. If you don't have "
    "one, skip this - it means this session isn't wired for cross-session messaging and that's fine.\n"
    "- If you have unfinished work from what you were given, continue it now.\n"
    "- If you hit a real blocker, try to resolve or work around it yourself before giving up on it.\n"
    "- If everything you were given is done and this is a GitHub repo, check for open issues and start "
    "on one.\n"
    "- Only if none of the above leaves anything to do, say so briefly and stop - don't just report "
    "status back to this message instead of doing any of the above."
)


async def run_poke_loop(
    protocol: ClaudeMessagingProtocol,
    interval_seconds: int = DEFAULT_INTERVAL_SECONDS,
    watch_interval_seconds: int = DEFAULT_WATCH_INTERVAL_SECONDS,
    poke_message: str = DEFAULT_POKE_MESSAGE,
    stop_event: "asyncio.Event | None" = None,
    list_log_interval_seconds: int = DEFAULT_LIST_LOG_INTERVAL_SECONDS,
):
    protocol.register_session_descriptor(session_name=protocol.session_name, kind="bg")
    listener_task = asyncio.create_task(protocol.start_bridge_listener())
    stop_event = stop_event or asyncio.Event()

    last_status: dict = {}      # session name -> status last seen
    last_poked_at: dict = {}    # session name -> monotonic time of last poke
    # time.monotonic() counts from boot, not process start, so 0.0 here would make the
    # periodic log below fire on the very first tick too - right next to the "new
    # session(s)" line that tick already logs, showing the same names twice in a row.
    last_list_logged_at = time.monotonic()

    try:
        while not stop_event.is_set():
            try:
                peers = await protocol.discover_sessions()
            except OSError as e:
                logger.error(f"Session discovery failed: {e}")
                peers = {}

            now = time.monotonic()
            previously_known = set(last_status)
            seen_names = set()
            for name, peer in peers.items():
                if peer.get("pid") == os.getpid():
                    continue
                seen_names.add(name)
                status = peer.get("status")
                was_idle = last_status.get(name) == "idle"
                last_status[name] = status

                if status != "idle":
                    continue

                just_went_idle = not was_idle
                due_for_periodic_nag = now - last_poked_at.get(name, 0) >= interval_seconds
                if not (just_went_idle or due_for_periodic_nag):
                    continue

                result = await protocol.send_to_claude(name, poke_message)
                last_poked_at[name] = now
                if result.get("success"):
                    record_poke(name, time.time())  # wall-clock: shared with --watch-list, a separate process
                    reason = "just went idle" if just_went_idle else "still idle"
                    logger.info(f"Poked '{name}' (pid {peer['pid']}, {reason}).")
                else:
                    logger.warning(f"Failed to poke '{name}': {result.get('error')}")

            joined = seen_names - previously_known
            if joined:
                logger.info(f"New session(s): {', '.join(sorted(joined))}")

            # Forget sessions that disappeared, so a later same-named session
            # isn't treated as "already seen idle" from a stale entry.
            gone = previously_known - seen_names
            if gone:
                logger.info(f"Session(s) gone: {', '.join(sorted(gone))}")
            for stale_name in gone:
                last_status.pop(stale_name, None)
                last_poked_at.pop(stale_name, None)

            if now - last_list_logged_at >= list_log_interval_seconds:
                logger.info(f"Active sessions ({len(seen_names)}): {', '.join(sorted(seen_names)) or 'none'}")
                last_list_logged_at = now

            try:
                await asyncio.wait_for(stop_event.wait(), timeout=watch_interval_seconds)
            except asyncio.TimeoutError:
                pass
    finally:
        listener_task.cancel()
        try:
            await listener_task
        except (asyncio.CancelledError, Exception):
            pass
        protocol.cleanup_session_descriptor()
        protocol.cleanup_socket()
        logger.info("cc-shepherd watcher shut down gracefully.")
