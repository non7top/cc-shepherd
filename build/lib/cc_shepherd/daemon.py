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

logger = logging.getLogger("cc_shepherd")

DEFAULT_INTERVAL_SECONDS = 600  # 10 minutes: periodic re-poke of a still-idle session
DEFAULT_WATCH_INTERVAL_SECONDS = 20  # how often to check for got-to-idle transitions
DEFAULT_POKE_MESSAGE = (
    "Scheduled check-in from cc-shepherd: if you have unread cross-session messages, call read_messages now.\n\n"
    "Also take stock of where things stand:\n"
    "- Have you completed the task(s) you were given?\n"
    "- Have you completed all the work you were instructed to do?\n"
    "- Did you face any real blockers that prevent further work?\n"
    "- If so, can the work continue once those blockers are clarified?\n"
    "- If this is a GitHub repo, are there any open issues you could pick up and work on?"
)


async def run_poke_loop(
    protocol: ClaudeMessagingProtocol,
    interval_seconds: int = DEFAULT_INTERVAL_SECONDS,
    watch_interval_seconds: int = DEFAULT_WATCH_INTERVAL_SECONDS,
    poke_message: str = DEFAULT_POKE_MESSAGE,
    stop_event: "asyncio.Event | None" = None,
):
    protocol.register_session_descriptor(session_name=protocol.session_name, kind="bg")
    listener_task = asyncio.create_task(protocol.start_bridge_listener())
    stop_event = stop_event or asyncio.Event()

    last_status: dict = {}      # session name -> status last seen
    last_poked_at: dict = {}    # session name -> monotonic time of last poke

    try:
        while not stop_event.is_set():
            try:
                peers = await protocol.discover_sessions()
            except OSError as e:
                logger.error(f"Session discovery failed: {e}")
                peers = {}

            now = time.monotonic()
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
                    reason = "just went idle" if just_went_idle else "still idle"
                    logger.info(f"Poked '{name}' (pid {peer['pid']}, {reason}).")
                else:
                    logger.warning(f"Failed to poke '{name}': {result.get('error')}")

            # Forget sessions that disappeared, so a later same-named session
            # isn't treated as "already seen idle" from a stale entry.
            for stale_name in set(last_status) - seen_names:
                last_status.pop(stale_name, None)
                last_poked_at.pop(stale_name, None)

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
