"""
Standalone watcher: a watcher process over coding sessions, per project.md.
It polls other Claude Code sessions' status and pokes the ones that have
been idling, backing off the poke rate the longer a session stays idle.

There's no real subscribe/push primitive in the wire protocol (see
claude-chatter) - an idle session only ever sees an inbound message if
something makes it look. A short watch tick polls session status and diffs
it against what it saw last tick to track how long each session has been
continuously idle.

A session isn't poked the instant it goes idle - short idle blips (reading
output, switching tabs) shouldn't trigger a poke. It has to stay idle for
DEFAULT_IDLE_THRESHOLD_SECONDS before the first poke. From there it's poked
again every DEFAULT_IDLE_THRESHOLD_SECONDS for DEFAULT_MAX_EARLY_POKES
pokes, then the cadence backs off to DEFAULT_BACKOFF_INTERVAL_SECONDS for as
long as it stays idle, so a long-idle session doesn't get poked every 15
minutes forever.

Generic to any Claude Code session, unlike claude_chatter's --prime hack,
which exists only because Antigravity specifically has no native wake path.
"""
import os
import time
import asyncio
import logging

from claude_chatter import ClaudeClient

from .state import record_poke

logger = logging.getLogger("cc_shepherd")

AGENT = "cc-shepherd"

DEFAULT_IDLE_THRESHOLD_SECONDS = 900  # 15 minutes: idle time before poking starts, and the cadence for the early pokes
DEFAULT_MAX_EARLY_POKES = 4  # how many pokes at DEFAULT_IDLE_THRESHOLD_SECONDS cadence before backing off
DEFAULT_BACKOFF_INTERVAL_SECONDS = 3600  # 1 hour: poke cadence once DEFAULT_MAX_EARLY_POKES has been reached
DEFAULT_WATCH_INTERVAL_SECONDS = 20  # how often to check session status
POKE_REPLY_SECONDS = 120  # idle again this soon after a poke: it only answered the poke
DEFAULT_LIST_LOG_INTERVAL_SECONDS = 60  # how often to log the current session list, independent of poking
DEFAULT_POKE_MESSAGE = (
    "Automated check-in from cc-shepherd, a background watcher - not a request for a status report, "
    "a prompt to keep working. This is sent on a repeating schedule, so seeing it again, including "
    "with the same content, is expected and not a sign of anything wrong.\n\n"
    "Do not just describe where things stand; act, then end your turn:\n\n"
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
    protocol: ClaudeClient,
    idle_threshold_seconds: int = DEFAULT_IDLE_THRESHOLD_SECONDS,
    max_early_pokes: int = DEFAULT_MAX_EARLY_POKES,
    backoff_interval_seconds: int = DEFAULT_BACKOFF_INTERVAL_SECONDS,
    watch_interval_seconds: int = DEFAULT_WATCH_INTERVAL_SECONDS,
    poke_message: str = DEFAULT_POKE_MESSAGE,
    stop_event: "asyncio.Event | None" = None,
    list_log_interval_seconds: int = DEFAULT_LIST_LOG_INTERVAL_SECONDS,
):
    protocol.register_session_descriptor(session_name=protocol.session_name, kind="bg", agent=AGENT)
    listener_task = asyncio.create_task(protocol.start_bridge_listener())
    stop_event = stop_event or asyncio.Event()

    last_status: dict = {}      # session name -> status last seen
    idle_since: dict = {}       # session name -> monotonic time it became (continuously) idle
    poke_count: dict = {}       # session name -> pokes sent during the current idle streak
    last_poked_at: dict = {}    # session name -> monotonic time of last poke this idle streak
    # time.monotonic() counts from boot, not process start, so 0.0 here would make the
    # periodic log below fire on the very first tick too - right next to the "new
    # session(s)" line that tick already logs, showing the same names twice in a row.
    last_list_logged_at = time.monotonic()

    try:
        while not stop_event.is_set():
            try:
                peers = await protocol.verify_and_purge_sessions()
            except OSError as e:
                logger.error(f"Session discovery failed: {e}")
                peers = {}

            now = time.monotonic()
            previously_known = set(last_status)
            seen_names = set()
            for name, peer in peers.items():
                if peer.get("pid") == os.getpid() or peer.get("agent") == AGENT:
                    continue
                seen_names.add(name)
                status = peer.get("status")
                was_idle = last_status.get(name) == "idle"
                last_status[name] = status

                if status != "idle":
                    continue

                if not was_idle and now - last_poked_at.get(name, float("-inf")) > POKE_REPLY_SECONDS:
                    idle_since[name] = now
                    poke_count[name] = 0
                    last_poked_at.pop(name, None)

                count = poke_count.get(name, 0)
                early = count < max_early_pokes
                cadence = idle_threshold_seconds if early else backoff_interval_seconds
                reference_time = last_poked_at.get(name, idle_since.get(name, now))
                if now - reference_time < cadence:
                    continue

                result = await protocol.send_to_claude(name, poke_message)
                last_poked_at[name] = now
                poke_count[name] = count + 1
                if result.get("success"):
                    record_poke(name, time.time())  # wall-clock: shared with --watch-list, a separate process
                    phase = f"early poke {count + 1}/{max_early_pokes}" if early else "backed off, hourly"
                    logger.info(f"Poked '{name}' (pid {peer['pid']}, {phase}).")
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
                idle_since.pop(stale_name, None)
                poke_count.pop(stale_name, None)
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
