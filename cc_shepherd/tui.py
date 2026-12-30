"""
Combined view: runs the poke loop and a curses table in one process, instead
of needing the plain log output (daemon.py's run_poke_loop on its own) in one
terminal and --watch-list in another. Log records are captured into a buffer
and drawn under the table instead of going to stderr, since interleaving
plain log lines with curses redraws corrupts the screen.
"""
import time
import curses
import signal
import asyncio
import logging
from collections import deque

from .state import read_last_poked
from .display import session_rows, COLUMN_HEADER, format_row
from .daemon import run_poke_loop

LOG_BUFFER_LINES = 200


class _DequeLogHandler(logging.Handler):
    def __init__(self, buffer: deque):
        super().__init__()
        self.buffer = buffer

    def emit(self, record):
        self.buffer.append(self.format(record))


def run_with_ui(
    protocol, idle_threshold_seconds, max_early_pokes, backoff_interval_seconds,
    watch_interval_seconds, poke_message, list_refresh_seconds,
):
    log_buffer = deque(maxlen=LOG_BUFFER_LINES)
    handler = _DequeLogHandler(log_buffer)
    handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))

    root_logger = logging.getLogger()
    original_handlers = root_logger.handlers[:]
    root_logger.handlers = [handler]
    try:
        curses.wrapper(
            lambda stdscr: asyncio.run(
                _async_main(
                    stdscr, protocol, idle_threshold_seconds, max_early_pokes, backoff_interval_seconds,
                    watch_interval_seconds, poke_message, list_refresh_seconds, log_buffer,
                )
            )
        )
    finally:
        root_logger.handlers = original_handlers


async def _async_main(
    stdscr, protocol, idle_threshold_seconds, max_early_pokes, backoff_interval_seconds,
    watch_interval_seconds, poke_message, list_refresh_seconds, log_buffer,
):
    curses.curs_set(0)
    stdscr.nodelay(True)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except (NotImplementedError, RuntimeError):
            pass

    poke_task = asyncio.create_task(run_poke_loop(
        protocol,
        idle_threshold_seconds=idle_threshold_seconds,
        max_early_pokes=max_early_pokes,
        backoff_interval_seconds=backoff_interval_seconds,
        watch_interval_seconds=watch_interval_seconds,
        poke_message=poke_message,
        stop_event=stop_event,
        list_log_interval_seconds=list_refresh_seconds,
    ))
    draw_task = asyncio.create_task(_draw_loop(stdscr, protocol, list_refresh_seconds, stop_event, log_buffer))

    # A crashed poke loop must end the UI too, or the table looks alive while nothing is poked.
    await asyncio.wait({poke_task, draw_task}, return_when=asyncio.FIRST_COMPLETED)
    stop_event.set()
    await draw_task
    await poke_task


async def _draw_loop(stdscr, protocol, refresh_seconds, stop_event, log_buffer):
    next_draw = 0.0
    while not stop_event.is_set():
        now = time.time()
        if now >= next_draw:
            peers = await protocol.verify_and_purge_sessions()
            _redraw(stdscr, peers, read_last_poked(), refresh_seconds, log_buffer)
            next_draw = now + refresh_seconds
        ch = stdscr.getch()
        if ch in (ord("q"), ord("Q")):
            return
        await asyncio.sleep(0.2)


def _redraw(stdscr, peers, last_poked, refresh_seconds, log_buffer):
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

    log_start = row + 2
    if log_start < max_y - 1:
        stdscr.addstr(log_start - 1, 0, "-- activity --"[: max_x - 1])
        available = max_y - 1 - log_start
        for i, line in enumerate(list(log_buffer)[-available:]):
            stdscr.addstr(log_start + i, 0, line[: max_x - 1])

    stdscr.refresh()
