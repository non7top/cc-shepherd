import asyncio
import builtins
import json
import os

import pytest
from claude_chatter import ClaudeWire

from cc_shepherd import daemon
from cc_shepherd.protocol import ClaudeMessagingProtocol


def _write_session(directory, pid, name, **extra):
    meta = {"pid": pid, "name": name, "procStart": ClaudeWire.compute_proc_start(pid), **extra}
    (directory / f"{pid}-{name}.json").write_text(json.dumps(meta))


def _client(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    client = ClaudeMessagingProtocol(session_name="shepherd", bridge_socket_path=str(tmp_path / "s.sock"))
    os.makedirs(client.sessions_dir, exist_ok=True)
    return client


@pytest.fixture
def no_keys(monkeypatch):
    real_open = builtins.open
    reads = []

    # Recorded, not raised: the library swallows exceptions around key reads.
    def guarded(file, *args, **kwargs):
        if str(file).endswith(".key"):
            reads.append(str(file))
        return real_open(file, *args, **kwargs)

    monkeypatch.setattr(builtins, "open", guarded)
    yield
    assert reads == []


def test_discovery_and_send_never_read_keys(tmp_path, monkeypatch, no_keys):
    client = _client(tmp_path, monkeypatch)
    sessions = tmp_path / ".claude" / "sessions"
    received = []

    async def run():
        async def serve(reader, writer):
            received.append(await reader.readline())
            writer.close()

        sock = str(tmp_path / "peer.sock")
        server = await asyncio.start_unix_server(serve, sock)
        _write_session(sessions, os.getppid(), "peer", messagingSocketPath=sock)
        fd = os.open(sessions / f"{os.getppid()}.abc.key", os.O_WRONLY | os.O_CREAT, 0o600)
        os.write(fd, b'{"peerToken": "secret"}')
        os.close(fd)
        async with server:
            result = await client.send_to_claude("peer", "hi")
        return result

    assert asyncio.run(run())["success"]
    assert json.loads(received[0])["type"] == "user"


def test_inbound_never_reads_keys(tmp_path, monkeypatch, no_keys):
    client = _client(tmp_path, monkeypatch)
    _write_session(tmp_path / ".claude" / "sessions", os.getpid(), "me")
    (tmp_path / ".claude" / "sessions").joinpath(f"{os.getpid()}.abc.key").touch()

    async def run():
        task = asyncio.create_task(client.start_bridge_listener())
        while not os.path.exists(client.bridge_socket_path):
            await asyncio.sleep(0.01)
        reader, writer = await asyncio.open_unix_connection(client.bridge_socket_path)
        writer.write(b'{"type": "user", "message": {"content": "x"}}\n')
        writer.write_eof()
        await asyncio.wait_for(reader.read(), 2)
        writer.close()
        task.cancel()

    asyncio.run(run())


def test_same_name_sessions_are_both_listed(tmp_path, monkeypatch):
    client = _client(tmp_path, monkeypatch)
    sessions = tmp_path / ".claude" / "sessions"
    _write_session(sessions, os.getpid(), "dup")
    _write_session(sessions, os.getppid(), "dup")
    assert len(asyncio.run(client.discover_sessions())) == 2


def test_reused_pid_is_stale_and_foreign_domain_is_untouched(tmp_path, monkeypatch):
    client = _client(tmp_path, monkeypatch)
    sessions = tmp_path / ".claude" / "sessions"
    (sessions / "reused.json").write_text(json.dumps({"pid": os.getpid(), "name": "old", "procStart": "1"}))
    (sessions / "foreign.json").write_text(json.dumps({"pid": 999999999, "pidDomain": "linux:other:pid:[1]"}))
    assert asyncio.run(client.discover_sessions()) == {}
    assert not (sessions / "reused.json").exists()
    assert (sessions / "foreign.json").exists()


def _poke_times(monkeypatch, status_at, ticks, agent="claude"):
    """Runs the loop on a fake clock, one tick per second; returns when each poke happened."""
    clock = {"t": 0}
    pokes = []
    stop = asyncio.Event()

    class Fake:
        session_name = "shepherd"

        def register_session_descriptor(self, **kwargs):
            pass

        async def start_bridge_listener(self):
            await asyncio.Event().wait()

        def cleanup_session_descriptor(self):
            pass

        def cleanup_socket(self):
            pass

        async def discover_sessions(self):
            clock["t"] += 1
            if clock["t"] >= ticks:
                stop.set()
            return {"a": {"pid": -1,"agent": agent, "status": status_at(clock["t"], pokes)}}

        async def send_to_claude(self, name, message):
            pokes.append(clock["t"])
            return {"success": True}

    monkeypatch.setattr(daemon.time, "monotonic", lambda: clock["t"])
    monkeypatch.setattr(daemon, "record_poke", lambda *a: None)
    asyncio.run(daemon.run_poke_loop(
        Fake(), idle_threshold_seconds=1000, max_early_pokes=2, backoff_interval_seconds=4000,
        watch_interval_seconds=0, stop_event=stop,
    ))
    return pokes


def _busy_after_poke(seconds):
    return lambda t, pokes: "busy" if pokes and t - pokes[-1] <= seconds else "idle"


def test_answering_a_poke_keeps_the_backoff(monkeypatch):
    pokes = _poke_times(monkeypatch, _busy_after_poke(30), 11000)
    assert [b - a for a, b in zip(pokes, pokes[1:])][-1] >= 4000


def test_long_work_after_a_poke_resets_the_streak(monkeypatch):
    pokes = _poke_times(monkeypatch, _busy_after_poke(600), 11000)
    assert max(b - a for a, b in zip(pokes, pokes[1:])) < 2000


def test_other_shepherds_are_not_poked(monkeypatch):
    assert _poke_times(monkeypatch, lambda t, p: "idle", 3000, agent="cc-shepherd") == []
