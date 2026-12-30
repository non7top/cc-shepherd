import asyncio

from cc_shepherd import daemon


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

        async def verify_and_purge_sessions(self):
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
