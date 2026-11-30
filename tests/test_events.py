import random
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from events import AIRLINES, AIRPORTS, generate_flight_event  # noqa: E402

NOW = 1_700_000_000


def make(n=2000, bad_rate=0.0, seed=1):
    rng = random.Random(seed)
    return [generate_flight_event(rng, now=NOW, bad_rate=bad_rate) for _ in range(n)]


def test_clean_events_are_valid_and_consistent():
    for e in make():
        assert e["event_id"] and e["airline"] in AIRLINES
        assert e["origin"] in AIRPORTS and e["destination"] in AIRPORTS
        assert e["origin"] != e["destination"]
        assert 0 <= e["delay_minutes"] <= 300
        if e["status"] == "Cancelled":
            assert e["actual_departure"] is None
        else:
            assert e["actual_departure"] == e["scheduled_departure"] + e["delay_minutes"] * 60
        if e["status"] == "On Time":
            assert e["delay_minutes"] <= 5
        if e["status"] == "Delayed":
            assert e["delay_minutes"] >= 6


def test_event_ids_are_unique():
    ids = [e["event_id"] for e in make()]
    assert len(set(ids)) == len(ids)


def test_bad_records_are_injected_at_roughly_the_requested_rate():
    events = make(n=5000, bad_rate=0.1)
    bad = [
        e for e in events
        if e["event_id"] is None or e["airline"] is None or e["delay_minutes"] < 0
    ]
    assert 0.07 < len(bad) / len(events) < 0.13
