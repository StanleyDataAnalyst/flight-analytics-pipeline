"""Synthetic flight event generator.

The data is SIMULATED, but internally consistent: status, delay and departure times
agree with each other, so downstream aggregations (delay by airline / route) are meaningful.
A small share of events is deliberately corrupted so the pipeline's data-quality
layer (quarantine table) has something to catch.
"""
import random
import time
import uuid

AIRLINES = ["KL", "BA", "LH", "AF", "EK", "UA"]
AIRPORTS = ["AMS", "LHR", "FRA", "CDG", "JFK", "DXB", "MAD", "WAW", "LIS", "IST"]
GATES = ["A1", "A2", "B1", "B2", "C3", "D4"]

# Per-airline average delay bias (minutes) so the dashboard shows real differences.
AIRLINE_DELAY_BIAS = {"KL": 0, "BA": 6, "LH": 3, "AF": 8, "EK": -2, "UA": 10}


def generate_flight_event(rng=random, now=None, bad_rate=0.0):
    """Return one flight event as a dict (JSON-serialisable)."""
    now = int(time.time() if now is None else now)
    airline = rng.choice(AIRLINES)
    origin, destination = rng.sample(AIRPORTS, 2)
    scheduled = now + rng.randint(-1800, 3600)

    roll = rng.random()
    if roll < 0.03:
        status, delay, actual = "Cancelled", 0, None
    elif roll < 0.60:
        status, delay = "On Time", rng.randint(0, 5)
        actual = scheduled + delay * 60
    else:
        delay = max(6, int(rng.expovariate(1 / 35)) + 6 + AIRLINE_DELAY_BIAS[airline])
        delay = min(delay, 300)
        status, actual = "Delayed", scheduled + delay * 60

    event = {
        "event_id": str(uuid.uuid4()),
        "flight_id": f"{airline}{rng.randint(100, 9999)}",
        "airline": airline,
        "origin": origin,
        "destination": destination,
        "scheduled_departure": scheduled,
        "actual_departure": actual,
        "status": status,
        "delay_minutes": delay,
        "gate": rng.choice(GATES),
    }

    if rng.random() < bad_rate:
        corruption = rng.choice(["negative_delay", "missing_airline", "missing_id"])
        if corruption == "negative_delay":
            event["delay_minutes"] = -rng.randint(1, 60)
        elif corruption == "missing_airline":
            event["airline"] = None
        else:
            event["event_id"] = None
    return event
