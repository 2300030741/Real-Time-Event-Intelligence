import json
from datetime import datetime, timezone
import pytest
from app.contract import validate
from app.producer import generate


def event(**changes):
    return {"event_id": "a", "user_id": "u", "event_type": "purchase",
        "event_ts": "2026-01-01T10:00:00+05:30", "value": 10, **changes}


def test_timezone_normalization():
    valid, reason = validate(json.dumps(event()))
    assert reason is None
    assert valid["event_ts"] == "2026-01-01T04:30:00+00:00"


@pytest.mark.parametrize("raw", ['{', 'null', '[]', '"hello"', '42'])
def test_non_events_are_quarantined(raw):
    assert validate(raw)[1] == "malformed_json"


@pytest.mark.parametrize("changes,reason", [
    ({"event_id": " "}, "missing_or_invalid_event_id"),
    ({"user_id": None}, "missing_or_invalid_user_id"),
    ({"event_type": "other"}, "unknown_event_type"),
    ({"event_ts": "yesterday"}, "invalid_timestamp"),
    ({"event_ts": "2026-01-01T10:00:00"}, "invalid_timestamp"),
    ({"value": -1}, "invalid_value"),
    ({"value": True}, "invalid_value"),
    ({"value": "10"}, "invalid_value"),
    ({"value": float("nan")}, "invalid_value"),
    ({"value": float("inf")}, "invalid_value"),
    ({"value": 10 ** 1000}, "invalid_value"),
])
def test_contract(changes, reason):
    assert validate(json.dumps(event(**changes)))[1] == reason


def test_seeded_generator_and_fault_accounting():
    base = datetime(2026, 1, 1, tzinfo=timezone.utc)
    rows = list(generate(1000, base_time=base))
    assert rows == list(generate(1000, base_time=base))
    valid = [e for raw in rows if (e := validate(raw)[0])]
    assert 0 < 1000 - len(valid) < 60
    assert len({e["event_id"] for e in valid}) < len(valid)
    assert any(datetime.fromisoformat(e["event_ts"]) < base for e in valid)


def test_invalid_fault_rates():
    with pytest.raises(ValueError):
        list(generate(10, malformed=0.9, duplicates=0.9))


def test_deeply_nested_json_does_not_crash_validation():
    assert validate("[" * 2000 + "0" + "]" * 2000)[1] == "malformed_json"
