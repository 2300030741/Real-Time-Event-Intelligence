"""Pure Python event contract, also used by fixtures and reconciliation."""
import json
import math
from datetime import datetime, timezone
from .config import TYPES


def validate(raw):
    try:
        event = json.loads(raw)
    except (ValueError, TypeError, RecursionError):
        return None, "malformed_json"
    if not isinstance(event, dict):
        return None, "malformed_json"
    for key in ("event_id", "user_id", "event_type", "event_ts"):
        if not isinstance(event.get(key), str) or not event[key].strip():
            return None, "missing_or_invalid_" + key
    if event["event_type"] not in TYPES:
        return None, "unknown_event_type"
    try:
        ts = datetime.fromisoformat(event["event_ts"].replace("Z", "+00:00"))
        if ts.tzinfo is None:
            raise ValueError("timezone required")
    except ValueError:
        return None, "invalid_timestamp"
    value = event.get("value")
    try:
        finite = math.isfinite(value) if isinstance(value, (int, float)) else False
    except OverflowError:
        finite = False
    if isinstance(value, bool) or not finite or value < 0:
        return None, "invalid_value"
    return {**event, "event_ts": ts.astimezone(timezone.utc).isoformat()}, None
