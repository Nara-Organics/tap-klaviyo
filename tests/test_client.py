"""Unit tests for KlaviyoStream lookback + is_sorted behavior."""

import re
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

from tap_klaviyo.tap import TapKlaviyo

UTC = timezone.utc

BASE_CONFIG = {
    "auth_token": "test",
    "revision": "2024-02-15",
    "start_date": "2000-01-01",
}


def _stream(name: str, config: dict):
    """Build a TapKlaviyo and return the named stream."""
    tap = TapKlaviyo(config=config)
    return next(s for s in tap.streams.values() if s.name == name)


def _filter_ts(filter_expr: str, key: str = "datetime") -> datetime:
    """Extract the greater-than timestamp from a Klaviyo filter expression."""
    m = re.search(rf"greater-than\({key},([^,)]+)\)", filter_expr)
    assert m, f"Could not parse filter: {filter_expr}"
    return datetime.fromisoformat(m.group(1))


def test_lookback_rewinds_to_catch_late_events():
    """Lookback's purpose: re-fetch records from (now - lookback_hours) so late-
    generated events (e.g. Klaviyo 'Received Email' events that trickle in hours
    after the actual send) get picked up on subsequent runs.

    With a fresh bookmark, the filter timestamp must be (now - lookback_hours),
    NOT the bookmark — otherwise lookback is a no-op and we'd miss late events.

    Streams have is_sorted = False so the SDK doesn't reject the resulting
    out-of-order records; target-bigquery's upsert_on: id dedupes them.
    """
    stream = _stream("events", {**BASE_CONFIG, "lookback_window_hours": 24})

    fresh_bookmark = datetime.now(UTC) - timedelta(hours=1)
    before = datetime.now(UTC)
    with patch.object(stream, "get_starting_timestamp", return_value=fresh_bookmark):
        params = stream.get_url_params(context=None, next_page_token=None)
    after = datetime.now(UTC)

    parsed = _filter_ts(params["filter"])
    expected_lower = before - timedelta(hours=24, seconds=1)
    expected_upper = after - timedelta(hours=24) + timedelta(seconds=1)
    assert expected_lower <= parsed <= expected_upper, (
        f"Filter timestamp {parsed} is not within the 24h lookback window "
        f"[{expected_lower}, {expected_upper}] — lookback didn't rewind."
    )
    assert fresh_bookmark.isoformat() not in params["filter"], (
        "Filter should NOT use the fresh bookmark; lookback must rewind past it."
    )


def test_lookback_disabled_uses_bookmark_directly():
    """With lookback_window_hours=0 (default), bookmark is used as-is."""
    stream = _stream("events", {**BASE_CONFIG, "lookback_window_hours": 0})

    bookmark = datetime.now(UTC) - timedelta(hours=1)
    with patch.object(stream, "get_starting_timestamp", return_value=bookmark):
        params = stream.get_url_params(context=None, next_page_token=None)

    assert bookmark.isoformat() in params["filter"]


def test_incremental_streams_are_not_sorted():
    """All incremental streams must have is_sorted = False so the SDK doesn't
    reject the out-of-order records produced by lookback's deliberate rewind.

    Regression test for the InvalidStreamSortException we hit in production.
    """
    tap = TapKlaviyo(config=BASE_CONFIG)
    expected = {
        "events",
        "campaigns",
        "profiles",
        "flows",
        "flow_actions",
        "flow_messages",
        "templates",
    }
    for name in expected:
        stream = next(s for s in tap.streams.values() if s.name == name)
        assert stream.is_sorted is False, (
            f"Stream '{name}' has is_sorted={stream.is_sorted}; must be False to "
            "tolerate lookback's deliberate replay of recent records."
        )
