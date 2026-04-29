"""Unit tests for KlaviyoStream URL parameter construction."""

import re
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pytest

from tap_klaviyo.tap import TapKlaviyo

UTC = timezone.utc

BASE_CONFIG = {
    "auth_token": "test",
    "revision": "2024-02-15",
    "start_date": "2000-01-01",
}

# All incremental streams in the tap and the replication_key Klaviyo expects to
# see in both `sort=` and `filter=greater-than(<key>,...)`. Kept here as a
# single source of truth so the regression tests below cover every stream.
INCREMENTAL_STREAMS = [
    ("events", "datetime"),
    ("campaigns", "updated_at"),
    ("profiles", "updated"),
    ("flows", "updated"),
    ("flow_actions", "updated"),
    ("flow_messages", "updated"),
    ("templates", "updated"),
]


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


@pytest.mark.parametrize(("stream_name", "replication_key"), INCREMENTAL_STREAMS)
def test_sort_param_always_present_when_filtering(stream_name, replication_key):
    """Klaviyo's API rejects filter without matching sort with 400 'If a date
    filter is provided, sort field must also match or be omitted.'

    Verify the sort param is added whenever a filter is sent, regardless of
    whether `is_sorted` is True or False. is_sorted controls SDK-side
    record-order validation; it is NOT coupled to Klaviyo's API requirement.

    Regression test for prod incident klaviyo-to-bigquery-fb7mn (2026-04-28),
    where setting is_sorted=False on incremental streams stripped the sort
    param and Klaviyo returned 400 on the very first incremental request.

    Two patching notes:
    1. Patching the descriptor on the *class* (not the instance) is the only
       approach that works uniformly across both declaration forms used in
       streams.py: @property (Events/Campaigns/Profiles/Templates) and
       class-attribute (Flows/FlowActions/FlowMessages). Patching the instance
       fails for @property forms with 'no deleter'.
    2. Child streams (FlowActions/FlowMessages) accept context=None for this
       test because get_url_params only consults context to look up state via
       get_starting_timestamp, which is mocked. The {flow_id}/{flow_action_id}
       URL substitutions happen in a separate SDK layer that this test
       intentionally does not exercise.
    """
    stream = _stream(stream_name, {**BASE_CONFIG, "lookback_window_hours": 0})
    assert stream.replication_key == replication_key, (
        f"Test data drift: {stream_name}.replication_key was {stream.replication_key!r}, "
        f"expected {replication_key!r}. Update INCREMENTAL_STREAMS or the stream."
    )
    bookmark = datetime.now(UTC) - timedelta(hours=1)

    # 1) is_sorted=True (production default for all 7 streams). Verifies sort
    #    is sent on the happy path.
    with patch.object(type(stream), "is_sorted", new=True):
        with patch.object(stream, "get_starting_timestamp", return_value=bookmark):
            params_sorted = stream.get_url_params(context=None, next_page_token=None)
    assert params_sorted.get("sort") == replication_key, (
        f"[{stream_name}, is_sorted=True] sort param missing or wrong: "
        f"got {params_sorted.get('sort')!r}, want {replication_key!r}"
    )

    # 2) is_sorted=False (the regression case). Verifies sort is *still* sent.
    with patch.object(type(stream), "is_sorted", new=False):
        with patch.object(stream, "get_starting_timestamp", return_value=bookmark):
            params_unsorted = stream.get_url_params(context=None, next_page_token=None)
    assert params_unsorted.get("sort") == replication_key, (
        f"[{stream_name}, is_sorted=False] sort param missing — Klaviyo would "
        f"reject this request with 400. This is the regression that caused "
        f"prod incident klaviyo-to-bigquery-fb7mn."
    )


@pytest.mark.parametrize(("stream_name", "replication_key"), INCREMENTAL_STREAMS)
def test_incremental_streams_are_not_sorted(stream_name, replication_key):
    """All incremental streams must declare is_sorted=False. The Singer SDK's
    record-order validation (gated by is_sorted=True) is incompatible with the
    lookback_window_hours feature, which deliberately re-fetches recent records
    on every run — some with replication keys earlier than the previous max,
    which would raise InvalidStreamSortException.

    Regression test for the prod incident reproduced in dev exec
    klaviyo-to-bigquery-dev-c2m66 (2026-04-29). See client.py for the
    sort-param decoupling that pairs with this flag.
    """
    stream = _stream(stream_name, BASE_CONFIG)
    assert stream.is_sorted is False, (
        f"{stream_name}.is_sorted = {stream.is_sorted!r}; must be False so the "
        f"SDK doesn't reject lookback's deliberate replay of recent records. "
        f"See the inline comment in tap_klaviyo/streams.py for full rationale."
    )


@pytest.mark.parametrize(("stream_name", "replication_key"), INCREMENTAL_STREAMS)
def test_filter_and_sort_use_same_replication_key(stream_name, replication_key):
    """Klaviyo: 'sort field must also match' the filter field. Verify the field
    referenced inside `filter=greater-than(<field>,...)` matches `sort=<field>`
    and matches the stream's declared replication_key.
    """
    stream = _stream(stream_name, {**BASE_CONFIG, "lookback_window_hours": 0})
    bookmark = datetime.now(UTC) - timedelta(hours=1)

    with patch.object(stream, "get_starting_timestamp", return_value=bookmark):
        params = stream.get_url_params(context=None, next_page_token=None)

    sort_field = params.get("sort")
    filter_expr = params.get("filter", "")
    m = re.search(r"greater-than\(([^,]+),", filter_expr)
    assert m, f"[{stream_name}] Could not parse filter field from: {filter_expr!r}"
    filter_field = m.group(1)
    assert sort_field == filter_field == replication_key, (
        f"[{stream_name}] sort={sort_field!r}, filter field={filter_field!r}, "
        f"replication_key={replication_key!r} — must all match for Klaviyo to "
        f"accept the request."
    )
