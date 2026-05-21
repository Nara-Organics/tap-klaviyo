"""Stream type classes for tap-klaviyo."""

from __future__ import annotations

import json
import sys
from typing import TYPE_CHECKING, Any

from tap_klaviyo.client import KlaviyoStream

if sys.version_info >= (3, 12):
    from typing import override
else:
    from typing_extensions import override

if TYPE_CHECKING:
    from urllib.parse import ParseResult

    from singer_sdk.helpers.types import Context, Record


class EventsStream(KlaviyoStream):
    """Define custom stream."""

    name = "events"
    path = "/events"
    primary_keys = ["id"]
    replication_key = "datetime"
    max_page_size = 200
    backoff_max_tries = 10

    @property
    def _excluded_metric_ids(self) -> frozenset[str]:
        """Metric IDs to drop client-side."""
        if not hasattr(self, "__excluded_metric_ids"):
            ids = self.config.get("event_metric_ids_exclude") or []
            self.__excluded_metric_ids: frozenset[str] = frozenset(ids)
        return self.__excluded_metric_ids

    @override
    def post_process(
        self,
        row: Record,
        context: Context | None = None,
    ) -> Record | None:
        row["datetime"] = row["attributes"]["datetime"]

        if self._excluded_metric_ids:
            metric_id = (
                row.get("relationships", {}).get("metric", {}).get("data", {}).get("id")
            )
            if metric_id in self._excluded_metric_ids:
                return None

        return row

    @override
    @property
    def is_sorted(self) -> bool:
        # is_sorted=False suppresses Singer SDK's record-order validation.
        # Required because lookback_window_hours intentionally re-fetches recent
        # records (some with replication keys earlier than the previous max),
        # which would otherwise raise InvalidStreamSortException.
        # The data IS sorted as Klaviyo returns it; we just need to tolerate
        # the deliberate re-fetching from the lookback feature.
        return False


class CampaignsStream(KlaviyoStream):
    """Define custom stream."""

    name = "campaigns"
    path = "/campaigns"
    primary_keys = ["id"]
    replication_key = "updated_at"

    @override
    @property
    def partitions(self) -> list[dict] | None:
        return [
            {
                "filter": "equals(messages.channel,'email')",
            },
            {
                "filter": "equals(messages.channel,'sms')",
            },
        ]

    @override
    def get_url_params(
        self,
        context: Context | None,
        next_page_token: ParseResult | None,
    ) -> dict[str, Any]:
        url_params = super().get_url_params(context, next_page_token)

        # Apply channel filters, flattening any existing and(...) to avoid nested and()
        if context:
            base_filter = url_params.get("filter", "")
            channel_filter = context["filter"]
            if base_filter.startswith("and(") and base_filter.endswith(")"):
                # Flatten: and(a,b) + channel -> and(a,b,channel)
                inner = base_filter[4:-1]
                url_params["filter"] = f"and({inner},{channel_filter})"
            elif base_filter:
                url_params["filter"] = f"and({base_filter},{channel_filter})"
            else:
                url_params["filter"] = channel_filter

        return url_params

    @override
    def post_process(
        self,
        row: Record,
        context: Context | None = None,
    ) -> Record | None:
        row["updated_at"] = row["attributes"]["updated_at"]
        return row

    @override
    @property
    def is_sorted(self) -> bool:
        # is_sorted=False suppresses Singer SDK's record-order validation.
        # Required because lookback_window_hours intentionally re-fetches recent
        # records (some with replication keys earlier than the previous max),
        # which would otherwise raise InvalidStreamSortException.
        # The data IS sorted as Klaviyo returns it; we just need to tolerate
        # the deliberate re-fetching from the lookback feature.
        return False


class ProfilesStream(KlaviyoStream):
    """Define custom stream."""

    name = "profiles"
    path = "/profiles"
    primary_keys = ["id"]
    replication_key = "updated"
    max_page_size = 100

    @property
    def _declared_attrs(self) -> frozenset[str]:
        """Attribute keys declared in profiles.json - computed once, cached."""
        if not hasattr(self, "__declared_attrs"):
            self.__declared_attrs = frozenset(
                self.schema.get("properties", {})
                .get("attributes", {})
                .get("properties", {})
                .keys()
            )
        return self.__declared_attrs

    def _stringify_undeclared_complex_attrs(self, attrs: dict) -> None:
        """JSON-stringify any undeclared complex attribute values so BQ
        doesn't choke on inconsistent nested structures."""
        for key, val in list(attrs.items()):
            if key not in self._declared_attrs and isinstance(val, (dict, list)):
                attrs[key] = json.dumps(val)

    @property
    def _number_field_paths(self) -> list[tuple[list[str], str]]:
        """Paths to number-only fields under attributes - computed once.

        Returns (container_keys, field_name) tuples where container_keys
        is the list of keys to traverse from ``attributes`` to the parent
        dict.  E.g. attributes.location.latitude -> (["location"], "latitude")
        """
        if not hasattr(self, "__number_field_paths"):
            paths: list[tuple[list[str], str]] = []

            def _walk(node: dict, crumbs: list[str]) -> None:
                for key, fs in node.get("properties", {}).items():
                    types = fs.get("type", [])
                    if isinstance(types, str):
                        types = [types]
                    if "number" in types and "string" not in types:
                        paths.append((list(crumbs), key))
                    if "object" in types:
                        _walk(fs, [*crumbs, key])

            _walk(
                self.schema.get("properties", {}).get("attributes", {}),
                [],
            )
            self.__number_field_paths = paths
        return self.__number_field_paths

    def _coerce_number_fields(self, row: Record, attrs: dict) -> None:
        """Ensure every schema-declared number field is actually numeric.

        If a value cannot be parsed as a float, log a warning with the
        profile id/email and set it to zero.
        """
        for container_keys, field_name in self._number_field_paths:
            obj = attrs
            for step in container_keys:
                obj = obj.get(step) or {}
                if not isinstance(obj, dict):
                    break
            else:
                val = obj.get(field_name)
                if val is not None:
                    try:
                        obj[field_name] = float(val)
                    except (ValueError, TypeError):
                        dotted = ".".join(
                            ["attributes", *container_keys, field_name]
                        )
                        self.logger.warning(
                            "Bad %s value: %r - setting to 0  "
                            "profile_id=%s  email=%s",
                            dotted,
                            val,
                            row.get("id"),
                            attrs.get("email"),
                        )
                        obj[field_name] = 0

    @override
    def post_process(
        self,
        row: Record,
        context: Context | None = None,
    ) -> Record | None:
        row["updated"] = row["attributes"]["updated"]

        attrs = row.get("attributes", {})
        self._stringify_undeclared_complex_attrs(attrs)
        self._coerce_number_fields(row, attrs)

        return row

    @override
    @property
    def is_sorted(self) -> bool:
        # is_sorted=False suppresses Singer SDK's record-order validation.
        # Required because lookback_window_hours intentionally re-fetches recent
        # records (some with replication keys earlier than the previous max),
        # which would otherwise raise InvalidStreamSortException.
        # The data IS sorted as Klaviyo returns it; we just need to tolerate
        # the deliberate re-fetching from the lookback feature.
        return False


class MetricsStream(KlaviyoStream):
    """Define custom stream."""

    name = "metrics"
    path = "/metrics"
    primary_keys = ["id"]
    replication_key = None

    @override
    def post_process(
        self,
        row: Record,
        context: Context | None = None,
    ) -> Record | None:
        row["updated"] = row["attributes"]["updated"]

        # Stringify any complex values under integration so BQ always
        # sees simple strings (category can be a string OR an object
        # depending on the integration).
        integration = row.get("attributes", {}).get("integration")
        if isinstance(integration, dict):
            for key, val in integration.items():
                if isinstance(val, (dict, list)):
                    integration[key] = json.dumps(val)

        return row


class ListsStream(KlaviyoStream):
    """Define custom stream."""

    name = "lists"
    path = "/lists"
    primary_keys = ["id"]
    replication_key = "updated"
    apply_end_date_filter = False  # Klaviyo lists API only supports greater-than on updated, not less-than

    @override
    def get_child_context(self, record: Record, context: Context | None) -> Context | None:
        context = dict(context) if context else {}
        context["list_id"] = record["id"]

        return super().get_child_context(record, context)

    @override
    def post_process(
        self,
        row: Record,
        context: Context | None = None,
    ) -> Record | None:
        row["updated"] = row["attributes"]["updated"]
        return row


class ListPersonStream(KlaviyoStream):
    """Define custom stream."""

    name = "listperson"
    path = "/lists/{list_id}/relationships/profiles/"
    primary_keys = ["id"]
    replication_key = None
    parent_stream_type = ListsStream
    max_page_size = 1000

    @override
    def post_process(self, row: Record, context: Context | None = None) -> Record | None:
        row["list_id"] = context["list_id"] if context else None
        return row


class FlowsStream(KlaviyoStream):
    """Define custom stream."""

    name = "flows"
    path = "/flows"
    primary_keys = ["id"]
    replication_key = "updated"
    # is_sorted=False suppresses Singer SDK's record-order validation.
    # Required because lookback_window_hours intentionally re-fetches recent
    # records (some with replication keys earlier than the previous max),
    # which would otherwise raise InvalidStreamSortException.
    # The data IS sorted as Klaviyo returns it; we just need to tolerate
    # the deliberate re-fetching from the lookback feature.
    is_sorted = False

    @override
    def get_child_context(self, record: Record, context: Context | None) -> Context | None:
        context = dict(context) if context else {}
        context["flow_id"] = record["id"]
        return super().get_child_context(record, context)

    @override
    def post_process(
        self,
        row: Record,
        context: Context | None = None,
    ) -> Record | None:
        row["updated"] = row["attributes"]["updated"]
        return row


class FlowActionsStream(KlaviyoStream):
    """Klaviyo flow-actions stream. Child of FlowsStream — for each flow,
    fetches the actions (TIME_DELAY, SEND_EMAIL, SEND_SMS, BOOLEAN_BRANCH, etc.)
    that compose it.

    Klaviyo API: GET /api/flows/{flow_id}/flow-actions
    Docs: https://developers.klaviyo.com/en/reference/get_flow_flow_actions
    """

    name = "flow_actions"
    path = "/flows/{flow_id}/flow-actions"
    primary_keys = ["id"]
    replication_key = "updated"
    parent_stream_type = FlowsStream
    # is_sorted=False suppresses Singer SDK's record-order validation.
    # Required because lookback_window_hours intentionally re-fetches recent
    # records (some with replication keys earlier than the previous max),
    # which would otherwise raise InvalidStreamSortException.
    # The data IS sorted as Klaviyo returns it; we just need to tolerate
    # the deliberate re-fetching from the lookback feature.
    is_sorted = False

    @override
    def get_child_context(self, record: Record, context: Context | None) -> Context | None:
        context = dict(context) if context else {}
        context["flow_action_id"] = record["id"]
        return super().get_child_context(record, context)

    @override
    def post_process(
        self,
        row: Record,
        context: Context | None = None,
    ) -> Record | None:
        row["updated"] = row["attributes"]["updated"]
        row["flow_id"] = context["flow_id"] if context else None

        # Action attribute objects vary by action_type (settings differs between
        # SEND_EMAIL, TIME_DELAY, BOOLEAN_BRANCH, etc.). Stringify so BigQuery
        # sees a consistent string regardless of action_type.
        attrs = row.get("attributes", {})
        for key in ("settings", "tracking_options", "send_options", "badge_options", "render_options"):
            val = attrs.get(key)
            if isinstance(val, (dict, list)):
                attrs[key] = json.dumps(val)
        return row


class FlowMessagesStream(KlaviyoStream):
    """Klaviyo flow-messages stream. Child of FlowActionsStream — for each
    SEND_EMAIL / SEND_SMS / etc. action, fetches the message templates it sends.

    Klaviyo API: GET /api/flow-actions/{flow_action_id}/flow-messages
    Docs: https://developers.klaviyo.com/en/reference/get_flow_action_messages

    Flow-messages have short-form IDs (not the long ULIDs of campaigns) and are
    referenced in event_properties via `$message` for flow-triggered events.
    Without this stream, flow-attributed events have no resolvable name.
    """

    name = "flow_messages"
    path = "/flow-actions/{flow_action_id}/flow-messages"
    primary_keys = ["id"]
    replication_key = "updated"
    parent_stream_type = FlowActionsStream
    # is_sorted=False suppresses Singer SDK's record-order validation.
    # Required because lookback_window_hours intentionally re-fetches recent
    # records (some with replication keys earlier than the previous max),
    # which would otherwise raise InvalidStreamSortException.
    # The data IS sorted as Klaviyo returns it; we just need to tolerate
    # the deliberate re-fetching from the lookback feature.
    is_sorted = False

    @override
    def get_url_params(
        self,
        context: Context | None,
        next_page_token: ParseResult | None,
    ) -> dict[str, Any]:
        # Klaviyo revision 2026-01-15 folded the per-channel message body into a
        # single nested `definition` struct on flow-message. Older fields `name`
        # and `content` are rejected with 400 by this revision. Request only the
        # valid fields here; post_process backfills attributes.name and
        # attributes.content for downstream schema compatibility.
        params = super().get_url_params(context, next_page_token)
        params["fields[flow-message]"] = "channel,created,definition,updated"
        return params

    @override
    def post_process(
        self,
        row: Record,
        context: Context | None = None,
    ) -> Record | None:
        row["updated"] = row["attributes"]["updated"]
        if context:
            row["flow_id"] = context.get("flow_id")
            row["flow_action_id"] = context.get("flow_action_id")
        else:
            row["flow_id"] = None
            row["flow_action_id"] = None

        # Backfill attributes.name and attributes.content from `definition`
        # so the schema (and downstream dbt models) keep the same shape they
        # had on the older Klaviyo API revision. `content` keeps its existing
        # contract: a JSON string whose shape varies by channel.
        attrs = row.get("attributes", {})
        definition = attrs.get("definition")
        if isinstance(definition, dict):
            attrs["name"] = definition.get("name")
            attrs["content"] = json.dumps(definition)
        else:
            attrs["name"] = None
            attrs["content"] = None
        return row


class TemplatesStream(KlaviyoStream):
    """Define custom stream."""

    name = "templates"
    path = "/templates"
    primary_keys = ["id"]
    replication_key = "updated"

    @override
    def post_process(
        self,
        row: Record,
        context: Context | None = None,
    ) -> Record | None:
        row["updated"] = row["attributes"]["updated"]
        return row

    @property
    def is_sorted(self) -> bool:
        # is_sorted=False suppresses Singer SDK's record-order validation.
        # Required because lookback_window_hours intentionally re-fetches recent
        # records (some with replication keys earlier than the previous max),
        # which would otherwise raise InvalidStreamSortException.
        # The data IS sorted as Klaviyo returns it; we just need to tolerate
        # the deliberate re-fetching from the lookback feature.
        return False
