"""Reddit Ads streams: the ad accounts and their entities, tables made from the entities' payloads,
daily reports, conversions reports and Reddit's targeting catalogs."""

from __future__ import annotations

import collections
import datetime as dt
import json
import sys
import typing as t
from importlib import resources

import requests
from singer_sdk.exceptions import FatalAPIError

from tap_redditads import fields
from tap_redditads.client import RedditAdsStream

if t.TYPE_CHECKING:
    from singer_sdk.helpers.types import Context

SCHEMAS_DIR = resources.files(__package__) / "schemas"
MICRO = 1_000_000


class LegacyFieldsRefused(FatalAPIError):
    """Reddit answered 400 to a report request that asked for the legacy app install fields."""


# --- Entities ------------------------------------------------------------------------------


class EntityStream(RedditAdsStream):
    """Every entity of a kind for the ad account, each run. The payloads are kept for the run, so
    the tables made from them (DerivedStream) need no request of their own."""

    primary_keys: t.ClassVar[list[str]] = ["id"]

    def get_records(self, context: Context | None) -> t.Iterable[dict[str, t.Any]]:
        assert context is not None
        self._payloads: list[dict] = []
        yield from super().get_records(context)
        # Kept only once the account's whole list was read.
        self._tap.entity_payloads[(self.name, context["ad_account_id"])] = self._payloads

    def post_process(self, row: dict, context: Context | None = None) -> dict | None:
        self._payloads.append(dict(row))
        row = super().post_process(row, context)
        if row is not None:
            self.add_columns(row)
        return row

    def add_columns(self, row: dict) -> None:
        """Columns made from the payload (Fivetran's flattened names), set in place."""


class AdAccountsStream(RedditAdsStream):
    """GET /ad_accounts/{id}: one row per ad account."""

    name = "ad_accounts"
    path = "/ad_accounts/{ad_account_id}"
    primary_keys: t.ClassVar[list[str]] = ["id"]
    records_jsonpath = "$.data"
    schema_filepath = SCHEMAS_DIR / "ad_accounts.json"

    def post_process(self, row: dict, context: Context | None = None) -> dict | None:
        row = super().post_process(row, context)
        if row is not None:
            row["ad_account_id"] = row.get("id") or (context or {}).get("ad_account_id")
            row["account_id"] = row["ad_account_id"]
        return row


class CampaignsStream(EntityStream):
    """Every campaign of the ad account (Reddit lists them all, deleted ones too), each run."""

    name = "campaigns"
    path = "/ad_accounts/{ad_account_id}/campaigns"
    schema_filepath = SCHEMAS_DIR / "campaigns.json"


class AdGroupsStream(EntityStream):
    """Every ad group of the ad account, each run."""

    name = "ad_groups"
    path = "/ad_accounts/{ad_account_id}/ad_groups"
    schema_filepath = SCHEMAS_DIR / "ad_groups.json"

    def add_columns(self, row: dict) -> None:
        # Fivetran's columns from the targeting object (kept whole in `targeting` too). Reddit's
        # API v3 documents no age targeting: targeting_min_age / _max_age stay null.
        targeting = _json_object(row.get("targeting"))
        row["expand_targeting"] = targeting.get("expand_targeting")
        row["targeting_gender"] = targeting.get("gender")


class AdsStream(EntityStream):
    """Every ad of the ad account, each run."""

    name = "ads"
    path = "/ad_accounts/{ad_account_id}/ads"
    schema_filepath = SCHEMAS_DIR / "ads.json"


class CustomAudiencesStream(EntityStream):
    """Every custom audience of the ad account, each run (its __history is the audience history)."""

    name = "custom_audiences"
    path = "/ad_accounts/{ad_account_id}/custom_audiences"
    schema_filepath = SCHEMAS_DIR / "custom_audiences.json"

    def add_columns(self, row: dict) -> None:
        # Fivetran's custom_audience_history columns, from the config objects (kept whole too).
        customer_list = _json_object(row.get("customer_list_config"))
        engagement = _json_object(row.get("engagement_audience_config"))
        lookalike = _json_object(row.get("lookalike_config"))
        pixel = _json_object(row.get("pixel_audience_config"))
        row["customer_list_config_external_id"] = customer_list.get("external_id")
        row["customer_list_config_origin"] = customer_list.get("origin")
        row["engagement_audience_configlookback_window_days"] = engagement.get("lookback_window_days")
        row["lookalike_configsource_audience_id"] = lookalike.get("source_audience_id")
        days = pixel.get("lookback_window_days")
        row["pixel_audience_configlookback_window_days"] = None if days is None else str(days)
        row["updated_at"] = row.get("modified_at")


# --- Tables made from the entities' payloads ------------------------------------------------


class DerivedStream(RedditAdsStream):
    """Rows made from an entity stream's payloads (a list inside each entity), per ad account.

    Reuses the payloads the entity stream read this run; when that stream isn't synced, reads the
    account's list once itself (one paged list call, never one per entity)."""

    parent: t.ClassVar[str]

    def get_records(self, context: Context | None) -> t.Iterable[dict[str, t.Any]]:
        assert context is not None
        account = context["ad_account_id"]
        payloads = self._tap.entity_payloads.get((self.parent, account))
        source = "run"
        if payloads is None:
            source = "own read"
            payloads = list(self._tap.streams[self.parent].request_records(context))
            self._tap.entity_payloads[(self.parent, account)] = payloads
        count = 0
        for payload in payloads:
            for row in self.rows_from(payload):
                out = self.post_process(row, context)
                if out is not None:
                    count += 1
                    yield out
        self.logger.info(
            "DERIVED %s ad_account=%s from=%s (%s) %s=%d rows=%d",
            self.name, account, self.parent, source, self.parent, len(payloads), count,
        )

    def rows_from(self, payload: dict) -> t.Iterable[dict]:
        raise NotImplementedError


class TargetingListStream(DerivedStream):
    """One row per value of an ad group's targeting list and its excluded_ list."""

    parent = "ad_groups"
    path = "/ad_accounts/{ad_account_id}/ad_groups"
    value_column: t.ClassVar[str]
    included: t.ClassVar[str]
    excluded: t.ClassVar[str]

    def rows_from(self, payload: dict) -> t.Iterable[dict]:
        targeting = _json_object(payload.get("targeting"))
        seen: set[tuple[str, bool]] = set()
        for key, excluded in ((self.included, False), (self.excluded, True)):
            for value in targeting.get(key) or []:
                if value is None or (str(value), excluded) in seen:
                    continue
                seen.add((str(value), excluded))
                yield {"ad_group_id": payload.get("id"), self.value_column: str(value), "excluded": excluded}


def _targeting_stream(name: str, value_column: str, included: str) -> type[TargetingListStream]:
    return type(
        f"{name.title().replace('_', '')}Stream",
        (TargetingListStream,),
        {
            "name": name,
            "value_column": value_column,
            "included": included,
            "excluded": f"excluded_{included}",
            "primary_keys": ["ad_account_id", "ad_group_id", value_column, "excluded"],
            "schema_filepath": SCHEMAS_DIR / f"{name}.json",
            "__doc__": f"An ad group's targeting.{included} and excluded_{included}: one row each.",
        },
    )


TargetingCommunityStream = _targeting_stream("targeting_community", "community_id", "communities")
TargetingGeolocationStream = _targeting_stream("targeting_geolocation", "geolocation_id", "geolocations")
TargetingInterestStream = _targeting_stream("targeting_interest", "interest_id", "interests")
TargetingKeywordStream = _targeting_stream("targeting_keyword", "keyword", "keywords")
TargetingCustomAudienceStream = _targeting_stream("targeting_custom_audience", "custom_audience_id", "custom_audience_ids")


class TargetingDeviceStream(DerivedStream):
    """An ad group's targeting.devices: one row each (index from 1)."""

    name = "targeting_device"
    parent = "ad_groups"
    path = "/ad_accounts/{ad_account_id}/ad_groups"
    primary_keys: t.ClassVar[list[str]] = ["ad_account_id", "ad_group_id", "index"]
    schema_filepath = SCHEMAS_DIR / "targeting_device.json"

    def rows_from(self, payload: dict) -> t.Iterable[dict]:
        devices = _json_object(payload.get("targeting")).get("devices") or []
        for index, device in enumerate(devices, start=1):
            if isinstance(device, dict):
                yield {
                    "ad_group_id": payload.get("id"),
                    "index": index,
                    "type": device.get("type"),
                    "os": device.get("os"),
                    "min_version": device.get("min_version"),
                    "max_version": device.get("max_version"),
                    "label_map": device.get("label_map"),
                }


class ScheduleStream(DerivedStream):
    """An ad group's schedule (day-parting): one row per window (index from 1)."""

    name = "schedule"
    parent = "ad_groups"
    path = "/ad_accounts/{ad_account_id}/ad_groups"
    primary_keys: t.ClassVar[list[str]] = ["ad_account_id", "ad_group_id", "index"]
    schema_filepath = SCHEMAS_DIR / "schedule.json"

    def rows_from(self, payload: dict) -> t.Iterable[dict]:
        for index, window in enumerate(_json_list(payload.get("schedule")), start=1):
            if isinstance(window, dict):
                yield {
                    "ad_group_id": payload.get("id"),
                    "index": index,
                    "start_day": window.get("start_day"),
                    "start_hour": window.get("start_hour"),
                    "end_day": window.get("end_day"),
                    "end_hour": window.get("end_hour"),
                }


class EventTrackerStream(DerivedStream):
    """An ad's event_trackers (third-party click and view URLs): one row each (index from 1)."""

    name = "event_tracker"
    parent = "ads"
    path = "/ad_accounts/{ad_account_id}/ads"
    primary_keys: t.ClassVar[list[str]] = ["ad_account_id", "ad_id", "index"]
    schema_filepath = SCHEMAS_DIR / "event_tracker.json"

    def rows_from(self, payload: dict) -> t.Iterable[dict]:
        for index, tracker in enumerate(_json_list(payload.get("event_trackers")), start=1):
            if isinstance(tracker, dict):
                yield {"ad_id": payload.get("id"), "index": index, "type": tracker.get("type"), "url": tracker.get("url")}


class EngagementAudienceCampaignStream(DerivedStream):
    """An engagement audience's campaigns (engagement_audience_config.campaign_ids): one row each."""

    name = "engagement_audience_campaign"
    parent = "custom_audiences"
    path = "/ad_accounts/{ad_account_id}/custom_audiences"
    primary_keys: t.ClassVar[list[str]] = ["ad_account_id", "custom_audience_id", "campaign_id"]
    schema_filepath = SCHEMAS_DIR / "engagement_audience_campaign.json"

    def rows_from(self, payload: dict) -> t.Iterable[dict]:
        config = _json_object(payload.get("engagement_audience_config"))
        for campaign_id in dict.fromkeys(config.get("campaign_ids") or []):
            yield {"custom_audience_id": payload.get("id"), "campaign_id": str(campaign_id)}


class _AudienceValueListStream(DerivedStream):
    parent = "custom_audiences"
    path = "/ad_accounts/{ad_account_id}/custom_audiences"
    primary_keys: t.ClassVar[list[str]] = ["ad_account_id", "custom_audience_id", "index"]
    config_key: t.ClassVar[str]
    list_key: t.ClassVar[str]

    def rows_from(self, payload: dict) -> t.Iterable[dict]:
        config = _json_object(payload.get(self.config_key))
        for index, value in enumerate(config.get(self.list_key) or [], start=1):
            yield {"custom_audience_id": payload.get("id"), "index": index, "value": None if value is None else str(value)}


class EngagementAudienceTrackingTypeStream(_AudienceValueListStream):
    """An engagement audience's tracking types (engagement_audience_config.tracking_types)."""

    name = "engagement_audience_tracking_type"
    config_key = "engagement_audience_config"
    list_key = "tracking_types"
    schema_filepath = SCHEMAS_DIR / "engagement_audience_tracking_type.json"


class PixelAudienceTargetingStream(_AudienceValueListStream):
    """A pixel audience's events (pixel_audience_config.targetings)."""

    name = "pixel_audience_targeting"
    config_key = "pixel_audience_config"
    list_key = "targetings"
    schema_filepath = SCHEMAS_DIR / "pixel_audience_targeting.json"


DERIVED_STREAMS: list[type[DerivedStream]] = [
    TargetingCommunityStream,
    TargetingGeolocationStream,
    TargetingInterestStream,
    TargetingKeywordStream,
    TargetingCustomAudienceStream,
    TargetingDeviceStream,
    ScheduleStream,
    EventTrackerStream,
    EngagementAudienceCampaignStream,
    EngagementAudienceTrackingTypeStream,
    PixelAudienceTargetingStream,
]


# --- Daily reports ---------------------------------------------------------------------------


class ReportStream(RedditAdsStream):
    """POST /ad_accounts/{id}/reports broken down by DATE and the stream's entity ids.

    Days are the ad account's own (its time_zone_id), as in Reddit's Ads Manager. Each run reads
    from the account's bookmark less lookback_days (Reddit restates recent days as conversions
    arrive), in windows of report_window_days, through end_date or the account's today.
    Money in microcurrency is written in the account's currency; spend_micro keeps Reddit's value.

    Before each window's rows, an ARIA_WINDOW message says which days were asked for that account
    (Aria's loader then replaces all of them, so a day Reddit no longer returns, e.g. after the
    report time zone changed, doesn't stay behind). Other Singer targets ignore the message type.
    """

    rest_method = "POST"
    path = "/ad_accounts/{ad_account_id}/reports"
    replication_key = "date"
    is_sorted = False
    records_jsonpath = "$.data.metrics[*]"
    breakdowns: t.ClassVar[list[str]]
    id_columns: t.ClassVar[list[str]]
    asks_legacy_fields: t.ClassVar[bool] = True

    def __init__(self, *args: t.Any, **kwargs: t.Any) -> None:
        super().__init__(*args, **kwargs)
        self._window: tuple[dt.date, dt.date] | None = None
        self._time_zone: str = "UTC"
        self._metrics_updated_at: str | None = None
        self._legacy_asked = False

    def windows(self, context: Context) -> list[tuple[dt.date, dt.date]]:
        account = self._tap.account(context["ad_account_id"])
        today = self._tap.account_today(account)
        start = _date(self.config["start_date"])
        bookmark = self.get_starting_replication_key_value(context)
        lookback = int(self.config.get("lookback_days", 30))
        if bookmark:
            start = max(start, _date(bookmark) - dt.timedelta(days=lookback))
        end = min(today, _date(self.config["end_date"])) if self.config.get("end_date") else today
        size = max(1, int(self.config.get("report_window_days") or 30))
        out = []
        cursor = start
        while cursor <= end:
            last = min(end, cursor + dt.timedelta(days=size - 1))
            out.append((cursor, last))
            cursor = last + dt.timedelta(days=1)
        return out

    def get_records(self, context: Context | None) -> t.Iterable[dict[str, t.Any]]:
        assert context is not None
        account = self._tap.account(context["ad_account_id"])
        self._time_zone = self._tap.report_time_zone(account)
        self.prepare_account(context)
        for window in self.windows(context):
            self._window = window
            self.logger.info(
                "REPORT %s ad_account=%s %s..%s time_zone=%s",
                self.name, context["ad_account_id"], window[0], window[1], self._time_zone,
            )
            write_window(self.name, context["ad_account_id"], window)
            yield from self._window_records(context)

    def _window_records(self, context: Context) -> t.Iterable[dict[str, t.Any]]:
        read = 0
        try:
            for row in super().get_records(context):
                read += 1
                yield row
        except LegacyFieldsRefused as exc:
            if read:
                raise FatalAPIError(str(exc)) from None
            self._tap.legacy_report_fields = False
            self.logger.warning(
                "REPORT LEGACY FIELDS REFUSED %s ad_account=%s: %s. Asking again without %s, and without them for the rest of the run.",
                self.name, context["ad_account_id"], exc, ", ".join(fields.LEGACY_APP_INSTALL_FIELDS),
            )
            yield from super().get_records(context)

    def prepare_account(self, context: Context) -> None:
        """Per ad account set-up before its windows are read."""

    def request_fields(self) -> list[str]:
        names = [*self.breakdowns, "DATE", *fields.REPORT_METRICS]
        self._legacy_asked = self.asks_legacy_fields and self._tap.legacy_report_fields
        if self._legacy_asked:
            names += fields.LEGACY_APP_INSTALL_FIELDS
        return names

    def prepare_request_payload(self, context: Context | None, next_page_token: t.Any | None) -> dict:
        assert self._window is not None
        first, last = self._window
        return {
            "data": {
                "breakdowns": [*self.breakdowns, "DATE"],
                "fields": self.request_fields(),
                "starts_at": f"{first.isoformat()}T00:00:00Z",
                "ends_at": f"{(last + dt.timedelta(days=1)).isoformat()}T00:00:00Z",
                "time_zone_id": self._time_zone,
            }
        }

    def validate_response(self, response: requests.Response) -> None:
        if response.status_code == 400 and self._legacy_asked:
            raise LegacyFieldsRefused(self.response_error_message(response))
        super().validate_response(response)

    def parse_response(self, response: requests.Response) -> t.Iterable[dict]:
        data = (response.json() or {}).get("data") or {}
        self._metrics_updated_at = data.get("metrics_updated_at")
        yield from data.get("metrics") or []

    def in_window(self, row: dict) -> bool:
        """Sets row["date"]; False for a row outside the asked days (the next day's first hours)."""
        assert self._window is not None
        if not row.get("date"):
            return False
        day = _date(row["date"])
        if not (self._window[0] <= day <= self._window[1]):
            return False
        row["date"] = day.isoformat()
        return True

    def post_process(self, row: dict, context: Context | None = None) -> dict | None:
        row = super().post_process(row, context)
        if row is None or not self.in_window(row):
            return None
        row["time_zone_id"] = self._time_zone
        row["spend_micro"] = row.get("spend")
        for column in fields.MICRO_COLUMNS:
            value = row.get(column)
            if value is not None:
                row[column] = value / MICRO
        row["metrics_updated_at"] = self._metrics_updated_at
        return row


def _report_stream(name: str) -> type[ReportStream]:
    breakdowns, id_columns = fields.REPORT_LEVELS[name]
    return type(
        f"{name.title().replace('_', '')}Stream",
        (ReportStream,),
        {
            "name": name,
            "breakdowns": breakdowns,
            "id_columns": id_columns,
            "primary_keys": ["ad_account_id", *id_columns, "date"],
            "schema_filepath": SCHEMAS_DIR / f"{name}.json",
        },
    )


AccountReportStream = _report_stream("account_report")
CampaignReportStream = _report_stream("campaign_report")
CampaignCountryReportStream = _report_stream("campaign_country_report")
AdGroupReportStream = _report_stream("ad_group_report")
AdReportStream = _report_stream("ad_report")

REPORT_STREAMS: list[type[ReportStream]] = [
    AccountReportStream,
    CampaignReportStream,
    CampaignCountryReportStream,
    AdGroupReportStream,
    AdReportStream,
]


# --- Conversions reports --------------------------------------------------------------------


class ConversionsReportStream(ReportStream):
    """The conversions report: one row per day x entity x event_name (x action_source), as
    Fivetran's Reddit Ads connector shapes it.

    Events: Reddit's standard ones (purchase, lead, sign_up, ..., custom) and the account's
    name-keyed custom events (found once a run from its pixels' last_fired_at). With
    split_by_source, each standard event is asked for every action source (`conversion_metrics`)
    and written once per source; otherwise one row per event, as Reddit's plain fields give it.
    ecpa is in the account's currency (ecpa_micro keeps Reddit's microcurrency); total_value and
    avg_value are as Reddit sends them. The attribution window columns stay null: the API reports
    under the account's attribution window only.
    """

    asks_legacy_fields = False
    split_by_source: t.ClassVar[bool]

    def __init__(self, *args: t.Any, **kwargs: t.Any) -> None:
        super().__init__(*args, **kwargs)
        self._custom_names: list[str] = []
        self._by_source: collections.Counter[str] = collections.Counter()

    def prepare_account(self, context: Context) -> None:
        names = []
        for name in self._tap.custom_event_names(context["ad_account_id"]):
            if name in fields.STANDARD_EVENTS:
                self.logger.warning(
                    "CONVERSIONS %s ad_account=%s: custom event %r has a standard event's name; left out",
                    self.name, context["ad_account_id"], name,
                )
                continue
            names.append(name)
        self._custom_names = names

    def _window_records(self, context: Context) -> t.Iterable[dict[str, t.Any]]:
        self._by_source = collections.Counter()
        yield from super()._window_records(context)
        assert self._window is not None
        self.logger.info(
            "CONVERSIONS %s ad_account=%s %s..%s rows_by_source=%s custom_events=%s",
            self.name, context["ad_account_id"], self._window[0], self._window[1],
            dict(self._by_source), self._custom_names,
        )

    def prepare_request_payload(self, context: Context | None, next_page_token: t.Any | None) -> dict:
        body = super().prepare_request_payload(context, next_page_token)
        data = body["data"]
        data["fields"] = [*self.breakdowns, "DATE", *fields.CONVERSION_FIELDS]
        if self.split_by_source:
            others = [s for s in fields.ACTION_SOURCES if s != "WEBSITE"]
            data["conversion_metrics"] = [
                {"conversion_field": f, "action_sources": others}
                for f in fields.CONVERSION_FIELDS
                if not f.startswith("CONVERSION_CUSTOM_")
            ]
        if self._custom_names:
            sources = {"action_sources": list(fields.ACTION_SOURCES)} if self.split_by_source else {}
            data["conversion_custom_events"] = [
                {
                    "name": name,
                    "metrics": [{"metric_type": m, **sources} for m in fields.CUSTOM_EVENT_METRICS] + [{"metric_type": "ROAS"}],
                }
                for name in self._custom_names
            ]
        return body

    def parse_response(self, response: requests.Response) -> t.Iterable[dict]:
        for metrics in super().parse_response(response):
            yield from self.explode(metrics)

    def explode(self, metrics: dict) -> t.Iterable[dict]:
        """One Reddit metrics row (an entity's day) -> one row per event (and action source)."""
        base = {column: metrics.get(column) for column in self.id_columns}
        base["date"] = metrics.get("date")
        for event_name, (event, sources) in fields.STANDARD_EVENTS.items():
            for source in sources if self.split_by_source else ("WEBSITE",):
                row = dict(base, event_name=event_name)
                found = False
                for column, kind in fields.CONVERSION_KINDS.items():
                    for key in fields.conversion_answer_keys(event, kind, source):
                        if key in metrics:
                            found = True
                            if metrics[key] is not None:
                                row[column] = metrics[key]
                                break
                if not found:
                    # Reddit sent nothing for this event and source: no row rather than an empty one.
                    continue
                if self.split_by_source:
                    row["action_source"] = source
                yield row
        answered = metrics.get("conversion_custom_events") or {}
        for name in self._custom_names:
            result = answered.get(name)
            if not isinstance(result, dict):
                continue
            by_source: dict[str, dict] = {}
            roas = None
            for value in result.get("values") or []:
                kind = value.get("metric_type")
                if kind == "ROAS":
                    roas = value.get("value")
                    continue
                column = {v: k for k, v in fields.CONVERSION_KINDS.items()}.get(kind)
                if column is None:
                    continue
                source = value.get("action_source") or "WEBSITE"
                by_source.setdefault(source, {})[column] = value.get("value")
            if roas is not None:
                by_source.setdefault("WEBSITE", {})["roas"] = roas
            for source in fields.ACTION_SOURCES:
                if source not in by_source or (not self.split_by_source and source != "WEBSITE"):
                    continue
                row = dict(base, event_name=name, **by_source[source])
                if self.split_by_source:
                    row["action_source"] = source
                yield row

    def post_process(self, row: dict, context: Context | None = None) -> dict | None:
        row = RedditAdsStream.post_process(self, row, context)
        if row is None or not self.in_window(row):
            return None
        row["time_zone_id"] = self._time_zone
        ecpa = row.get("ecpa")
        row["ecpa_micro"] = ecpa
        if ecpa is not None:
            row["ecpa"] = ecpa / MICRO
        for column in ("clicks", "views", "total_items", "total_value"):
            value = row.get(column)
            if isinstance(value, float) and value.is_integer():
                row[column] = int(value)
        row["metrics_updated_at"] = self._metrics_updated_at
        self._by_source[row.get("action_source") or "all"] += 1
        return row


def _conversions_stream(name: str) -> type[ConversionsReportStream]:
    breakdowns, id_columns, split = fields.CONVERSIONS_LEVELS[name]
    keys = ["ad_account_id", *id_columns, "date", "event_name", *(["action_source"] if split else [])]
    return type(
        f"{name.title().replace('_', '')}Stream",
        (ConversionsReportStream,),
        {
            "name": name,
            "breakdowns": breakdowns,
            "id_columns": id_columns,
            "split_by_source": split,
            "primary_keys": keys,
            "schema_filepath": SCHEMAS_DIR / f"{name}.json",
        },
    )


AccountConversionsReportStream = _conversions_stream("account_conversions_report")
CampaignConversionsReportStream = _conversions_stream("campaign_conversions_report")
CampaignCountryConversionsReportStream = _conversions_stream("campaign_country_conversions_report")
AdGroupConversionsReportStream = _conversions_stream("ad_group_conversions_report")
AdConversionsReportStream = _conversions_stream("ad_conversions_report")

CONVERSIONS_STREAMS: list[type[ConversionsReportStream]] = [
    AccountConversionsReportStream,
    CampaignConversionsReportStream,
    CampaignCountryConversionsReportStream,
    AdGroupConversionsReportStream,
    AdConversionsReportStream,
]


# --- Reddit's targeting catalogs (not per ad account) ----------------------------------------


class ReferenceStream(RedditAdsStream):
    """One of Reddit's catalogs, read once a run (not per ad account)."""

    primary_keys: t.ClassVar[list[str]] = ["id"]
    state_partitioning_keys: t.ClassVar[list[str] | None] = None
    paged: t.ClassVar[bool] = True

    @property
    def partitions(self) -> list[dict] | None:
        return None

    def get_url_params(self, context: Context | None, next_page_token: str | None) -> dict[str, t.Any]:
        if not self.paged and not next_page_token:
            return {}
        return super().get_url_params(context, next_page_token)


class CommunityStream(ReferenceStream):
    """Every targetable community (GET /targeting/communities, paged): about 700k rows, some 700
    requests a run. Not in the default streams; sync it only when its table is needed."""

    name = "community"
    path = "/targeting/communities"
    schema_filepath = SCHEMAS_DIR / "community.json"


class GeolocationStream(ReferenceStream):
    """Every targetable geolocation (GET /targeting/geolocations, one answer)."""

    name = "geolocation"
    path = "/targeting/geolocations"
    paged = False
    schema_filepath = SCHEMAS_DIR / "geolocation.json"


class InterestStream(ReferenceStream):
    """Every targetable interest (GET /targeting/interests, one answer)."""

    name = "interest"
    path = "/targeting/interests"
    paged = False
    schema_filepath = SCHEMAS_DIR / "interest.json"


class TimeZoneStream(ReferenceStream):
    """Reddit's time zones (GET /time_zones)."""

    name = "time_zone"
    path = "/time_zones"
    schema_filepath = SCHEMAS_DIR / "time_zone.json"


REFERENCE_STREAMS: list[type[ReferenceStream]] = [CommunityStream, GeolocationStream, InterestStream, TimeZoneStream]


def _json_object(value: t.Any) -> dict:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return {}
    return value if isinstance(value, dict) else {}


def _json_list(value: t.Any) -> list:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return []
    return value if isinstance(value, list) else []


def write_window(stream: str, ad_account_id: str, window: tuple[dt.date, dt.date]) -> None:
    """The days asked for, as an ARIA_WINDOW line on stdout (where the SDK writes its messages)."""
    message = {
        "type": "ARIA_WINDOW",
        "stream": stream,
        "accounts": {"ad_account_id": ad_account_id},
        "start": window[0].isoformat(),
        "end": window[1].isoformat(),
    }
    sys.stdout.write(json.dumps(message) + "\n")
    sys.stdout.flush()


def _date(value: t.Any) -> dt.date:
    if isinstance(value, dt.datetime):
        return value.date()
    if isinstance(value, dt.date):
        return value
    return dt.date.fromisoformat(str(value)[:10])
