"""Reddit Ads streams: the ad accounts, their campaigns, ad groups and ads, and daily reports."""

from __future__ import annotations

import datetime as dt
import json
import sys
import typing as t
from importlib import resources

import requests

from tap_redditads import fields
from tap_redditads.client import RedditAdsStream

if t.TYPE_CHECKING:
    from singer_sdk.helpers.types import Context

SCHEMAS_DIR = resources.files(__package__) / "schemas"
MICRO = 1_000_000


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
        return row


class CampaignsStream(RedditAdsStream):
    """Every campaign of the ad account (Reddit lists them all, deleted ones too), each run."""

    name = "campaigns"
    path = "/ad_accounts/{ad_account_id}/campaigns"
    primary_keys: t.ClassVar[list[str]] = ["id"]
    schema_filepath = SCHEMAS_DIR / "campaigns.json"


class AdGroupsStream(RedditAdsStream):
    """Every ad group of the ad account, each run."""

    name = "ad_groups"
    path = "/ad_accounts/{ad_account_id}/ad_groups"
    primary_keys: t.ClassVar[list[str]] = ["id"]
    schema_filepath = SCHEMAS_DIR / "ad_groups.json"


class AdsStream(RedditAdsStream):
    """Every ad of the ad account, each run."""

    name = "ads"
    path = "/ad_accounts/{ad_account_id}/ads"
    primary_keys: t.ClassVar[list[str]] = ["id"]
    schema_filepath = SCHEMAS_DIR / "ads.json"


class ReportStream(RedditAdsStream):
    """POST /ad_accounts/{id}/reports broken down by DATE and one entity id.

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
    breakdown: t.ClassVar[str]
    id_column: t.ClassVar[str]

    def __init__(self, *args: t.Any, **kwargs: t.Any) -> None:
        super().__init__(*args, **kwargs)
        self._window: tuple[dt.date, dt.date] | None = None
        self._time_zone: str = "UTC"
        self._metrics_updated_at: str | None = None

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
        for window in self.windows(context):
            self._window = window
            self.logger.info(
                "REPORT %s ad_account=%s %s..%s time_zone=%s",
                self.name, context["ad_account_id"], window[0], window[1], self._time_zone,
            )
            write_window(self.name, context["ad_account_id"], window)
            yield from super().get_records(context)

    def prepare_request_payload(self, context: Context | None, next_page_token: t.Any | None) -> dict:
        assert self._window is not None
        first, last = self._window
        return {
            "data": {
                "breakdowns": [self.breakdown, "DATE"],
                "fields": [self.breakdown, "DATE", *fields.REPORT_METRICS],
                "starts_at": f"{first.isoformat()}T00:00:00Z",
                "ends_at": f"{(last + dt.timedelta(days=1)).isoformat()}T00:00:00Z",
                "time_zone_id": self._time_zone,
            }
        }

    def parse_response(self, response: requests.Response) -> t.Iterable[dict]:
        data = (response.json() or {}).get("data") or {}
        self._metrics_updated_at = data.get("metrics_updated_at")
        yield from data.get("metrics") or []

    def post_process(self, row: dict, context: Context | None = None) -> dict | None:
        row = super().post_process(row, context)
        if row is None:
            return None
        assert self._window is not None
        if not row.get("date"):
            return None
        day = _date(row["date"])
        if not (self._window[0] <= day <= self._window[1]):
            # A row outside the asked days (the next day's first hours never count): left out.
            return None
        row["date"] = day.isoformat()
        row["time_zone_id"] = self._time_zone
        row["spend_micro"] = row.get("spend")
        for column in fields.MICRO_COLUMNS:
            value = row.get(column)
            if value is not None:
                row[column] = value / MICRO
        row["metrics_updated_at"] = self._metrics_updated_at
        return row


class CampaignReportStream(ReportStream):
    name = "campaign_report"
    primary_keys: t.ClassVar[list[str]] = ["ad_account_id", "campaign_id", "date"]
    breakdown = "CAMPAIGN_ID"
    id_column = "campaign_id"
    schema_filepath = SCHEMAS_DIR / "campaign_report.json"


class AdGroupReportStream(ReportStream):
    name = "ad_group_report"
    primary_keys: t.ClassVar[list[str]] = ["ad_account_id", "ad_group_id", "date"]
    breakdown = "AD_GROUP_ID"
    id_column = "ad_group_id"
    schema_filepath = SCHEMAS_DIR / "ad_group_report.json"


class AdReportStream(ReportStream):
    name = "ad_report"
    primary_keys: t.ClassVar[list[str]] = ["ad_account_id", "ad_id", "date"]
    breakdown = "AD_ID"
    id_column = "ad_id"
    schema_filepath = SCHEMAS_DIR / "ad_report.json"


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
