"""tap-redditads: Reddit Ads API v3 (ads-api.reddit.com/api/v3)."""

from __future__ import annotations

import datetime as dt
import typing as t
from functools import cached_property
from zoneinfo import ZoneInfo

import requests
from singer_sdk import Tap
from singer_sdk import typing as th

from tap_redditads import streams
from tap_redditads.auth import RedditToken
from tap_redditads.client import DEFAULT_API_URL

DEFAULT_USER_AGENT = "tap-redditads (Singer)"


class TapRedditAds(Tap):
    """Reddit Ads tap: the given ad accounts, their entities and daily reports."""

    name = "tap-redditads"

    config_jsonschema = th.PropertiesList(
        th.Property("client_id", th.StringType, required=True, secret=True, description="The Reddit app's client id."),
        th.Property("client_secret", th.StringType, required=True, secret=True, description="The Reddit app's secret."),
        th.Property(
            "refresh_token",
            th.StringType,
            required=True,
            secret=True,
            description="A permanent refresh token from Reddit's authorization code flow (scope adsread).",
        ),
        th.Property(
            "ad_account_ids",
            th.ArrayType(th.StringType),
            description="The ad accounts to sync (ids like t2_abc or a2_abc). The legacy account_id is one more.",
        ),
        th.Property("account_id", th.StringType, description="Legacy: one ad account id."),
        th.Property("start_date", th.StringType, required=True, description="The first day of the first sync (YYYY-MM-DD)."),
        th.Property("end_date", th.StringType, description="The last day reports read (YYYY-MM-DD). Defaults to each account's today."),
        th.Property(
            "lookback_days",
            th.IntegerType,
            default=30,
            description="Days before each account's bookmark that reports read again (Reddit restates recent days as conversions arrive).",
        ),
        th.Property("report_window_days", th.IntegerType, default=30, description="Days per report request."),
        th.Property(
            "report_time_zone",
            th.StringType,
            default="account",
            description='"account" (each ad account\'s own time zone, as Reddit\'s Ads Manager shows days) or a time zone id such as UTC.',
        ),
        th.Property("page_size", th.IntegerType, default=1000, description="Rows per page (Reddit's maximum is 1000)."),
        th.Property("user_agent", th.StringType, default=DEFAULT_USER_AGENT, description="The User-Agent sent to Reddit."),
        th.Property("api_url", th.StringType, default=DEFAULT_API_URL, description="The Ads API base URL."),
    ).to_dict()

    def __init__(self, *args: t.Any, **kwargs: t.Any) -> None:
        self._accounts: dict[str, dict] = {}
        super().__init__(*args, **kwargs)

    @cached_property
    def token(self) -> RedditToken:
        return RedditToken(
            self.config["client_id"],
            self.config["client_secret"],
            self.config["refresh_token"],
            self.config.get("user_agent") or DEFAULT_USER_AGENT,
        )

    @cached_property
    def ad_account_ids(self) -> list[str]:
        ids: list[str] = []
        for value in [*(self.config.get("ad_account_ids") or []), self.config.get("account_id")]:
            value = str(value or "").strip()
            if value and value not in ids:
                ids.append(value)
        return ids

    def account(self, ad_account_id: str) -> dict:
        """GET /ad_accounts/{id}, once a run (its time zone sets the report days)."""
        if ad_account_id not in self._accounts:
            base = (self.config.get("api_url") or DEFAULT_API_URL).rstrip("/")
            response = None
            for _ in range(2):
                response = requests.get(
                    f"{base}/ad_accounts/{ad_account_id}",
                    headers={
                        "Authorization": f"Bearer {self.token.get()}",
                        "User-Agent": self.config.get("user_agent") or DEFAULT_USER_AGENT,
                        "Accept": "application/json",
                    },
                    timeout=60,
                )
                if response.status_code != 401:
                    break
                self.token.invalidate()
            assert response is not None
            if response.status_code != 200:
                raise RuntimeError(
                    f"Reddit ad account {ad_account_id}: HTTP {response.status_code} {response.text[:300]}"
                )
            self._accounts[ad_account_id] = (response.json() or {}).get("data") or {}
        return self._accounts[ad_account_id]

    def report_time_zone(self, account: dict) -> str:
        wanted = (self.config.get("report_time_zone") or "account").strip()
        if wanted.lower() != "account":
            return wanted
        return account.get("time_zone_id") or "UTC"

    def account_today(self, account: dict) -> dt.date:
        try:
            zone = ZoneInfo(self.report_time_zone(account))
        except Exception:  # noqa: BLE001
            zone = ZoneInfo("UTC")
        return dt.datetime.now(zone).date()

    def discover_streams(self) -> list[streams.RedditAdsStream]:
        return [
            streams.AdAccountsStream(self),
            streams.CampaignsStream(self),
            streams.AdGroupsStream(self),
            streams.AdsStream(self),
            streams.CampaignReportStream(self),
            streams.AdGroupReportStream(self),
            streams.AdReportStream(self),
        ]


if __name__ == "__main__":
    TapRedditAds.cli()
