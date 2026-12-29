"""tap-redditads, offline: requests are answered by a fake Reddit."""

from __future__ import annotations

import datetime as dt
import json
from urllib.parse import parse_qsl, urlsplit

import pytest
import requests

from tap_redditads import auth, fields
from tap_redditads.tap import TapRedditAds

CONFIG = {
    "client_id": "cid",
    "client_secret": "secret",
    "refresh_token": "rt",
    "ad_account_ids": ["a2_one", "a2_two"],
    "start_date": "2026-11-01",
    "end_date": "2026-11-03",
    "user_agent": "test-agent",
}


def _response(body: dict, status: int = 200, url: str = "https://ads-api.reddit.com/api/v3/x") -> requests.Response:
    r = requests.Response()
    r.status_code = status
    r._content = json.dumps(body).encode()  # noqa: SLF001
    r.url = url
    r.reason = "OK" if status == 200 else "ERR"
    return r


class FakeReddit:
    """Answers the Ads API by path; records every request."""

    def __init__(self) -> None:
        self.requests: list[requests.PreparedRequest] = []
        self.handlers: dict[str, object] = {}

    def send(self, request: requests.PreparedRequest, **_: object) -> requests.Response:
        self.requests.append(request)
        path = urlsplit(request.url).path
        handler = self.handlers[path]
        body = handler(request) if callable(handler) else handler
        if isinstance(body, requests.Response):
            body.url = request.url
            return body
        return _response(body, url=request.url)


@pytest.fixture
def make_tap(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(auth.RedditToken, "get", lambda self: "access")
    accounts = {
        "a2_one": {"id": "a2_one", "time_zone_id": "America/Los_Angeles", "currency": "USD", "name": "One"},
        "a2_two": {"id": "a2_two", "time_zone_id": "UTC", "currency": "EUR", "name": "Two"},
    }
    monkeypatch.setattr(TapRedditAds, "account", lambda self, i: accounts[i])

    def make(**overrides: object) -> TapRedditAds:
        config = {**CONFIG, **overrides}
        return TapRedditAds(config={k: v for k, v in config.items() if v is not None}, parse_env_config=False, validate_config=True)

    return make


@pytest.fixture
def tap(make_tap) -> TapRedditAds:
    return make_tap()


def _no_wait():
    yield
    while True:
        yield 0


def _wire(tap: TapRedditAds, stream_name: str, fake: FakeReddit):
    stream = tap.streams[stream_name]
    stream.requests_session.send = fake.send  # type: ignore[method-assign]
    return stream


def test_streams_and_keys(tap: TapRedditAds) -> None:
    for name in ["ad_accounts", "campaigns", "ad_groups", "ads", "campaign_report", "ad_group_report", "ad_report"]:
        assert name in tap.streams
    assert tap.streams["ad_report"].primary_keys == ["ad_account_id", "ad_id", "date"]
    assert tap.streams["campaigns"].primary_keys == ["id"]
    reference = {"community", "geolocation", "interest", "time_zone"}
    for name in tap.streams:
        properties = tap.streams[name].schema["properties"]
        if name in reference:
            assert "ad_account_id" not in properties
        else:
            assert "ad_account_id" in properties and "account_id" in properties


def test_entities_page_through_next_url_per_account(tap: TapRedditAds) -> None:
    fake = FakeReddit()
    base = "https://ads-api.reddit.com/api/v3"

    def campaigns(request: requests.PreparedRequest) -> dict:
        account = urlsplit(request.url).path.split("/")[4]
        query = dict(parse_qsl(urlsplit(request.url).query))
        if account == "a2_one" and "page.token" not in query:
            assert query["page.size"] == "1000"
            return {
                "data": [{"id": "c1", "ad_account_id": "a2_one", "name": "C1", "schedule": [{"day": 1}], "special_ad_categories": ["NONE"]}],
                "pagination": {"next_url": f"{base}/ad_accounts/a2_one/campaigns?page.token=abc&page.size=1000"},
            }
        if account == "a2_one":
            assert query["page.token"] == "abc"
            return {"data": [{"id": "c2", "ad_account_id": "a2_one"}], "pagination": {"next_url": None}}
        return {"data": [{"id": "c3"}], "pagination": {}}

    fake.handlers["/api/v3/ad_accounts/a2_one/campaigns"] = campaigns
    fake.handlers["/api/v3/ad_accounts/a2_two/campaigns"] = campaigns
    stream = _wire(tap, "campaigns", fake)
    rows = [r for p in stream.partitions for r in stream.get_records(p)]
    assert [(r["id"], r["ad_account_id"]) for r in rows] == [("c1", "a2_one"), ("c2", "a2_one"), ("c3", "a2_two")]
    assert rows[0]["schedule"] == '[{"day":1}]'  # objects and lists load as JSON text
    assert rows[0]["special_ad_categories"] == '["NONE"]'
    assert all(r.headers["Authorization"] == "Bearer access" for r in fake.requests)
    assert all(r.headers["User-Agent"] == "test-agent" for r in fake.requests)


def test_next_url_on_another_host_is_refused(tap: TapRedditAds) -> None:
    fake = FakeReddit()
    fake.handlers["/api/v3/ad_accounts/a2_one/ads"] = {
        "data": [{"id": "x"}],
        "pagination": {"next_url": "https://evil.example.com/steal?page.token=1"},
    }
    stream = _wire(tap, "ads", fake)
    with pytest.raises(Exception, match="another host"):
        list(stream.get_records({"ad_account_id": "a2_one"}))


def test_report_body_windows_lookback_and_money(make_tap, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    tap = make_tap(lookback_days=1, report_window_days=2)
    fake = FakeReddit()
    bodies: list[dict] = []

    def report(request: requests.PreparedRequest) -> dict:
        body = json.loads(request.body)
        bodies.append(body)
        return {
            "data": {
                "metrics_updated_at": "2026-11-04T10:00:00Z",
                "metrics": [
                    {"ad_id": "ad1", "date": "2026-11-02", "spend": 12_345_678, "cpc": 1_500_000.0, "impressions": 10, "clicks": 3, "conversion_purchase_ecpa": 2_000_000.0, "conversion_purchase_total_value": 4200},
                    {"ad_id": "ad1", "date": "2026-11-04", "spend": 1},  # outside the asked days
                ],
            },
            "pagination": {},
        }

    fake.handlers["/api/v3/ad_accounts/a2_one/reports"] = report
    stream = _wire(tap, "ad_report", fake)
    monkeypatch.setattr(type(stream), "get_starting_replication_key_value", lambda self, c: "2026-11-02")
    rows = list(stream.get_records({"ad_account_id": "a2_one"}))
    # bookmark 11-02 less one day = 11-01, through end_date 11-03, two days a window.
    assert [(b["data"]["starts_at"], b["data"]["ends_at"]) for b in bodies] == [
        ("2026-11-01T00:00:00Z", "2026-11-03T00:00:00Z"),
        ("2026-11-03T00:00:00Z", "2026-11-04T00:00:00Z"),
    ]
    data = bodies[0]["data"]
    assert data["breakdowns"] == ["AD_ID", "DATE"]
    assert data["time_zone_id"] == "America/Los_Angeles"
    assert data["fields"][:2] == ["AD_ID", "DATE"] and "SPEND" in data["fields"]
    # The 11-02 row comes back in both windows' answers here; only the first window keeps it.
    assert len(rows) == 1
    row = rows[0]
    # Money as Reddit sends it (microcurrency), as Fivetran writes it.
    assert row["spend"] == 12_345_678 and "spend_micro" not in row
    assert row["cpc"] == pytest.approx(1_500_000)
    assert row["conversion_purchase_ecpa"] == pytest.approx(2_000_000)
    assert row["conversion_purchase_total_value"] == 4200
    assert row["ad_account_id"] == "a2_one"
    assert row["time_zone_id"] == "America/Los_Angeles"
    assert row["metrics_updated_at"] == "2026-11-04T10:00:00Z"
    # Each asked window is said on stdout (Aria's loader replaces all of its days).
    windows = [json.loads(line) for line in capsys.readouterr().out.splitlines() if '"ARIA_WINDOW"' in line]
    assert windows == [
        {"type": "ARIA_WINDOW", "stream": "ad_report", "accounts": {"ad_account_id": "a2_one"}, "start": "2026-11-01", "end": "2026-11-02"},
        {"type": "ARIA_WINDOW", "stream": "ad_report", "accounts": {"ad_account_id": "a2_one"}, "start": "2026-11-03", "end": "2026-11-03"},
    ]


def test_report_without_bookmark_starts_at_start_date(tap: TapRedditAds, monkeypatch: pytest.MonkeyPatch) -> None:
    stream = tap.streams["campaign_report"]
    monkeypatch.setattr(type(stream), "get_starting_replication_key_value", lambda self, c: None)
    assert stream.windows({"ad_account_id": "a2_two"}) == [(dt.date(2026, 11, 1), dt.date(2026, 11, 3))]


def test_end_date_defaults_to_the_accounts_today(make_tap, monkeypatch: pytest.MonkeyPatch) -> None:
    tap = make_tap(end_date=None)
    stream = tap.streams["campaign_report"]
    monkeypatch.setattr(type(stream), "get_starting_replication_key_value", lambda self, c: None)
    windows = stream.windows({"ad_account_id": "a2_two"})
    assert windows[-1][1] == dt.datetime.now(dt.timezone.utc).date()


def test_report_429_retries_then_reads(tap: TapRedditAds, monkeypatch: pytest.MonkeyPatch) -> None:
    fake = FakeReddit()
    answers = [_response({"error": "rate"}, 429), {"data": {"metrics": [{"campaign_id": "c", "date": "2026-11-01", "spend": 1_000_000}]}}]
    fake.handlers["/api/v3/ad_accounts/a2_two/reports"] = lambda request: answers.pop(0)
    stream = _wire(tap, "campaign_report", fake)
    monkeypatch.setattr(type(stream), "backoff_wait_generator", lambda self: _no_wait())
    monkeypatch.setattr(type(stream), "get_starting_replication_key_value", lambda self, c: None)
    rows = list(stream.get_records({"ad_account_id": "a2_two"}))
    assert [r["spend"] for r in rows] == [1_000_000]


def test_expired_token_is_minted_again_once(tap: TapRedditAds, monkeypatch: pytest.MonkeyPatch) -> None:
    tokens = iter(["old", "new"])
    current = {"v": next(tokens)}
    monkeypatch.setattr(auth.RedditToken, "get", lambda self: current["v"])
    monkeypatch.setattr(auth.RedditToken, "invalidate", lambda self: current.update(v=next(tokens)))
    fake = FakeReddit()

    def ads(request: requests.PreparedRequest):
        if request.headers["Authorization"] == "Bearer old":
            return _response({"error": "expired"}, 401)
        return {"data": [{"id": "ad"}]}

    fake.handlers["/api/v3/ad_accounts/a2_one/ads"] = ads
    stream = _wire(tap, "ads", fake)
    assert [r["id"] for r in stream.get_records({"ad_account_id": "a2_one"})] == ["ad"]


def test_refused_refresh_token_says_invalid_grant(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(auth.requests, "post", lambda *a, **k: _response({"error": "invalid_grant"}, 400))
    token = auth.RedditToken("c", "s", "rt", "ua")
    with pytest.raises(auth.RefreshTokenRefused, match="invalid_grant"):
        token.get()


def test_token_minted_with_basic_auth_and_reused(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = []

    def post(url, **kwargs):
        calls.append((url, kwargs))
        return _response({"access_token": "tok", "expires_in": 3600})

    monkeypatch.setattr(auth.requests, "post", post)
    token = auth.RedditToken("c", "s", "rt", "ua")
    assert token.get() == "tok" and token.get() == "tok"
    assert len(calls) == 1
    url, kwargs = calls[0]
    assert url == "https://www.reddit.com/api/v1/access_token"
    assert kwargs["auth"] == ("c", "s")
    assert kwargs["data"] == {"grant_type": "refresh_token", "refresh_token": "rt"}
    assert kwargs["headers"]["User-Agent"] == "ua"


def test_money_columns_are_in_the_report_schemas(tap: TapRedditAds) -> None:
    for name in fields.REPORT_LEVELS:
        properties = tap.streams[name].schema["properties"]
        for column in fields.MICRO_COLUMNS - {"spend"}:
            assert properties[column]["type"][0] == "number"
        assert properties["spend"]["type"][0] == "integer"  # Fivetran's INT64 micros
        assert "spend_micro" not in properties
        assert set(f.lower() for f in fields.REPORT_METRICS) <= set(properties)


def test_legacy_account_id_is_one_more_account() -> None:
    t = TapRedditAds(config={**CONFIG, "account_id": "a2_three"}, parse_env_config=False)
    assert t.ad_account_ids == ["a2_one", "a2_two", "a2_three"]


def test_campaign_and_ad_group_times_are_date_times(tap: TapRedditAds) -> None:
    """Fivetran types start_time / end_time as TIMESTAMP."""
    for name in ("campaigns", "ad_groups"):
        properties = tap.streams[name].schema["properties"]
        for column in ("start_time", "end_time"):
            assert properties[column].get("format") == "date-time"
