"""Fivetran parity streams, offline: the fake Reddit answers with payloads shaped like the live API's."""

from __future__ import annotations

import json
from urllib.parse import parse_qsl, urlsplit

import pytest
import requests

from tap_redditads import fields, streams
from tap_redditads.tap import TapRedditAds
from tests.test_core import FakeReddit, _response, _wire, make_tap, tap  # noqa: F401

BASE = "https://ads-api.reddit.com/api/v3"

AD_GROUP = {
    "id": "ag1",
    "ad_account_id": "a2_one",
    "campaign_id": "c1",
    "name": "AG 1",
    "schedule": [
        {"start_day": 0, "start_hour": 5, "end_day": 0, "end_hour": 8},
        {"start_day": 1, "start_hour": 12, "end_day": 1, "end_hour": 14},
    ],
    "targeting": {
        "communities": ["postgresql", "sql"],
        "excluded_communities": ["memes"],
        "geolocations": ["US", "CA"],
        "excluded_geolocations": ["CN"],
        "interests": ["software_v3"],
        "excluded_interests": [],
        "keywords": ["banking database"],
        "excluded_keywords": ["free"],
        "custom_audience_ids": ["er.1"],
        "excluded_custom_audience_ids": [],
        "devices": [{"type": "MOBILE", "os": "IOS", "min_version": "14.0.0", "max_version": None, "label_map": {"a": 1}}],
        "expand_targeting": True,
        "gender": None,
        "age_targeting": {},
    },
}
AD = {
    "id": "ad1",
    "ad_account_id": "a2_one",
    "ad_group_id": "ag1",
    "event_trackers": [{"type": "CLICK", "url": "https://t.example/c"}, {"type": "VIEW", "url": "https://t.example/v"}],
}
AUDIENCES = [
    {
        "id": "er.1",
        "ad_account_id": "a2_one",
        "name": "Engaged",
        "modified_at": "2026-12-28T22:28:58.712000+00:00",
        "type": "ENGAGEMENT_RETARGETING",
        "engagement_audience_config": {"tracking_types": ["VIDEO_WATCHED_50_PERCENT", "CLICKS"], "lookback_window_days": 90, "campaign_ids": ["c1"]},
    },
    {
        "id": "pr.2",
        "ad_account_id": "a2_one",
        "name": "Site visitors",
        "type": "PIXEL_RETARGETING",
        "pixel_audience_config": {"custom_targetings": [], "targetings": ["PAGE_VISIT", "ADD_TO_CART"], "lookback_window_days": 90, "pixel_ids": ["a2_one"]},
    },
]


def _rows(stream, account: str = "a2_one") -> list[dict]:
    return list(stream.get_records({"ad_account_id": account}))


def _entities(tap: TapRedditAds, fake: FakeReddit) -> None:
    fake.handlers["/api/v3/ad_accounts/a2_one/ad_groups"] = {"data": [AD_GROUP], "pagination": {}}
    fake.handlers["/api/v3/ad_accounts/a2_one/ads"] = {"data": [AD], "pagination": {}}
    fake.handlers["/api/v3/ad_accounts/a2_one/custom_audiences"] = {"data": AUDIENCES, "pagination": {}}
    for name in ("ad_groups", "ads", "custom_audiences", *[cls.name for cls in streams.DERIVED_STREAMS]):
        _wire(tap, name, fake)


# --- Entities and the tables made from them ------------------------------------------------


def test_entity_columns_in_fivetran_shape(tap: TapRedditAds) -> None:
    fake = FakeReddit()
    _entities(tap, fake)
    group = _rows(tap.streams["ad_groups"])[0]
    assert group["account_id"] == "a2_one"
    assert group["expand_targeting"] is True
    assert group["targeting_gender"] is None
    assert group.get("targeting_min_age") is None and group.get("targeting_max_age") is None
    assert json.loads(group["targeting"])["communities"] == ["postgresql", "sql"]  # the JSON stays
    engaged, pixel = _rows(tap.streams["custom_audiences"])
    assert engaged["engagement_audience_configlookback_window_days"] == 90
    assert engaged["updated_at"] == "2026-12-28T22:28:58.712000+00:00"
    assert pixel["pixel_audience_configlookback_window_days"] == "90"
    assert pixel["engagement_audience_configlookback_window_days"] is None


def test_derived_tables_reuse_the_entity_payloads(tap: TapRedditAds) -> None:
    fake = FakeReddit()
    _entities(tap, fake)
    _rows(tap.streams["ad_groups"])
    _rows(tap.streams["ads"])
    _rows(tap.streams["custom_audiences"])
    asked = len(fake.requests)
    got = {cls.name: _rows(tap.streams[cls.name]) for cls in streams.DERIVED_STREAMS}
    assert len(fake.requests) == asked  # nothing more asked of Reddit

    def pick(name: str, *columns: str) -> list[tuple]:
        return [tuple(r[c] for c in columns) for r in got[name]]

    assert pick("targeting_community", "ad_group_id", "community_id", "excluded") == [
        ("ag1", "postgresql", False), ("ag1", "sql", False), ("ag1", "memes", True)
    ]
    assert pick("targeting_geolocation", "geolocation_id", "excluded") == [("US", False), ("CA", False), ("CN", True)]
    assert pick("targeting_interest", "interest_id", "excluded") == [("software_v3", False)]
    assert pick("targeting_keyword", "keyword", "excluded") == [("banking database", False), ("free", True)]
    assert pick("targeting_custom_audience", "custom_audience_id", "excluded") == [("er.1", False)]
    device = got["targeting_device"][0]
    assert (device["index"], device["os"], device["min_version"], device["max_version"]) == (1, "IOS", "14.0.0", None)
    assert device["label_map"] == '{"a":1}'
    assert pick("schedule", "index", "start_day", "start_hour", "end_day", "end_hour") == [(1, 0, 5, 0, 8), (2, 1, 12, 1, 14)]
    assert pick("event_tracker", "ad_id", "index", "type") == [("ad1", 1, "CLICK"), ("ad1", 2, "VIEW")]
    assert pick("engagement_audience_campaign", "custom_audience_id", "campaign_id") == [("er.1", "c1")]
    assert pick("engagement_audience_tracking_type", "custom_audience_id", "index", "value") == [
        ("er.1", 1, "VIDEO_WATCHED_50_PERCENT"), ("er.1", 2, "CLICKS")
    ]
    assert pick("pixel_audience_targeting", "custom_audience_id", "index", "value") == [
        ("pr.2", 1, "PAGE_VISIT"), ("pr.2", 2, "ADD_TO_CART")
    ]
    for rows in got.values():
        assert all(r["ad_account_id"] == "a2_one" and r["account_id"] == "a2_one" for r in rows)


def test_derived_table_reads_the_list_once_when_its_entity_is_not_synced(tap: TapRedditAds) -> None:
    fake = FakeReddit()
    _entities(tap, fake)
    assert len(_rows(tap.streams["targeting_keyword"])) == 2
    assert len(_rows(tap.streams["schedule"])) == 2
    paths = [urlsplit(r.url).path for r in fake.requests]
    assert paths == ["/api/v3/ad_accounts/a2_one/ad_groups"]  # one list read, shared by both


def test_custom_audiences_page_through_next_url(tap: TapRedditAds) -> None:
    fake = FakeReddit()

    def audiences(request: requests.PreparedRequest) -> dict:
        query = dict(parse_qsl(urlsplit(request.url).query))
        if "page.token" not in query:
            return {"data": AUDIENCES[:1], "pagination": {"next_url": f"{BASE}/ad_accounts/a2_one/custom_audiences?page.token=t2"}}
        return {"data": AUDIENCES[1:], "pagination": {"next_url": None}}

    fake.handlers["/api/v3/ad_accounts/a2_one/custom_audiences"] = audiences
    assert [r["id"] for r in _rows(_wire(tap, "custom_audiences", fake))] == ["er.1", "pr.2"]


# --- Reports -------------------------------------------------------------------------------


def _report_tap(make_tap, monkeypatch, name: str):  # noqa: ANN001
    tap = make_tap(report_window_days=31)
    fake = FakeReddit()
    stream = _wire(tap, name, fake)
    monkeypatch.setattr(type(stream), "get_starting_replication_key_value", lambda self, c: None)
    return tap, fake, stream


def test_account_and_country_reports(make_tap, monkeypatch: pytest.MonkeyPatch) -> None:
    tap, fake, stream = _report_tap(make_tap, monkeypatch, "account_report")
    bodies: list[dict] = []

    def report(request: requests.PreparedRequest) -> dict:
        bodies.append(json.loads(request.body))
        return {"data": {"metrics": [{"date": "2026-11-02", "spend": 2_500_000, "impressions": 7, "video_plays_with_sound": 3, "app_install_mmp_install_count": 1, "app_install_install_count": 4}]}}

    fake.handlers["/api/v3/ad_accounts/a2_one/reports"] = report
    rows = _rows(stream)
    data = bodies[0]["data"]
    assert data["breakdowns"] == ["DATE"]
    assert data["fields"][0] == "DATE"
    for field in ["VIDEO_PLAYS_EXPANDED", "VIDEO_PLAYS_WITH_SOUND", "PRIORITY", "GALLERY_ITEM_CAPTION", "APP_INSTALL_MMP_INSTALL_COUNT", "APP_INSTALL_SKAN_TOTAL_INSTALL_COUNT", "APP_INSTALL_INSTALL_COUNT"]:
        assert field in data["fields"]
    assert rows == [
        {
            **{k: rows[0][k] for k in rows[0]},
            "ad_account_id": "a2_one",
            "account_id": "a2_one",
            "date": "2026-11-02",
            "spend": 2.5,
            "spend_micro": 2_500_000,
            "video_plays_with_sound": 3,
            "app_install_install_count": 4,
        }
    ]

    tap, fake, stream = _report_tap(make_tap, monkeypatch, "campaign_country_report")
    bodies.clear()
    fake.handlers["/api/v3/ad_accounts/a2_one/reports"] = lambda r: (
        bodies.append(json.loads(r.body)) or {"data": {"metrics": [{"campaign_id": "c1", "country": "US", "date": "2026-11-01", "clicks": 2}]}}
    )
    rows = _rows(stream)
    assert bodies[0]["data"]["breakdowns"] == ["CAMPAIGN_ID", "COUNTRY", "DATE"]
    assert (rows[0]["campaign_id"], rows[0]["country"], rows[0]["clicks"]) == ("c1", "US", 2)
    assert stream.primary_keys == ["ad_account_id", "campaign_id", "country", "date"]


def test_legacy_fields_refused_are_asked_again_without(make_tap, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture) -> None:
    tap, fake, stream = _report_tap(make_tap, monkeypatch, "campaign_report")
    asked: list[list[str]] = []

    def report(request: requests.PreparedRequest):
        names = json.loads(request.body)["data"]["fields"]
        asked.append(names)
        if "APP_INSTALL_INSTALL_COUNT" in names:
            return _response({"error": {"message": "invalid field APP_INSTALL_INSTALL_COUNT"}}, 400)
        return {"data": {"metrics": [{"campaign_id": "c1", "date": "2026-11-01", "spend": 1_000_000}]}}

    fake.handlers["/api/v3/ad_accounts/a2_one/reports"] = report
    rows = _rows(stream)
    assert [r["spend"] for r in rows] == [1.0]
    assert ["APP_INSTALL_INSTALL_COUNT" in a for a in asked] == [True, False]
    assert tap.legacy_report_fields is False
    assert "REPORT LEGACY FIELDS REFUSED" in capfd.readouterr().err
    # The other report streams of the run don't ask for them again.
    other = _wire(tap, "ad_report", fake)
    monkeypatch.setattr(type(other), "get_starting_replication_key_value", lambda self, c: None)
    fake.handlers["/api/v3/ad_accounts/a2_one/reports"] = lambda r: (asked.append(json.loads(r.body)["data"]["fields"]) or {"data": {"metrics": []}})
    _rows(other)
    assert "APP_INSTALL_INSTALL_COUNT" not in asked[-1]


def test_another_400_still_fails(make_tap, monkeypatch: pytest.MonkeyPatch) -> None:
    tap, fake, stream = _report_tap(make_tap, monkeypatch, "campaign_report")
    fake.handlers["/api/v3/ad_accounts/a2_one/reports"] = lambda r: _response({"error": "bad time zone"}, 400)
    with pytest.raises(Exception, match="bad time zone"):
        _rows(stream)


# --- Conversions reports -------------------------------------------------------------------


def _conversions_answer() -> dict:
    metrics = {"ad_id": "ad1", "date": "2026-11-02"}
    for field in fields.CONVERSION_FIELDS:
        metrics[field.lower()] = 0
    metrics.update(
        {
            "conversion_page_visit_clicks": 12,
            "conversion_page_visit_views": 3,
            "conversion_page_visit_ecpa": 2_500_000.0,
            "conversion_signup_total_value": 900,
            "conversion_purchase_total_value": 4200,
            "conversion_purchase_total_items": 2,
        }
    )
    for field in fields.CONVERSION_FIELDS:
        if not field.startswith("CONVERSION_CUSTOM_"):
            for suffix in ("_app", "_offline", "_other"):
                metrics[field.lower() + suffix] = 0
    metrics["conversion_page_visit_clicks_app"] = 5
    metrics["conversion_sign_up_total_value_app"] = 7
    metrics["conversion_custom_events"] = {
        "view_item": {
            "values": [
                {"metric_type": "CLICKS", "action_source": "WEBSITE", "value": 4},
                {"metric_type": "ECPA", "action_source": "WEBSITE", "value": 1_000_000.0},
                {"metric_type": "TOTAL_VALUE", "action_source": "WEBSITE", "value": 240000.0},
                {"metric_type": "CLICKS", "action_source": "APP", "value": 1},
                {"metric_type": "ROAS", "value": 0.5},
            ]
        }
    }
    return {"data": {"metrics_updated_at": "2026-11-03T00:00:00Z", "metrics": [metrics, {"ad_id": "ad1", "date": "2026-11-09"}]}, "pagination": {}}


def test_conversions_report_by_event_and_action_source(make_tap, monkeypatch: pytest.MonkeyPatch) -> None:
    tap, fake, stream = _report_tap(make_tap, monkeypatch, "ad_conversions_report")
    monkeypatch.setattr(TapRedditAds, "custom_event_names", lambda self, a: ["view_item", "purchase"])
    bodies: list[dict] = []
    fake.handlers["/api/v3/ad_accounts/a2_one/reports"] = lambda r: bodies.append(json.loads(r.body)) or _conversions_answer()
    rows = _rows(stream)
    data = bodies[0]["data"]
    assert data["breakdowns"] == ["AD_ID", "DATE"]
    assert data["fields"][:2] == ["AD_ID", "DATE"] and "CONVERSION_PURCHASE_CLICKS" in data["fields"]
    assert {"conversion_field": "CONVERSION_PURCHASE_CLICKS", "action_sources": ["APP", "PHYSICAL_STORE", "OTHER"]} in data["conversion_metrics"]
    assert not any(m["conversion_field"].startswith("CONVERSION_CUSTOM_") for m in data["conversion_metrics"])
    # A custom event named like a standard event is left out (it would repeat a key).
    assert [e["name"] for e in data["conversion_custom_events"]] == ["view_item"]
    metrics = data["conversion_custom_events"][0]["metrics"]
    assert {"metric_type": "CLICKS", "action_sources": list(fields.ACTION_SOURCES)} in metrics
    assert {"metric_type": "ROAS"} in metrics

    by_key = {(r["event_name"], r["action_source"]): r for r in rows}
    # 8 standard events x 4 sources, the generic custom event on WEBSITE only, view_item on 2 sources.
    assert len(rows) == 8 * 4 + 1 + 2
    assert ("custom", "APP") not in by_key and ("custom", "WEBSITE") in by_key
    page_visit = by_key[("page_visit", "WEBSITE")]
    assert (page_visit["clicks"], page_visit["views"]) == (12, 3)
    assert page_visit["ecpa"] == pytest.approx(2.5) and page_visit["ecpa_micro"] == 2_500_000.0
    assert by_key[("page_visit", "APP")]["clicks"] == 5
    assert by_key[("sign_up", "WEBSITE")]["total_value"] == 900
    assert by_key[("sign_up", "APP")]["total_value"] == 7
    assert by_key[("purchase", "WEBSITE")]["total_items"] == 2
    view_item = by_key[("view_item", "WEBSITE")]
    assert (view_item["clicks"], view_item["total_value"], view_item["roas"]) == (4, 240000, 0.5)
    assert isinstance(view_item["total_value"], int)
    assert view_item["ecpa"] == pytest.approx(1.0)
    assert by_key[("view_item", "APP")]["clicks"] == 1 and by_key[("view_item", "APP")].get("roas") is None
    row = rows[0]
    assert (row["ad_id"], row["date"], row["ad_account_id"], row["account_id"]) == ("ad1", "2026-11-02", "a2_one", "a2_one")
    assert row["time_zone_id"] == "America/Los_Angeles" and row["metrics_updated_at"] == "2026-11-03T00:00:00Z"
    for column in fields.ATTRIBUTION_WINDOW_COLUMNS:
        assert column in stream.schema["properties"] and row.get(column) is None


def test_conversions_report_without_action_sources(make_tap, monkeypatch: pytest.MonkeyPatch) -> None:
    tap, fake, stream = _report_tap(make_tap, monkeypatch, "ad_group_conversions_report")
    monkeypatch.setattr(TapRedditAds, "custom_event_names", lambda self, a: ["view_item"])
    bodies: list[dict] = []

    def report(request: requests.PreparedRequest) -> dict:
        bodies.append(json.loads(request.body))
        answer = _conversions_answer()
        for m in answer["data"]["metrics"]:
            m["ad_group_id"] = m.pop("ad_id")
            for key in [k for k in m if k.endswith(("_app", "_offline", "_other"))]:
                del m[key]
            if "conversion_custom_events" in m:
                m["conversion_custom_events"]["view_item"]["values"] = [
                    {"metric_type": "CLICKS", "value": 4},
                    {"metric_type": "ROAS", "value": 0.5},
                ]
        return answer

    fake.handlers["/api/v3/ad_accounts/a2_one/reports"] = report
    rows = _rows(stream)
    data = bodies[0]["data"]
    assert "conversion_metrics" not in data
    assert data["conversion_custom_events"][0]["metrics"][0] == {"metric_type": "VIEWS"}
    assert stream.primary_keys == ["ad_account_id", "ad_group_id", "date", "event_name"]
    assert "action_source" not in stream.schema["properties"]
    assert sorted(r["event_name"] for r in rows) == sorted([*fields.STANDARD_EVENTS, "view_item"])
    assert all("action_source" not in r for r in rows)
    view_item = next(r for r in rows if r["event_name"] == "view_item")
    assert (view_item["clicks"], view_item["roas"]) == (4, 0.5)


def test_conversions_report_skips_sources_reddit_did_not_answer(make_tap, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture) -> None:
    tap, fake, stream = _report_tap(make_tap, monkeypatch, "campaign_conversions_report")
    monkeypatch.setattr(TapRedditAds, "custom_event_names", lambda self, a: [])
    fake.handlers["/api/v3/ad_accounts/a2_one/reports"] = {
        "data": {"metrics": [{"campaign_id": "c1", "date": "2026-11-01", "conversion_purchase_clicks": 1}]}
    }
    rows = _rows(stream)
    assert [(r["event_name"], r["action_source"], r["clicks"]) for r in rows] == [("purchase", "WEBSITE", 1)]
    assert "rows_by_source={'WEBSITE': 1}" in capfd.readouterr().err


def test_custom_event_names_from_the_pixels(make_tap, monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []
    answers = {
        "/ad_accounts/a2_one/pixels": {"data": [{"id": "a2_one"}], "pagination": {"next_url": None}},
        "/pixels/a2_one/last_fired_at": {
            "data": {"page_visit": "2026-12-20T00:00:00+00:00", "breakdown": {"view_item": "x", "Promo": "y"}, "custom_events": [{"name": "view_item", "last_fired_at": "x"}]}
        },
    }

    def get_json(self, path, params=None):  # noqa: ANN001
        calls.append(path)
        return answers[path]

    monkeypatch.setattr(TapRedditAds, "get_json", get_json)
    tap = TapRedditAds(config={"client_id": "c", "client_secret": "s", "refresh_token": "r", "ad_account_ids": ["a2_one"], "start_date": "2026-11-01"}, parse_env_config=False)
    assert tap.custom_event_names("a2_one") == ["view_item", "Promo"]
    assert tap.custom_event_names("a2_one") == ["view_item", "Promo"]
    assert calls == ["/ad_accounts/a2_one/pixels", "/pixels/a2_one/last_fired_at"]  # once a run


def test_custom_event_lookup_failure_gives_none(monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture) -> None:
    def get_json(self, path, params=None):  # noqa: ANN001
        raise RuntimeError("Reddit GET /ad_accounts/a2_one/pixels: HTTP 403 forbidden")

    monkeypatch.setattr(TapRedditAds, "get_json", get_json)
    tap = TapRedditAds(config={"client_id": "c", "client_secret": "s", "refresh_token": "r", "ad_account_ids": ["a2_one"], "start_date": "2026-11-01"}, parse_env_config=False)
    assert tap.custom_event_names("a2_one") == []
    assert "CUSTOM EVENTS UNAVAILABLE ad_account=a2_one" in capfd.readouterr().err


# --- Catalogs ------------------------------------------------------------------------------


def test_catalogs_read_once_a_run(tap: TapRedditAds) -> None:
    fake = FakeReddit()
    fake.handlers["/api/v3/targeting/geolocations"] = {"data": [{"id": "US", "name": "United States", "country": "US", "city": "", "region": "", "dma": 0, "postal_code": ""}]}
    fake.handlers["/api/v3/targeting/interests"] = {"data": [{"id": "pets_v3", "name": "Pets", "category": "Animals & Pets"}]}
    fake.handlers["/api/v3/time_zones"] = {"data": [{"id": "GMT", "code": "GMT", "name": "Greenwich Mean Time", "offset": 0, "dst_offset": 0, "is_dst_active": False}], "pagination": {}}

    def communities(request: requests.PreparedRequest) -> dict:
        query = dict(parse_qsl(urlsplit(request.url).query))
        if "page.token" not in query:
            assert query["page.size"] == "1000"
            return {"data": [{"id": "t5_1", "name": "sql", "subscriber_count": 5, "categories": ["Tech"]}], "pagination": {"next_url": f"{BASE}/targeting/communities?page.token=n&page.size=1000"}}
        return {"data": [{"id": "t5_2", "name": "postgresql", "subscriber_count": 9, "categories": []}], "pagination": {}}

    fake.handlers["/api/v3/targeting/communities"] = communities
    got = {}
    for name in ("geolocation", "interest", "time_zone", "community"):
        stream = _wire(tap, name, fake)
        assert stream.partitions is None
        got[name] = list(stream.get_records(None))
    assert [r["id"] for r in got["geolocation"]] == ["US"]
    assert [r["id"] for r in got["interest"]] == ["pets_v3"]
    assert [r["id"] for r in got["time_zone"]] == ["GMT"]
    assert [(r["id"], r["categories"]) for r in got["community"]] == [("t5_1", '["Tech"]'), ("t5_2", "[]")]
    assert all("ad_account_id" not in r for rows in got.values() for r in rows)
    geo = next(r for r in fake.requests if urlsplit(r.url).path.endswith("/geolocations"))
    assert urlsplit(geo.url).query == ""  # Reddit's geolocations call takes no paging


def test_every_fivetran_column_is_in_the_schemas(tap: TapRedditAds) -> None:
    """Fivetran 7109's Reddit Ads columns (gn-prod-pr-5987417394, 2026-12-29), by our stream."""
    app_install = [
        f"app_install_{e}_count"
        for e in ("add_payment_info", "add_to_cart", "app_launch", "completed_tutorial", "install", "level_achieved", "purchase", "search", "sign_up", "spend_credits", "view_content")
    ] + [
        "app_install_mmp_install_count", "app_install_mmp_total_install_count", "app_install_skan_install_count", "app_install_skan_total_install_count",
    ] + [
        f"app_install_mmp_{e}_count"
        for e in ("spend_credits", "add_payment_info", "purchase", "app_launch", "search", "completed_tutorial", "level_achieved", "add_to_cart", "view_content", "sign_up")
    ]
    report = [
        "account_id", "date", *app_install, "clicks", "conversion_roas", "cpc", "ctr", "ecpm", "gallery_item_caption", "impressions", "priority", "spend",
        "video_fully_viewable_impressions", "video_plays_expanded", "video_plays_with_sound", "video_started", "video_viewable_impressions",
        "video_watched_10_seconds", "video_watched_100_percent", "video_watched_25_percent", "video_watched_3_seconds", "video_watched_5_seconds",
        "video_watched_50_percent", "video_watched_75_percent", "video_watched_95_percent",
    ]
    conversions = ["account_id", "date", "event_name", *fields.ATTRIBUTION_WINDOW_COLUMNS, "avg_value", "total_items", "total_value", "clicks", "views", "ecpa", "roas"]
    expected = {
        "account_report": report,
        "campaign_report": [*report, "campaign_id"],
        "campaign_country_report": [*report, "campaign_id", "country"],
        "ad_group_report": [*report, "ad_group_id"],
        "ad_report": [*report, "ad_id"],
        "account_conversions_report": conversions,
        "campaign_conversions_report": [*conversions, "campaign_id", "action_source"],
        "campaign_country_conversions_report": [*conversions, "campaign_id", "country"],
        "ad_group_conversions_report": [*conversions, "ad_group_id"],
        "ad_conversions_report": [*conversions, "ad_id", "action_source"],
        "ads": ["id", "account_id", "ad_group_id", "campaign_id", "click_url", "configured_status", "effective_status", "is_processing", "name", "post_id", "post_url", "preview_expiry", "preview_url", "rejection_reason", "search_term", "created_at", "modified_at"],
        "ad_groups": ["account_id", "id", "bid_strategy", "bid_value", "campaign_id", "configured_status", "effective_status", "end_time", "goal_type", "goal_value", "is_processing", "name", "optimization_goal", "start_time", "expand_targeting", "campaign_objective_type", "targeting_min_age", "created_at", "bid_type", "targeting_gender", "modified_at", "targeting_max_age"],
        "campaigns": ["id", "account_id", "configured_status", "effective_status", "funding_instrument_id", "is_processing", "name", "objective", "view_through_conversion_type", "goal_value", "start_time", "goal_type", "bid_strategy", "end_time", "created_at", "bid_value", "bid_type", "type", "modified_at"],
        "ad_accounts": ["id", "admin_approval", "attribution_type", "app_attribution_type", "app_click_attribution_window", "app_view_attribution_window", "business_id", "click_attribution_window", "created_at", "currency", "modified_at", "name", "primary_contact_member_id", "suspension_reason", "time_zone_id", "type", "view_attribution_window", "spend_cap_type", "ugc_addon_default_on"],
        "custom_audiences": ["id", "account_id", "created_at", "customer_list_config_external_id", "customer_list_config_origin", "engagement_audience_configlookback_window_days", "lookalike_configsource_audience_id", "name", "pixel_audience_configlookback_window_days", "size_range_lower", "size_range_upper", "status", "type", "updated_at"],
        "community": ["id", "description", "icon_url", "name", "subscriber_count", "daily_impressions"],
        "geolocation": ["id", "country", "dma", "name", "postal_code", "region"],
        "interest": ["id", "category", "name"],
        "time_zone": ["id", "code", "dst_offset", "is_dst_active", "name", "offset"],
        "targeting_community": ["ad_group_id", "community_id", "excluded"],
        "targeting_geolocation": ["ad_group_id", "geolocation_id", "excluded"],
        "targeting_interest": ["ad_group_id", "interest_id", "excluded"],
        "targeting_keyword": ["ad_group_id", "keyword", "excluded"],
        "targeting_custom_audience": ["ad_group_id", "custom_audience_id", "excluded"],
        "targeting_device": ["ad_group_id", "label_map", "max_version", "min_version", "os", "type"],
        "schedule": ["ad_group_id", "end_day", "end_hour", "start_day", "start_hour"],
        "engagement_audience_campaign": ["campaign_id", "custom_audience_id"],
        "engagement_audience_tracking_type": ["custom_audience_id", "index", "value"],
        "pixel_audience_targeting": ["custom_audience_id", "index", "value"],
        "event_tracker": ["ad_id", "index", "type", "url"],
    }
    for name, columns in expected.items():
        missing = sorted(set(columns) - set(tap.streams[name].schema["properties"]))
        assert not missing, f"{name}: {missing}"


def test_a_whole_sync_writes_every_stream(make_tap, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture) -> None:
    """Every stream through the SDK's own sync (catalog, state, messages), against the fake Reddit."""
    fake = FakeReddit()
    _entities_handlers = {
        "/api/v3/ad_accounts/{a}": lambda a: {"data": {"id": a, "name": a, "currency": "USD", "time_zone_id": "UTC"}},
        "/api/v3/ad_accounts/{a}/campaigns": lambda a: {"data": [{"id": "c1", "ad_account_id": a}], "pagination": {}},
        "/api/v3/ad_accounts/{a}/ad_groups": lambda a: {"data": [dict(AD_GROUP, ad_account_id=a)], "pagination": {}},
        "/api/v3/ad_accounts/{a}/ads": lambda a: {"data": [dict(AD, ad_account_id=a)], "pagination": {}},
        "/api/v3/ad_accounts/{a}/custom_audiences": lambda a: {"data": AUDIENCES, "pagination": {}},
    }
    for account in ("a2_one", "a2_two"):
        for path, answer in _entities_handlers.items():
            fake.handlers[path.format(a=account)] = answer(account)
        fake.handlers[f"/api/v3/ad_accounts/{account}/reports"] = lambda r: {
            "data": {"metrics": [{"campaign_id": "c1", "ad_group_id": "ag1", "ad_id": "ad1", "country": "US", "date": "2026-11-02", "spend": 1_000_000, "conversion_purchase_clicks": 1}]}
        }
    fake.handlers["/api/v3/targeting/geolocations"] = {"data": [{"id": "US"}]}
    fake.handlers["/api/v3/targeting/interests"] = {"data": [{"id": "pets_v3"}]}
    fake.handlers["/api/v3/time_zones"] = {"data": [{"id": "GMT"}], "pagination": {}}
    fake.handlers["/api/v3/targeting/communities"] = {"data": [{"id": "t5_1", "name": "sql"}], "pagination": {}}
    monkeypatch.setattr(requests.Session, "send", lambda self, request, **kw: fake.send(request, **kw))
    monkeypatch.setattr(TapRedditAds, "custom_event_names", lambda self, a: [])
    tap = make_tap()
    tap.sync_all()
    out = [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.startswith("{")]
    records = {}
    for message in out:
        if message["type"] == "RECORD":
            records[message["stream"]] = records.get(message["stream"], 0) + 1
    assert set(records) == set(tap.streams)
    assert records["geolocation"] == 1  # once a run, not per account
    assert records["campaign_report"] == 2
    assert records["campaign_conversions_report"] == 2  # purchase on WEBSITE, per account
    paths = [urlsplit(r.url).path for r in fake.requests]
    assert paths.count("/api/v3/ad_accounts/a2_one/ad_groups") == 1  # targeting tables reuse it
