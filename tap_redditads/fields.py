"""What the report streams ask Reddit for (POST /ad_accounts/{id}/reports)."""

from __future__ import annotations

# stream -> (the breakdown besides DATE, the id column it returns)
REPORT_LEVELS: dict[str, tuple[str, str]] = {
    "campaign_report": ("CAMPAIGN_ID", "campaign_id"),
    "ad_group_report": ("AD_GROUP_ID", "ad_group_id"),
    "ad_report": ("AD_ID", "ad_id"),
}

_CONVERSION_EVENTS = (
    "PURCHASE",
    "LEAD",
    "SIGN_UP",
    "PAGE_VISIT",
    "VIEW_CONTENT",
    "SEARCH",
    "ADD_TO_CART",
    "ADD_TO_WISHLIST",
    "CUSTOM",
)

# Events Reddit reports value, items and average value for (its enum has no
# CONVERSION_SIGN_UP_TOTAL_VALUE: sign-up value is CONVERSION_SIGNUP_*).
_VALUED_EVENTS = ("PURCHASE", "ADD_TO_CART", "ADD_TO_WISHLIST", "CUSTOM")

REPORT_METRICS: list[str] = [
    "CURRENCY",
    "IMPRESSIONS",
    "REACH",
    "FREQUENCY",
    "CLICKS",
    "ENGAGED_CLICK",
    "SPEND",
    "CPC",
    "CTR",
    "ECPM",
    "CPV",
    "VIDEO_STARTED",
    "VIDEO_VIEWABLE_IMPRESSIONS",
    "VIDEO_FULLY_VIEWABLE_IMPRESSIONS",
    "VIDEO_WATCHED_3_SECONDS",
    "VIDEO_WATCHED_5_SECONDS",
    "VIDEO_WATCHED_10_SECONDS",
    "VIDEO_WATCHED_25_PERCENT",
    "VIDEO_WATCHED_50_PERCENT",
    "VIDEO_WATCHED_75_PERCENT",
    "VIDEO_WATCHED_95_PERCENT",
    "VIDEO_WATCHED_100_PERCENT",
    "VIDEO_VIEW_RATE",
    "VIDEO_COMPLETION_RATE",
    "KEY_CONVERSION_TOTAL_COUNT",
    "KEY_CONVERSION_CLICKS",
    "KEY_CONVERSION_VIEWS",
    "KEY_CONVERSION_RATE",
    "KEY_CONVERSION_ECPA",
    "REDDIT_LEADS",
    "CONVERSION_ROAS",
    *[f"CONVERSION_{event}_{kind}" for event in _CONVERSION_EVENTS for kind in ("CLICKS", "VIEWS", "ECPA")],
    *[
        f"CONVERSION_{event}_{kind}"
        for event in _VALUED_EVENTS
        for kind in ("TOTAL_VALUE", "AVG_VALUE", "TOTAL_ITEMS")
    ],
    "CONVERSION_LEAD_TOTAL_VALUE",
    "CONVERSION_LEAD_AVG_VALUE",
    "CONVERSION_SIGNUP_TOTAL_VALUE",
    "CONVERSION_SIGNUP_AVG_VALUE",
]

# Money Reddit reports in microcurrency (millionths of the account's currency). The tap writes
# them divided by 1,000,000; spend is also kept as Reddit sent it (spend_micro).
MICRO_COLUMNS: frozenset[str] = frozenset(
    {"spend", "cpc", "ecpm", "cpv", "key_conversion_ecpa"}
    | {f"conversion_{event.lower()}_ecpa" for event in _CONVERSION_EVENTS}
)
