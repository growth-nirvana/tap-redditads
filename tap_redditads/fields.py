"""What the report streams ask Reddit for (POST /ad_accounts/{id}/reports)."""

from __future__ import annotations

# stream -> (the breakdowns besides DATE, the id columns they return). The account report has no
# breakdown but DATE: each request is one ad account's already.
REPORT_LEVELS: dict[str, tuple[list[str], list[str]]] = {
    "account_report": ([], []),
    "campaign_report": (["CAMPAIGN_ID"], ["campaign_id"]),
    "campaign_country_report": (["CAMPAIGN_ID", "COUNTRY"], ["campaign_id", "country"]),
    "ad_group_report": (["AD_GROUP_ID"], ["ad_group_id"]),
    "ad_report": (["AD_ID"], ["ad_id"]),
}

# stream -> (the breakdowns besides DATE, the id columns, whether rows are split by action source).
# Fivetran's Reddit Ads connector splits the campaign and ad conversions reports by action source,
# not the account, ad group and campaign x country ones.
CONVERSIONS_LEVELS: dict[str, tuple[list[str], list[str], bool]] = {
    "account_conversions_report": ([], [], False),
    "campaign_conversions_report": (["CAMPAIGN_ID"], ["campaign_id"], True),
    "campaign_country_conversions_report": (["CAMPAIGN_ID", "COUNTRY"], ["campaign_id", "country"], False),
    "ad_group_conversions_report": (["AD_GROUP_ID"], ["ad_group_id"], False),
    "ad_conversions_report": (["AD_ID"], ["ad_id"], True),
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

# The standard conversion event fields, as Reddit's `fields` and `conversion_metrics` enums name them.
CONVERSION_FIELDS: list[str] = [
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

# App install counts Fivetran's Reddit Ads reports carry, by the names Reddit documents (MMP- and
# SKAN-attributed).
APP_INSTALL_FIELDS: list[str] = [
    "APP_INSTALL_MMP_INSTALL_COUNT",
    "APP_INSTALL_MMP_TOTAL_INSTALL_COUNT",
    "APP_INSTALL_SKAN_INSTALL_COUNT",
    "APP_INSTALL_SKAN_TOTAL_INSTALL_COUNT",
    *[
        f"APP_INSTALL_MMP_{event}_COUNT"
        for event in (
            "ADD_PAYMENT_INFO",
            "ADD_TO_CART",
            "APP_LAUNCH",
            "COMPLETED_TUTORIAL",
            "LEVEL_ACHIEVED",
            "PURCHASE",
            "SEARCH",
            "SIGN_UP",
            "SPEND_CREDITS",
            "VIEW_CONTENT",
        )
    ],
]

# The unattributed app install counts Fivetran also carries. Reddit's report response documents
# them (app_install_install_count, ...) but its request enum no longer lists them: they are asked
# for, and if Reddit refuses the request for them the run asks once more without them, logs
# "REPORT LEGACY FIELDS REFUSED" and leaves them out for the rest of the run.
LEGACY_APP_INSTALL_FIELDS: list[str] = [
    f"APP_INSTALL_{event}_COUNT"
    for event in (
        "ADD_PAYMENT_INFO",
        "ADD_TO_CART",
        "APP_LAUNCH",
        "COMPLETED_TUTORIAL",
        "INSTALL",
        "LEVEL_ACHIEVED",
        "PURCHASE",
        "SEARCH",
        "SIGN_UP",
        "SPEND_CREDITS",
        "VIEW_CONTENT",
    )
]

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
    "VIDEO_PLAYS_EXPANDED",
    "VIDEO_PLAYS_WITH_SOUND",
    "KEY_CONVERSION_TOTAL_COUNT",
    "KEY_CONVERSION_CLICKS",
    "KEY_CONVERSION_VIEWS",
    "KEY_CONVERSION_RATE",
    "KEY_CONVERSION_ECPA",
    "REDDIT_LEADS",
    "CONVERSION_ROAS",
    "PRIORITY",
    "GALLERY_ITEM_CAPTION",
    *CONVERSION_FIELDS,
    *APP_INSTALL_FIELDS,
]

# Money Reddit reports in microcurrency (millionths of the account's currency). The tap writes
# them divided by 1,000,000; spend is also kept as Reddit sent it (spend_micro).
MICRO_COLUMNS: frozenset[str] = frozenset(
    {"spend", "cpc", "ecpm", "cpv", "key_conversion_ecpa"}
    | {f"conversion_{event.lower()}_ecpa" for event in _CONVERSION_EVENTS}
)

# --- Conversions reports: one row per day x entity x event (x action source) -----------------

# Reddit's action sources, and the suffix its report answer adds to a standard event's field for
# each when they are asked for with `conversion_metrics` (conversion_purchase_clicks_app, ...).
# WEBSITE is the plain field, as the wide reports read it.
ACTION_SOURCES: tuple[str, ...] = ("WEBSITE", "APP", "PHYSICAL_STORE", "OTHER")
ACTION_SOURCE_SUFFIX: dict[str, str] = {"WEBSITE": "", "APP": "_app", "PHYSICAL_STORE": "_offline", "OTHER": "_other"}

# event_name (as Fivetran writes it) -> Reddit's event in field names, and the sources it has.
# The generic custom event has no per-source answer fields: WEBSITE only.
STANDARD_EVENTS: dict[str, tuple[str, tuple[str, ...]]] = {
    event.lower(): (event, ("WEBSITE",) if event == "CUSTOM" else ACTION_SOURCES) for event in _CONVERSION_EVENTS
}

# Per-event metric columns: column -> Reddit's kind in a field name.
CONVERSION_KINDS: dict[str, str] = {
    "clicks": "CLICKS",
    "views": "VIEWS",
    "ecpa": "ECPA",
    "total_value": "TOTAL_VALUE",
    "total_items": "TOTAL_ITEMS",
    "avg_value": "AVG_VALUE",
}

# Name-keyed custom events (conversion_custom_events): the metrics asked for each, by action source;
# ROAS has no action source.
CUSTOM_EVENT_METRICS: tuple[str, ...] = ("VIEWS", "CLICKS", "ECPA", "TOTAL_VALUE", "TOTAL_ITEMS", "AVG_VALUE")

# Fivetran's conversions tables carry attribution window columns. Reddit's Ads API v3 reports
# conversions under the ad account's own attribution window only, so these are always null (they
# are null in Fivetran's tables too).
ATTRIBUTION_WINDOW_COLUMNS: tuple[str, ...] = tuple(
    f"{kind}_through_conversion_attribution_window_{window}"
    for kind in ("click", "view")
    for window in ("day", "week", "month")
)


def conversion_answer_keys(event: str, kind: str, source: str) -> list[str]:
    """The keys a report answer may hold one standard event's metric under, for an action source.

    Reddit spells sign-up value SIGNUP (CONVERSION_SIGNUP_TOTAL_VALUE) and its other metrics SIGN_UP."""
    suffix = ACTION_SOURCE_SUFFIX[source]
    base = f"conversion_{event.lower()}_{kind.lower()}"
    keys = [base + suffix]
    if event == "SIGN_UP":
        keys.append(f"conversion_signup_{kind.lower()}{suffix}")
    return keys
