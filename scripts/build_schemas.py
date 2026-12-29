"""Build tap_redditads/schemas/*.json from Reddit's Ads API v3 OpenAPI document.

    curl -s https://ads-api.reddit.com/api/v3/openapi.json -o /tmp/reddit-openapi.json
    python scripts/build_schemas.py /tmp/reddit-openapi.json

Entity and catalog streams get every property Reddit documents for the list response (and keep
any column they had). Objects and arrays are typed as strings: the tap writes them as JSON text.
Report streams get exactly the fields the tap requests (tap_redditads.fields), plus the columns
the tap adds. The tables made from entity payloads and the conversions reports are declared here.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from tap_redditads import fields  # noqa: E402

SCHEMAS = ROOT / "tap_redditads" / "schemas"


def main(openapi_path: str) -> None:
    doc = json.loads(Path(openapi_path).read_text())

    def res(node):
        while isinstance(node, dict) and "$ref" in node:
            target = doc
            for part in node["$ref"].lstrip("#/").split("/"):
                target = target[part]
            node = target
        return node

    def props(node) -> dict:
        node = res(node)
        out: dict = {}
        for key in ("allOf", "oneOf", "anyOf"):
            for sub in node.get(key, []):
                out.update(props(sub))
        for name, sub in node.get("properties", {}).items():
            out[name] = res(sub)
        return out

    def kinds(node) -> set[str]:
        node = res(node)
        t = node.get("type")
        if isinstance(t, str):
            return {t}
        if isinstance(t, list):
            return set(t)
        found: set[str] = set()
        for key in ("anyOf", "oneOf", "allOf"):
            for sub in node.get(key, []):
                found |= kinds(sub)
        if not found and "enum" in node:
            found.add("string")
        if not found and "properties" in node:
            found.add("object")
        return found

    def json_schema(node) -> dict:
        node = res(node)
        k = kinds(node) - {"null"}
        description = (node.get("description") or "").strip()
        if k <= {"integer"} and k:
            out = {"type": ["integer", "null"]}
        elif k <= {"number", "integer"} and k:
            out = {"type": ["number", "null"]}
        elif k == {"boolean"}:
            out = {"type": ["boolean", "null"]}
        elif k == {"array"}:
            # Lists (of strings too) load as JSON text: one column, no child table.
            out = {"type": ["string", "null"]}
        elif k == {"string"}:
            out = {"type": ["string", "null"]}
            if node.get("format") == "date-time":
                out["format"] = "date-time"
            elif node.get("format") == "date":
                out["format"] = "date"
        else:
            # objects and mixed types: JSON text
            out = {"type": ["string", "null"]}
        if description:
            out["description"] = " ".join(description.split())
        return out

    def list_item(path: str, method: str = "get"):
        op = doc["paths"][path][method]
        body = res(res(op["responses"]["200"])["content"]["application/json"]["schema"])
        data = props(body)["data"]
        return data.get("items", data) if res(data).get("type") == "array" else data

    def write(name: str, properties: dict, key: list[str]) -> None:
        for column in key:
            properties[column]["type"] = [t for t in properties[column]["type"] if t != "null"]
        schema = {"type": "object", "additionalProperties": False, "properties": properties}
        (SCHEMAS / f"{name}.json").write_text(json.dumps(schema, indent=2) + "\n")

    def merge_existing(name: str, properties: dict) -> dict:
        """Columns a stream had keep their place: a property Reddit's document no longer lists
        stays in the schema (a column is never dropped by a rebuild)."""
        path = SCHEMAS / f"{name}.json"
        if path.exists():
            for column, sub in json.loads(path.read_text())["properties"].items():
                properties.setdefault(column, sub)
        return properties

    def col(kind: str, description: str, fmt: str | None = None) -> dict:
        out: dict = {"type": [kind, "null"], "description": description}
        if fmt:
            out["format"] = fmt
        return out

    ad_account = col("string", "The ad account ID.")
    account_id = col("string", "The ad account ID (the same as ad_account_id; Fivetran's name).")
    never = " Reddit's Ads API v3 has no such field: always null (Fivetran's column, null there too)."

    # Entity streams: every property Reddit documents, plus Fivetran's flattened columns.
    extra_columns: dict[str, dict] = {
        "campaigns": {"is_processing": col("boolean", "Fivetran's column." + never)},
        "ad_groups": {
            "expand_targeting": col("boolean", "targeting.expand_targeting: whether Reddit may expand the targeting."),
            "is_processing": col("boolean", "Fivetran's column." + never),
            "targeting_gender": col("string", "targeting.gender: the gender targeted (null: all)."),
            "targeting_min_age": col("integer", "Fivetran's column. Reddit's Ads API v3 documents no age targeting: always null."),
            "targeting_max_age": col("integer", "Fivetran's column. Reddit's Ads API v3 documents no age targeting: always null."),
        },
        "ads": {
            "is_processing": col("boolean", "Fivetran's column." + never),
            "search_term": col("string", "Fivetran's column." + never),
        },
        "custom_audiences": {
            "customer_list_config_external_id": col("string", "customer_list_config.external_id."),
            "customer_list_config_origin": col("string", "customer_list_config.origin."),
            "engagement_audience_configlookback_window_days": col("integer", "engagement_audience_config.lookback_window_days."),
            "lookalike_configsource_audience_id": col("string", "lookalike_config.source_audience_id."),
            "pixel_audience_configlookback_window_days": col("string", "pixel_audience_config.lookback_window_days, as text (Fivetran's type)."),
            "updated_at": col("string", "When the audience was last modified (modified_at; Fivetran's name).", "date-time"),
        },
    }
    for name, path in (
        ("ad_accounts", "/ad_accounts/{ad_account_id}"),
        ("campaigns", "/ad_accounts/{ad_account_id}/campaigns"),
        ("ad_groups", "/ad_accounts/{ad_account_id}/ad_groups"),
        ("ads", "/ad_accounts/{ad_account_id}/ads"),
        ("custom_audiences", "/ad_accounts/{ad_account_id}/custom_audiences"),
    ):
        item = list_item(path)
        properties = {column: json_schema(sub) for column, sub in props(item).items()}
        if name == "ad_accounts":
            properties["ad_account_id"] = col("string", "The ad account ID (the same as id).")
        else:
            properties.setdefault("ad_account_id", dict(ad_account))
        properties["account_id"] = dict(account_id)
        properties.update(extra_columns.get(name, {}))
        write(name, merge_existing(name, properties), ["id", "ad_account_id"])

    # Tables made from the entities' payloads.
    def derived(name: str, columns: dict, key: list[str]) -> None:
        properties = {"ad_account_id": dict(ad_account), "account_id": dict(account_id), **columns}
        write(name, properties, ["ad_account_id", *key])

    ad_group_id = col("string", "The ad group ID.")
    for name, column, what in (
        ("targeting_community", "community_id", "The community's name, as the ad group's targeting lists it."),
        ("targeting_geolocation", "geolocation_id", "The geolocation ID (e.g. US, CA-ON)."),
        ("targeting_interest", "interest_id", "The interest ID (e.g. software_v3)."),
        ("targeting_keyword", "keyword", "The keyword."),
        ("targeting_custom_audience", "custom_audience_id", "The custom audience ID."),
    ):
        derived(
            name,
            {
                "ad_group_id": dict(ad_group_id),
                column: col("string", what),
                "excluded": col("boolean", "True when it comes from the excluded_ list (targeted away)."),
            },
            ["ad_group_id", column, "excluded"],
        )
    index = col("integer", "The item's place in its list, from 1.")
    derived(
        "targeting_device",
        {
            "ad_group_id": dict(ad_group_id),
            "index": dict(index),
            "type": col("string", "The device type."),
            "os": col("string", "The operating system."),
            "min_version": col("string", "The lowest OS version targeted."),
            "max_version": col("string", "The highest OS version targeted."),
            "label_map": col("string", "The device's label map (JSON text)."),
        },
        ["ad_group_id", "index"],
    )
    derived(
        "schedule",
        {
            "ad_group_id": dict(ad_group_id),
            "index": dict(index),
            "start_day": col("integer", "The day the window starts (0 = Sunday ... 6 = Saturday)."),
            "start_hour": col("integer", "The hour the window starts."),
            "end_day": col("integer", "The day the window ends."),
            "end_hour": col("integer", "The hour the window ends."),
        },
        ["ad_group_id", "index"],
    )
    derived(
        "event_tracker",
        {
            "ad_id": col("string", "The ad ID."),
            "index": dict(index),
            "type": col("string", "The tracker type (CLICK or VIEW)."),
            "url": col("string", "The third-party tracking URL."),
        },
        ["ad_id", "index"],
    )
    audience = col("string", "The custom audience ID.")
    derived(
        "engagement_audience_campaign",
        {"custom_audience_id": dict(audience), "campaign_id": col("string", "A campaign the engagement audience is built from.")},
        ["custom_audience_id", "campaign_id"],
    )
    for name, what in (
        ("engagement_audience_tracking_type", "An engagement the audience counts (engagement_audience_config.tracking_types)."),
        ("pixel_audience_targeting", "A pixel event the audience is built from (pixel_audience_config.targetings)."),
    ):
        derived(name, {"custom_audience_id": dict(audience), "index": dict(index), "value": col("string", what)}, ["custom_audience_id", "index"])

    # Report streams: the requested fields, as Reddit documents the metrics.
    report_item = props(list_item("/ad_accounts/{ad_account_id}/reports", "post"))
    metrics = props(report_item["metrics"].get("items", report_item["metrics"]))

    def report_base(id_columns: list[str]) -> dict:
        return {
            "ad_account_id": dict(ad_account),
            "account_id": dict(account_id),
            **{column: json_schema(metrics[column]) for column in id_columns},
            "date": {
                "type": ["string", "null"],
                "format": "date",
                "description": "The day of the metrics, in the report's time zone (time_zone_id).",
            },
            "time_zone_id": {
                "type": ["string", "null"],
                "description": "The time zone the report's days are in: the ad account's own.",
            },
        }

    updated_at = {
        "type": ["string", "null"],
        "format": "date-time",
        "description": "When Reddit last updated these metrics (UTC).",
    }
    for name, (_breakdowns, id_columns) in fields.REPORT_LEVELS.items():
        properties = report_base(id_columns)
        for field in [*fields.REPORT_METRICS, *fields.LEGACY_APP_INSTALL_FIELDS]:
            column = field.lower()
            schema = json_schema(metrics.get(column, {"type": ["string", "null"]}))
            if column in fields.MICRO_COLUMNS:
                schema = {
                    "type": ["number", "null"],
                    "description": schema.get("description", "").replace(" (microcurrency)", "")
                    + " In the account's currency (Reddit's microcurrency divided by 1,000,000).",
                }
            properties[column] = schema
        properties["spend_micro"] = {
            "type": ["integer", "null"],
            "description": "The amount spent during this report period, in microcurrency as Reddit returns it (spend times 1,000,000).",
        }
        properties["metrics_updated_at"] = dict(updated_at)
        write(name, merge_existing(name, properties), ["ad_account_id", *id_columns, "date"])

    for name, (_breakdowns, id_columns, split) in fields.CONVERSIONS_LEVELS.items():
        properties = report_base(id_columns)
        properties["event_name"] = col(
            "string",
            "The conversion event: a standard one (purchase, lead, sign_up, page_visit, view_content, search, add_to_cart, add_to_wishlist, custom) or a custom event's own name.",
        )
        if split:
            properties["action_source"] = col("string", "Where the conversion happened: WEBSITE, APP, PHYSICAL_STORE or OTHER.")
        properties.update(
            {
                "clicks": col("integer", "Click-through conversions."),
                "views": col("integer", "View-through conversions."),
                "ecpa": col("number", "Effective cost per action, in the account's currency (Reddit's microcurrency divided by 1,000,000)."),
                "ecpa_micro": col("number", "Effective cost per action in microcurrency, as Reddit returns it."),
                "total_value": col("integer", "The conversions' total value, as Reddit returns it (hundredths of the currency)."),
                "total_items": col("integer", "The conversions' total items."),
                "avg_value": col("number", "The conversions' average value, as Reddit returns it."),
                "roas": col("number", "Return on ad spend (custom events only; ROAS has no action source, so it is on the WEBSITE row)."),
            }
        )
        for column in fields.ATTRIBUTION_WINDOW_COLUMNS:
            properties[column] = col(
                "integer",
                "Fivetran's column. Reddit's Ads API v3 reports conversions under the ad account's attribution window only: always null.",
            )
        properties["metrics_updated_at"] = dict(updated_at)
        keys = ["ad_account_id", *id_columns, "date", "event_name", *(["action_source"] if split else [])]
        write(name, properties, keys)

    # Reddit's targeting catalogs.
    for name, path, extra in (
        ("community", "/targeting/communities", {"daily_impressions": col("integer", "Fivetran's column." + never)}),
        ("geolocation", "/targeting/geolocations", {}),
        ("interest", "/targeting/interests", {}),
        ("time_zone", "/time_zones", {}),
    ):
        item = list_item(path)
        properties = {column: json_schema(sub) for column, sub in props(item).items()}
        properties.update(extra)
        write(name, properties, ["id"])

if __name__ == "__main__":
    main(sys.argv[1])
