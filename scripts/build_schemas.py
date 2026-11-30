"""Build tap_redditads/schemas/*.json from Reddit's Ads API v3 OpenAPI document.

    curl -s https://ads-api.reddit.com/api/v3/openapi.json -o /tmp/reddit-openapi.json
    python scripts/build_schemas.py /tmp/reddit-openapi.json

Entity streams get every property Reddit documents for the list response. Objects and arrays of
objects are typed as strings: the tap writes them as JSON text. Report streams get exactly the
fields the tap requests (tap_redditads.fields), plus the columns the tap adds.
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
            items = res(node.get("items", {}))
            item_kinds = kinds(items) - {"null"}
            if item_kinds and item_kinds <= {"string"}:
                out = {"type": ["array", "null"], "items": {"type": ["string"]}}
            else:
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

    account_column = {
        "ad_account_id": {"type": ["string", "null"], "description": "The ad account ID."},
    }

    # Entity streams.
    for name, path in (
        ("ad_accounts", "/ad_accounts/{ad_account_id}"),
        ("campaigns", "/ad_accounts/{ad_account_id}/campaigns"),
        ("ad_groups", "/ad_accounts/{ad_account_id}/ad_groups"),
        ("ads", "/ad_accounts/{ad_account_id}/ads"),
    ):
        item = list_item(path)
        properties = {column: json_schema(sub) for column, sub in props(item).items()}
        if name == "ad_accounts":
            properties["ad_account_id"] = {
                "type": ["string", "null"],
                "description": "The ad account ID (the same as id).",
            }
        else:
            properties.setdefault("ad_account_id", dict(account_column["ad_account_id"]))
        write(name, properties, ["id", "ad_account_id"])

    # Report streams: the requested fields, as Reddit documents the metrics.
    report_item = props(list_item("/ad_accounts/{ad_account_id}/reports", "post"))
    metrics = props(report_item["metrics"].get("items", report_item["metrics"]))
    for name, (breakdown, id_column) in fields.REPORT_LEVELS.items():
        properties: dict = {
            "ad_account_id": dict(account_column["ad_account_id"]),
            id_column: json_schema(metrics[id_column]),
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
        for field in fields.REPORT_METRICS:
            column = field.lower()
            schema = json_schema(metrics[column])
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
        properties["metrics_updated_at"] = {
            "type": ["string", "null"],
            "format": "date-time",
            "description": "When Reddit last updated these metrics (UTC).",
        }
        write(name, properties, ["ad_account_id", id_column, "date"])


if __name__ == "__main__":
    main(sys.argv[1])
