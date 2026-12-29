"""REST client: the Reddit Ads API v3, one partition per ad account."""

from __future__ import annotations

import json
import typing as t
from urllib.parse import parse_qsl, urlsplit

import requests
from singer_sdk.authenticators import APIAuthenticatorBase
from singer_sdk.exceptions import FatalAPIError, RetriableAPIError
from singer_sdk.pagination import BaseAPIPaginator
from singer_sdk.streams import RESTStream

if t.TYPE_CHECKING:
    from singer_sdk.helpers.types import Context

DEFAULT_API_URL = "https://ads-api.reddit.com/api/v3"


class NextUrlPaginator(BaseAPIPaginator):
    """Follows `pagination.next_url`, which Reddit says to follow as given."""

    def __init__(self) -> None:
        super().__init__(None)

    def get_next(self, response: requests.Response) -> str | None:
        body = response.json()
        return ((body.get("pagination") or {}) if isinstance(body, dict) else {}).get("next_url") or None


class _NoAuth(APIAuthenticatorBase):
    """The bearer token is set by the stream (http_headers), from the tap's one token."""

    def __init__(self, stream: RESTStream) -> None:
        super().__init__(stream=stream)


class RedditAdsStream(RESTStream):
    """A stream read once per ad account (the partition's ad_account_id)."""

    records_jsonpath = "$.data[*]"
    state_partitioning_keys: t.ClassVar[list[str]] = ["ad_account_id"]
    extra_retry_statuses: t.ClassVar[list[int]] = [429]

    @property
    def url_base(self) -> str:
        return (self.config.get("api_url") or DEFAULT_API_URL).rstrip("/")

    @property
    def partitions(self) -> list[dict]:
        return [{"ad_account_id": account_id} for account_id in self._tap.ad_account_ids]

    @property
    def authenticator(self) -> _NoAuth:
        return _NoAuth(self)

    @property
    def http_headers(self) -> dict:
        return {
            "Authorization": f"Bearer {self._tap.token.get()}",
            "User-Agent": self.config["user_agent"],
            "Accept": "application/json",
        }

    def get_new_paginator(self) -> NextUrlPaginator:
        return NextUrlPaginator()

    def get_url_params(self, context: Context | None, next_page_token: str | None) -> dict[str, t.Any]:
        if next_page_token:
            parts = urlsplit(next_page_token)
            if parts.scheme != "https" or parts.netloc != urlsplit(self.url_base).netloc:
                raise FatalAPIError(f"Reddit returned a next page on another host: {parts.netloc}")
            return dict(parse_qsl(parts.query))
        return {"page.size": int(self.config.get("page_size") or 1000)}

    def _request(self, prepared_request: requests.PreparedRequest, context: Context | None) -> requests.Response:
        response = self.requests_session.send(prepared_request, timeout=self.timeout)
        if response.status_code == 401:
            # The access token expired mid-run: mint another and send the request once more.
            self._tap.token.invalidate()
            prepared_request.headers["Authorization"] = f"Bearer {self._tap.token.get()}"
            response = self.requests_session.send(prepared_request, timeout=self.timeout)
        self.validate_response(response)
        return response

    def backoff_max_tries(self) -> int:
        return 8

    def backoff_wait_generator(self) -> t.Generator[float, None, None]:
        # Reddit's limits are per minute (reports: 60 a minute): waits of 4s up to a minute.
        def waits() -> t.Generator[float | None, None, None]:
            yield  # backoff primes the generator with send(None)
            wait = 4.0
            while True:
                yield wait
                wait = min(60.0, wait * 2)

        return waits()

    def response_error_message(self, response: requests.Response) -> str:
        detail = response.text[:500].replace("\n", " ")
        return f"{response.status_code} {response.reason} for {urlsplit(response.url).path}: {detail}"

    def validate_response(self, response: requests.Response) -> None:
        if response.status_code == 429 or response.status_code >= 500:
            raise RetriableAPIError(self.response_error_message(response), response)
        if response.status_code >= 400:
            raise FatalAPIError(self.response_error_message(response))

    def post_process(self, row: dict, context: Context | None = None) -> dict | None:
        row = dict(row)
        if context:
            row.setdefault("ad_account_id", context["ad_account_id"])
            if not row.get("ad_account_id"):
                row["ad_account_id"] = context["ad_account_id"]
        properties = self.schema["properties"]
        if "account_id" in properties and row.get("ad_account_id"):
            # Fivetran's name for the ad account column, next to ours.
            row["account_id"] = row["ad_account_id"]
        for name, value in list(row.items()):
            schema = properties.get(name)
            if schema is None:
                continue
            types = schema.get("type") or []
            if isinstance(value, (dict, list)) and "string" in types:
                row[name] = json.dumps(value, sort_keys=True, separators=(",", ":"))
        return row
