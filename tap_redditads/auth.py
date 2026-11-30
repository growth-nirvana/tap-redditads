"""Reddit OAuth: an access token minted from the refresh token, shared by every stream."""

from __future__ import annotations

import logging
import threading
import time

import requests

TOKEN_URL = "https://www.reddit.com/api/v1/access_token"

logger = logging.getLogger("tap-redditads")


class RefreshTokenRefused(RuntimeError):
    """Reddit refused the refresh token (invalid_grant): the sign-in has to be made again."""


class RedditToken:
    """One access token for the run, renewed a minute before it expires (Reddit's last an hour).

    Reddit doesn't rotate a permanent refresh token; if an answer ever carries a different one
    it is only logged, the run keeps the one it was given."""

    def __init__(self, client_id: str, client_secret: str, refresh_token: str, user_agent: str) -> None:
        self._client_id = client_id
        self._client_secret = client_secret
        self._refresh_token = refresh_token
        self._user_agent = user_agent
        self._access_token: str | None = None
        self._expires_at = 0.0
        self._lock = threading.Lock()

    def get(self) -> str:
        with self._lock:
            if self._access_token is None or time.monotonic() >= self._expires_at - 60:
                self._mint()
            assert self._access_token is not None
            return self._access_token

    def invalidate(self) -> None:
        with self._lock:
            self._access_token = None

    def _mint(self) -> None:
        last: Exception | None = None
        for attempt in range(5):
            try:
                response = requests.post(
                    TOKEN_URL,
                    auth=(self._client_id, self._client_secret),
                    data={"grant_type": "refresh_token", "refresh_token": self._refresh_token},
                    headers={"User-Agent": self._user_agent},
                    timeout=60,
                )
            except requests.RequestException as exc:
                last = exc
            else:
                body = _json(response)
                if response.status_code == 200 and body.get("access_token"):
                    self._access_token = body["access_token"]
                    self._expires_at = time.monotonic() + int(body.get("expires_in") or 3600)
                    rotated = body.get("refresh_token")
                    if rotated and rotated != self._refresh_token:
                        logger.warning("Reddit answered the token refresh with a different refresh token; the run keeps the one it was given.")
                    return
                error = body.get("error") or response.status_code
                if error == "invalid_grant" or response.status_code in (400, 401):
                    raise RefreshTokenRefused(
                        f"Reddit refused the refresh token (HTTP {response.status_code}, error {error}): invalid_grant. Sign in to Reddit again."
                    )
                last = RuntimeError(f"Reddit token refresh failed: HTTP {response.status_code}, error {error}")
                if response.status_code not in (429, 500, 502, 503, 504):
                    raise last
            time.sleep(min(60, 5 * 2**attempt))
        raise RuntimeError(f"Reddit token refresh kept failing: {last}")


def _json(response: requests.Response) -> dict:
    try:
        body = response.json()
    except ValueError:
        return {}
    return body if isinstance(body, dict) else {}
