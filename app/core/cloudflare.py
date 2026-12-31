"""D1 writes through the Cloudflare API (each one read back) and /go/ link checks.

All statements are idempotent, so a bounded retry is safe.
"""
from __future__ import annotations

import asyncio
import re
from collections.abc import Awaitable, Callable
from typing import Any

CODE = re.compile(r"[0-9A-Za-z]{12}")
PAYLOAD = re.compile(r"[A-Za-z0-9_=-]{1,64}")
USERNAME = re.compile(r"[A-Za-z][A-Za-z0-9_]{3,31}")
HOST = re.compile(r"([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}")
ATTEMPTS = 3
TIMEOUT_S = 30


class CloudflareError(Exception):
    pass


class CloudflareAuthError(CloudflareError):
    """Wrong or under-scoped API token. Retrying will not help."""


def _check(pattern: re.Pattern, value: str, name: str) -> str:
    if not pattern.fullmatch(value):
        raise ValueError(f"invalid {name}")
    return value


def link_url(permalink_on: bool, domain: str, code: str, username: str, payload: str) -> str:
    """The URL to put on a button, for new posts and copies."""
    if permalink_on:
        return f"https://{_check(HOST, domain, 'domain')}/go/{_check(CODE, code, 'code')}"
    return (f"https://t.me/{_check(USERNAME, username, 'username')}"
            f"?start={_check(PAYLOAD, payload, 'payload')}")


class D1:
    def __init__(self, session: Any, account_id: str, database_id: str, api_token: str,
                 sleep: Callable[[float], Awaitable[None]] = asyncio.sleep) -> None:
        self._session, self._sleep = session, sleep
        self._url = (f"https://api.cloudflare.com/client/v4/accounts/{account_id}"
                     f"/d1/database/{database_id}/query")
        self._headers = {"Authorization": f"Bearer {api_token}"}

    def __repr__(self) -> str:
        return "D1(<token hidden>)"

    async def query(self, sql: str, *params: object) -> list[dict]:
        body = {"sql": sql, "params": [str(p) for p in params]}
        for attempt in range(1, ATTEMPTS + 1):
            retry_after = 2.0 ** attempt
            try:
                async with asyncio.timeout(TIMEOUT_S):
                    async with self._session.post(self._url, json=body,
                                                  headers=self._headers) as response:
                        status = response.status
                        header = response.headers.get("Retry-After", "")
                        data = await response.json(content_type=None)
            except Exception as exc:  # do not echo exc: it may carry request headers
                problem = type(exc).__name__
            else:
                if status in (401, 403):
                    raise CloudflareAuthError(f"D1 refused the API token (HTTP {status})")
                data = data if isinstance(data, dict) else {}
                if status == 200 and data.get("success"):
                    return data["result"][0].get("results", [])
                messages = "; ".join(str(e.get("message")) for e in data.get("errors", []))
                problem = f"HTTP {status} {messages}".strip()
                if status != 429 and status < 500:
                    raise CloudflareError(f"D1 query failed: {problem}")
                if header.isdigit():
                    retry_after = min(60.0, float(header))
            if attempt < ATTEMPTS:
                await self._sleep(retry_after)
        raise CloudflareError(f"D1 unreachable after {ATTEMPTS} attempts: {problem}")

    # ---- links ----
    async def get_link(self, code: str) -> dict | None:
        rows = await self.query("SELECT code, payload, generation FROM links WHERE code = ?",
                                _check(CODE, code, "code"))
        return rows[0] if rows else None

    async def put_link(self, code: str, payload: str, generation: int) -> None:
        """A writer with an older generation can never overwrite a newer row."""
        _check(PAYLOAD, payload, "payload")
        await self.query(
            "INSERT INTO links (code, payload, generation) VALUES (?, ?, ?) "
            "ON CONFLICT(code) DO UPDATE SET payload = excluded.payload, "
            "generation = excluded.generation WHERE excluded.generation >= links.generation",
            _check(CODE, code, "code"), payload, generation)
        row = await self.get_link(code)
        if not row or (row["payload"], int(row["generation"])) != (payload, generation):
            raise CloudflareError(f"link {code} did not read back as written")

    async def delete_link(self, code: str) -> None:
        await self.query("DELETE FROM links WHERE code = ?", _check(CODE, code, "code"))
        if await self.get_link(code):
            raise CloudflareError(f"link {code} is still present")

    async def count_links(self) -> int:
        return int((await self.query("SELECT COUNT(*) AS n FROM links"))[0]["n"])

    # ---- active bot ----
    async def get_active(self) -> dict | None:
        rows = await self.query("SELECT username, generation FROM active WHERE id = 1")
        return rows[0] if rows else None

    async def set_active(self, username: str, generation: int) -> None:
        await self.query(
            "INSERT INTO active (id, username, generation) VALUES (1, ?, ?) "
            "ON CONFLICT(id) DO UPDATE SET username = excluded.username, "
            "generation = excluded.generation "
            "WHERE excluded.generation >= active.generation",
            _check(USERNAME, username, "username"), generation)
        row = await self.get_active()
        if not row or (row["username"], int(row["generation"])) != (username, generation):
            raise CloudflareError("active bot did not read back as written")


async def domain_healthy(session: Any, domain: str) -> bool:
    """Contract with worker.js: GET /health returns 200 and a body starting with 'ok'."""
    _check(HOST, domain, "domain")
    try:
        async with asyncio.timeout(TIMEOUT_S):
            async with session.get(f"https://{domain}/health",
                                   allow_redirects=False) as response:
                return response.status == 200 and (await response.text()).startswith("ok")
    except Exception:
        return False


async def check_redirect(session: Any, domain: str, code: str, username: str,
                         payload: str) -> tuple[bool, str]:
    url = link_url(True, domain, code, username, payload)
    expected = link_url(False, domain, code, username, payload)
    try:
        async with asyncio.timeout(TIMEOUT_S):
            async with session.get(url, allow_redirects=False) as response:
                status, location = response.status, response.headers.get("Location")
    except Exception as exc:
        return False, f"unreachable ({type(exc).__name__})"
    if status == 302 and location == expected:
        return True, "ok"
    meaning = {302: "redirects to the wrong target", 503: "still being restored",
               404: "code not found"}
    return False, f"HTTP {status}: {meaning.get(status, 'unexpected response')}"
