"""Polite async HTTP client: per-host pacing, conditional requests, Retry-After handling.

Every request to a host waits for that host's minimum interval, so many boards on one
platform (e.g. 100 Greenhouse companies) never burst. Hosts under one host_min_interval entry share
one queue: every *.myworkdayjobs.com tenant is paced as one site. A 429/503 pushes the host's next
allowed time out by Retry-After (the rest of its group by at most GROUP_PAUSE) and raises
RateLimited; the scheduler backs the board off.
"""
from __future__ import annotations

import asyncio
import email.utils
import time
from collections import Counter, defaultdict
from typing import Any

import httpx

from . import __version__


GROUP_PAUSE = 60.0   # seconds a 429 from one host holds back the other hosts in its group


class RateLimited(Exception):
    pass


def rate_limit_error(text: str | None) -> bool:
    """True for a board error recorded from RateLimited (the scheduler stores 'Type: message')."""
    return (text or "").startswith(RateLimited.__name__ + ":")


def posting_gone(e: Exception) -> bool:
    """True when fetching a posting failed because the employer took it down: 404 or 410, or Workday's
    403 "S22" (permission denied), which Workday returns for an unposted job on some tenants."""
    if not isinstance(e, httpx.HTTPStatusError):
        return False
    code = e.response.status_code
    if code in (404, 410):
        return True
    return code == 403 and "myworkdayjobs.com" in e.request.url.host and '"S22"' in e.response.text


class HttpClient:
    def __init__(
        self,
        contact_email: str = "",
        host_min_interval: dict[str, float] | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ):
        contact = f"; {contact_email}" if contact_email else ""
        self.user_agent = f"jobalerts/{__version__} (personal job alert script{contact})"
        self._client = httpx.AsyncClient(
            timeout=httpx.Timeout(45.0, connect=10.0),  # some boards are multi-MB (Lever includes descriptions)
            headers={"User-Agent": self.user_agent, "Accept": "application/json"},
            follow_redirects=True,
            transport=transport,
        )
        intervals = dict(host_min_interval or {})
        self._default_interval = intervals.pop("default", 1.0)
        self._intervals = intervals
        self._next_ok: dict[str, float] = {}
        self._locks: dict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
        self._validators: dict[str, tuple[str | None, str | None, Any]] = {}
        self.stats: dict[str, Counter] = defaultdict(Counter)

    async def aclose(self) -> None:
        await self._client.aclose()

    def _entry(self, host: str) -> str:
        """The longest configured suffix covering the host ('myworkdayjobs.com' covers every Workday
        tenant), or "" for hosts that use the default."""
        best = ""
        for suffix in self._intervals:
            if (host == suffix or host.endswith("." + suffix)) and len(suffix) > len(best):
                best = suffix
        return best

    def min_interval(self, host: str) -> float:
        entry = self._entry(host)
        return self._intervals[entry] if entry else self._default_interval

    def slot(self, host: str) -> str:
        """The queue a host's requests wait in: its configured entry, or the host itself."""
        return self._entry(host) or host

    async def _wait_turn(self, host: str) -> None:
        slot = self.slot(host)
        if slot != host and (wait := self._next_ok.get(host, 0.0) - time.monotonic()) > 0:
            await asyncio.sleep(wait)   # this host's own back-off, without holding up the group
        async with self._locks[slot]:
            wait = self._next_ok.get(slot, 0.0) - time.monotonic()
            if wait > 0:
                await asyncio.sleep(wait)
            self._next_ok[slot] = time.monotonic() + self.min_interval(host)

    def _back_off_host(self, host: str, response: httpx.Response) -> float:
        delay = _retry_after_seconds(response.headers.get("Retry-After")) or 120.0
        delay = min(delay, 3600.0)
        now = time.monotonic()
        self._next_ok[host] = max(self._next_ok.get(host, 0.0), now + delay)
        if (slot := self.slot(host)) != host:
            self._next_ok[slot] = max(self._next_ok.get(slot, 0.0), now + min(delay, GROUP_PAUSE))
        return delay

    async def _send(self, method: str, url: str, **kwargs) -> httpx.Response:
        host = httpx.URL(url).host
        await self._wait_turn(host)
        self.stats[host]["requests"] += 1
        try:
            response = await self._client.request(method, url, **kwargs)
        except httpx.HTTPError:
            self.stats[host]["errors"] += 1
            raise
        if response.status_code in (429, 503):
            self.stats[host]["rate_limited"] += 1
            delay = self._back_off_host(host, response)
            raise RateLimited(f"{host} returned {response.status_code}; backing off {delay:.0f}s")
        if response.status_code >= 400 and response.status_code != 404:
            self.stats[host]["errors"] += 1
        return response

    async def get_json(
        self, url: str, *, params: dict | None = None, headers: dict | None = None,
        conditional: bool = True, allow_404: bool = False,
    ) -> Any:
        """GET JSON. With conditional=True, replays ETag/Last-Modified and serves 304s from memory."""
        cache_key = str(httpx.URL(url, params=params)) if conditional else ""
        hdrs = dict(headers or {})
        cached = self._validators.get(cache_key) if conditional else None
        if cached:
            etag, last_modified, _ = cached
            if etag:
                hdrs["If-None-Match"] = etag
            if last_modified:
                hdrs["If-Modified-Since"] = last_modified
        response = await self._send("GET", url, params=params, headers=hdrs)
        if response.status_code == 304 and cached:
            self.stats[response.url.host]["not_modified"] += 1
            return cached[2]
        if allow_404 and response.status_code == 404:
            return None
        response.raise_for_status()
        data = response.json()
        etag, last_modified = response.headers.get("ETag"), response.headers.get("Last-Modified")
        if conditional and (etag or last_modified):
            self._validators[cache_key] = (etag, last_modified, data)
        return data

    async def post_json(self, url: str, payload: dict, *, headers: dict | None = None,
                        allow_404: bool = False) -> Any:
        response = await self._send("POST", url, json=payload, headers=headers)
        if allow_404 and response.status_code == 404:
            return None
        response.raise_for_status()
        return response.json()

    async def get_text(self, url: str) -> str:
        response = await self._send("GET", url, headers={"Accept": "text/html,*/*"})
        response.raise_for_status()
        return response.text

    def drain_stats(self) -> dict[str, Counter]:
        out, self.stats = self.stats, defaultdict(Counter)
        return out


def _retry_after_seconds(value: str | None) -> float | None:
    if not value:
        return None
    try:
        return max(0.0, float(value))
    except ValueError:
        pass
    try:
        when = email.utils.parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    return max(0.0, when.timestamp() - time.time())
