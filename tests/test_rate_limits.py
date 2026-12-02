"""Rate limits stay rare and quiet: every Workday tenant is paced as one site (Workday throttles per
client across tenants), and a 429 is never pushed. Regression tests for a run where 41 Workday boards
returned 429 for days and each one sent a "Job board failing" push."""
import asyncio
import json
import time
from datetime import timedelta

import httpx
import pytest

from jobalerts import runstate
from jobalerts.config import Company, Config, load_config
from jobalerts.http import HttpClient
from jobalerts.notify import Notifier
from jobalerts.scheduler import Runner
from jobalerts.store import Store

from conftest import REPO, run

TENANTS = [("amat", "wd1"), ("nvidia", "wd5"), ("philips", "wd3"), ("varex", "wd103"),
           ("kla", "wd1"), ("hpe", "wd5"), ("airbus", "wd3"), ("intel", "wd1")]
SCALE = 0.01   # the shipped intervals, 100x faster, so the test takes under a second


def shipped_configs():
    return [Config(), load_config(REPO / "config" / "config.yaml")]


@pytest.mark.parametrize("cfg", shipped_configs(), ids=["defaults", "config.yaml"])
def test_shipped_config_paces_every_workday_tenant_as_one_site(cfg):
    http = HttpClient(host_min_interval=cfg.polling.host_min_interval)
    slots = {http.slot(f"{tenant}.{dc}.myworkdayjobs.com") for tenant, dc in TENANTS}
    assert len(slots) == 1, f"Workday tenants paced separately: {slots}"
    assert http.min_interval("amat.wd1.myworkdayjobs.com") >= 3.0
    run(http.aclose())


class Workday:
    """A fake Workday: one client may send a request every `gap` seconds across all tenants;
    faster gets 429. Or `always_429` for a platform that throttles everything."""

    def __init__(self, gap: float, always_429: bool = False):
        self.gap, self.always_429 = gap, always_429
        self.last = None
        self.served, self.throttled = 0, 0

    def __call__(self, request: httpx.Request) -> httpx.Response:
        now = time.monotonic()
        too_soon = self.last is not None and now - self.last < self.gap
        self.last = now
        if self.always_429 or too_soon:
            self.throttled += 1
            return httpx.Response(429)
        self.served += 1
        return httpx.Response(200, json={"total": 0, "jobPostings": []})


def env(tmp_path, server: Workday):
    """A runner watching every tenant in TENANTS, with the shipped polling settings scaled by SCALE."""
    base = Config()
    intervals = {host: value * SCALE for host, value in base.polling.host_min_interval.items()}
    cfg = Config(database=str(tmp_path / "jobs.db"), pay={"enabled": False},
                 polling={**base.polling.model_dump(), "host_min_interval": intervals})
    cfg.companies = [Company.model_validate({"name": tenant.upper(), "ats": "workday", "tier": "priority",
                                             "url": f"https://{tenant}.{dc}.myworkdayjobs.com/External"})
                     for tenant, dc in TENANTS]
    http = HttpClient(host_min_interval=intervals, transport=httpx.MockTransport(server))
    store = Store(cfg.database)
    notifier = Notifier(cfg.notify, dry_run=True)
    return Runner(cfg, store, http, notifier), store, notifier


def test_a_catch_up_over_many_workday_boards_doesnt_trip_the_rate_limit(tmp_path):
    workday_gap = Config().polling.host_min_interval["myworkdayjobs.com"] * SCALE
    server = Workday(gap=workday_gap * 0.8)
    runner, store, _ = env(tmp_path, server)
    run(runner.catch_up(runstate.now() - timedelta(hours=8)))   # every board at once, as after a wake
    assert server.throttled == 0 and server.served == len(TENANTS)
    assert not [b["key"] for b in store.boards() if b["failures"]]
    run(runner.http.aclose())
    store.close()


def test_workday_throttling_everything_sends_no_push(tmp_path, monkeypatch):
    server = Workday(gap=0, always_429=True)
    runner, store, notifier = env(tmp_path, server)
    threshold = runner.cfg.polling.failure_alert_threshold
    real_sleep = asyncio.sleep

    def past_threshold():
        boards = store.boards()
        return len(boards) == len(TENANTS) and all(b["failures"] > threshold for b in boards)

    async def no_wait(seconds):   # back-offs and pacing pass at once; stop once past the alert threshold
        if past_threshold():
            raise asyncio.CancelledError
        await real_sleep(0)
    monkeypatch.setattr(asyncio, "sleep", no_wait)

    async def loops():
        await asyncio.gather(*(runner._board_loop(b) for b in runner.active_boards()))
    with pytest.raises(asyncio.CancelledError):
        run(loops())
    monkeypatch.setattr(asyncio, "sleep", real_sleep)
    assert past_threshold() and server.served == 0
    assert notifier.sent == []
    message = run(runner.send_digest(mark=False))
    assert f"Rate-limited boards: {len(TENANTS)}, backing off." in message and "Failing boards" not in message
    assert [s["title"] for s in notifier.sent] == ["Job digest: 0 to review"]
    run(runner.http.aclose())
    store.close()


def test_boards_alerted_for_a_rate_limit_dont_announce_recovery(tmp_path):
    store = Store(str(tmp_path / "jobs.db"))
    store.mark_board_failed("workday:nxp/careers", "RateLimited: nxp.wd3.myworkdayjobs.com returned 429")
    store.mark_board_failed("greenhouse:acme", "HTTPStatusError: 500")
    store.set_meta(runstate.FAILURE_ALERTED, json.dumps(["greenhouse:acme", "workday:nxp/careers"]))
    cfg = Config(database=str(tmp_path / "jobs.db"))
    runner = Runner(cfg, store, HttpClient(), Notifier(cfg.notify, dry_run=True))
    assert runner._failure_alerted == {"greenhouse:acme"}
    store.close()
