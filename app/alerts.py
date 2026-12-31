"""Alerts, sent by the control bot so they arrive even when the userbot is down.

Ongoing problems (conditions) are reported once, then once more on recovery.
One-off events written by other processes are grouped. Nothing is marked as
reported until the message has actually been sent.
"""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta
from typing import Any

from app.config import STORAGE_BOT_FAIL_LIMIT, Config
from app.core import cloudflare as cf
from app.core.limits import sleep_or_stop
from app.models.db import Database
from app.userbot import now

log = logging.getLogger("alerts")
INTERVAL_S = 60
STARTUP_GRACE_S = 120  # let the other processes come up before judging them
LINK_CHECK_EVERY = timedelta(minutes=15)


class Alerts:
    def __init__(self, cfg: Config, db: Database, http: Any,
                 send: Callable[[str], Awaitable[None]]) -> None:
        self.cfg, self.db, self.http, self.send = cfg, db, http, send
        self._link_checked: datetime | None = None
        self._link_problem = ""

    # Each check returns (name, problem text or "" when healthy).
    async def heartbeat(self, moment: datetime) -> tuple[str, str]:
        if await self.db.get_setting("userbot_logged_out", False):
            return "userbot", "Userbot is logged out. Log in from the menu or run app.login."
        beat = await self.db.get_setting("userbot_heartbeat")
        limit = max(120, 3 * self.cfg.heartbeat_s)
        if not beat or (moment - beat).total_seconds() > limit:
            return "userbot", "Userbot heartbeat lost: the process may be down."
        return "userbot", ""

    async def storage_bot(self, moment: datetime) -> tuple[str, str]:
        doc = await self.db.meta.find_one({"_id": "storage_bot_failures"})
        if doc and doc["value"] >= STORAGE_BOT_FAIL_LIMIT:
            return "storage_bot", ("Storage bot failed repeatedly (down or banned?). "
                                   "Link work is stopped; send /resume bot after checking.")
        return "storage_bot", ""

    async def publisher(self, moment: datetime) -> tuple[str, str]:
        reason = await self.db.get_setting("publisher_blocked")
        return "publisher", f"Publishing is blocked: {reason}" if reason else ""

    async def stock(self, moment: datetime) -> tuple[str, str]:
        targets = [t for t in await self.db.active_targets() if t.get("slots")]
        daily = {t["target_id"]: sum(s["count"] for s in t["slots"]) for t in targets}
        if not daily:
            return "stock", ""
        if (await self.db.get_setting("features", {})).get("unique_distribution", True):
            days = await self.db.stock(unique=True) / sum(daily.values())
        else:  # every target has its own stock; report the shortest
            days = min([await self.db.stock(False, tid) / count
                        for tid, count in daily.items()])
        if days < self.cfg.stock_alert_days:
            return "stock", f"Stock is low: about {days:.1f} day(s) of posts left."
        return "stock", ""

    async def permanent_link(self, moment: datetime) -> tuple[str, str]:
        if self._link_checked and moment - self._link_checked < LINK_CHECK_EVERY:
            return "go_link", self._link_problem
        active = await self.db.get_setting("active_bot")
        domain = await self.db.get_setting("domain", self.cfg.public_domain)
        problem = ""
        if active and await self.db.get_setting("permalink", True):
            batch = await self.db.batches.find_one(
                {"state": "published", "taken_down": False,
                 "bot_generation": active["generation"]})
            if batch:
                ok, detail = await cf.check_redirect(self.http, domain, batch["code"],
                                                     active["username"], batch["start_payload"])
                problem = "" if ok else f"/go/ check failed on {domain}: {detail}"
            elif not await cf.domain_healthy(self.http, domain):
                problem = f"{domain}/health is not answering."
        self._link_checked, self._link_problem = moment, problem
        return "go_link", problem

    async def conditions(self, moment: datetime) -> None:
        for check in (self.heartbeat, self.storage_bot, self.publisher, self.stock,
                      self.permanent_link):
            try:
                name, problem = await check(moment)
                key = {"_id": f"condition:{name}"}
                state = await self.db.meta.find_one(key)
                was_active = bool(state and state.get("active"))
                if problem and not was_active:
                    await self.send("⚠️ " + problem)
                elif not problem and was_active:
                    await self.send(f"✅ Recovered: {name.replace('_', ' ')}")
                else:
                    continue
                await self.db.meta.update_one(key, {"$set": {"active": bool(problem)}},
                                              upsert=True)
            except Exception as exc:  # one broken check must not silence the others
                log.error("alert check %s failed: %s", check.__name__, type(exc).__name__)

    async def events(self) -> None:
        docs = await self.db.meta.find(
            {"kind": {"$in": ["slot", "backup", "post", "dbbackup"]}}
        ).sort("at", 1).limit(100).to_list()
        groups: dict[str, list] = {}
        for doc in docs:
            groups.setdefault(doc["text"], []).append(doc["_id"])
        for text, ids in groups.items():
            await self.send(f"⚠️ {text}" + (f" (x{len(ids)})" if len(ids) > 1 else ""))
            for alert_id in ids:
                await self.db.meta.update_one({"_id": alert_id}, {"$set": {"kind": "sent"}})

    async def cycle(self, moment: datetime) -> None:
        await self.conditions(moment)
        await self.events()

    async def run(self, stop: asyncio.Event) -> None:
        if await sleep_or_stop(STARTUP_GRACE_S, stop):
            return
        while not stop.is_set():
            try:
                await self.cycle(now())
            except Exception as exc:
                log.error("alert cycle failed: %s", type(exc).__name__)
            await sleep_or_stop(INTERVAL_S, stop)
