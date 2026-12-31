"""Scheduled distribution from the DB channel to targets, using the clone's token.

A slot's progress lives in MongoDB and each tick sends at most one post per run, so
targets are served side by side and a restart continues instead of repeating.
"""
from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import signal
import socket
import uuid
from datetime import datetime, timedelta
from typing import Any

from pymongo.errors import DuplicateKeyError

from app.adapter import urls_in
from app.config import SLOT_GRACE_MIN, Config, load_config
from app.core.limits import RateLimiter, post_gap, sleep_or_stop
from app.core.telegram import (Ambiguous, BotDead, FloodWaitError, NotSent, Rejected,
                               message_utc)
from app.models.db import Database
from app.publisher import HISTORY, Publisher
from app.userbot import now

log = logging.getLogger("forwarder")
GRACE = timedelta(minutes=SLOT_GRACE_MIN)
RETRY_S = 60
MAX_SLEEP_S = 30


async def add_alert(db: Database, kind: str, text: str) -> None:
    """Stored until alerts.py delivers it."""
    await db.meta.insert_one({"_id": f"alert:{uuid.uuid4().hex}", "kind": kind,
                              "text": text, "at": now()})


class Forwarder:
    def __init__(self, cfg: Config, db: Database, limiter: RateLimiter,
                 publisher: Publisher) -> None:
        self.cfg, self.db, self.limiter, self.publisher = cfg, db, limiter, publisher

    async def _enabled(self) -> bool:
        if await self.db.get_setting("stop_all", False):
            return False
        return (await self.db.get_setting("features", {})).get("distribution", True)

    async def recover(self) -> None:
        """At startup: a send that was in flight has an unknown outcome."""
        await self.db.deliveries.update_many({"status": "sending"},
                                             {"$set": {"status": "needs_review"}})
        await self.db.repair_dispatch()

    async def open_slots(self, moment: datetime) -> None:
        local = moment.astimezone(self.cfg.tz)
        for target in await self.db.active_targets():
            for slot in target.get("slots", []):
                hour, minute = map(int, slot["time"].split(":"))
                today = local.replace(hour=hour, minute=minute, second=0, microsecond=0)
                for start in (today - timedelta(days=1), today):
                    late = moment - start
                    # Yesterday matters only for a slot just before midnight.
                    if late < timedelta(0) or (start != today and late > GRACE):
                        continue
                    await self._open(target["target_id"], start, slot, late > GRACE, moment)

    async def _open(self, target_id: int, start: datetime, slot: dict, missed: bool,
                    moment: datetime) -> None:
        try:
            await self.db.slot_runs.insert_one({
                "target_id": target_id, "date": start.date().isoformat(), "slot": slot["time"],
                "total": slot["count"], "done": 0, "status": "skipped" if missed else "running",
                "next_at": moment, "updated_at": moment})
        except DuplicateKeyError:
            return
        if missed:
            await add_alert(self.db, "slot", f"Slot {slot['time']} for {target_id} skipped: "
                                             f"more than {SLOT_GRACE_MIN} minutes late")

    async def _update(self, run: dict, **fields: Any) -> None:
        key = {k: run[k] for k in ("target_id", "date", "slot")}
        await self.db.slot_runs.update_one(key, {"$set": fields})

    async def _finish(self, run: dict, problem: str = "") -> None:
        await self._update(run, status="finished")
        if problem:
            await add_alert(self.db, "slot",
                            f"Slot {run['slot']} for {run['target_id']}: {problem}. "
                            f"Sent {run['done']} of {run['total']}")

    async def send_next(self, run: dict, moment: datetime) -> None:
        target_id = run["target_id"]
        if moment - run["updated_at"] > GRACE:
            return await self._finish(run, "interrupted too long")
        target = await self.db.targets.find_one({"target_id": target_id})
        if not target or not target.get("active"):
            return await self._finish(run)
        active = await self.db.get_setting("active_bot")
        if not active:
            return
        permit = await self.limiter.try_send(target_id, moment)
        if not permit.ok:
            if permit.reason == "daily_cap":
                return await self._finish(run, "daily cap reached")
            return await self._update(run, next_at=moment + timedelta(seconds=permit.wait_s),
                                      updated_at=moment)
        unique = (await self.db.get_setting("features", {})).get("unique_distribution", True)
        reserved = await self.db.deliveries_with_status(target_id, "reserved")
        if reserved:
            code = reserved[0]["code"]
        else:
            batch = await self.db.assign_post(target_id, unique)
            if not batch:
                return await self._finish(run, "not enough new posts")
            code = batch["code"]
        batch = await self.db.get_batch(code)
        if not await self.db.get_setting("permalink", True) \
                and batch["bot_generation"] < active["generation"]:
            # A direct link would be wrong until the rebuild reaches this post.
            return await self._update(run, next_at=moment + timedelta(seconds=RETRY_S),
                                      updated_at=moment)
        mode = target.get("notify", "all")
        last = (run["done"] == run["total"] - 1
                or await self.limiter.remaining_today(target_id, moment) == 1
                or (len(reserved) <= 1 and not await self.db.stock(unique, target_id)))
        silent = mode == "none" or (mode == "first_last" and run["done"] > 0 and not last)
        await self._copy(run, batch, active, silent, moment)

    async def _copy(self, run: dict, batch: dict, active: dict, silent: bool,
                    moment: datetime) -> None:
        target_id, code = run["target_id"], batch["code"]
        api = self.publisher._bot_api(
            self.publisher.http, self.publisher._open(self.cfg.token_key, active["token"]))
        keyboard = await self.publisher.keyboard(batch, active["username"])
        await self.db.deliveries.update_one({"code": code, "target_id": target_id},
                                            {"$set": {"intent_at": moment}})
        if not await self.db.begin_delivery(code, target_id):
            return  # taken down meanwhile
        try:
            msg_id = await api.copy_message(target_id, self.cfg.db_channel_id,
                                            batch["db_channel_msg_id"], keyboard, silent)
        except Ambiguous:
            await self.db.review_delivery(code, target_id, "outcome unknown")
        except FloodWaitError as exc:
            await self.db.reset_delivery(code, target_id)
            await self.limiter.penalize(target_id, exc.seconds, moment)
            return await self._update(
                run, next_at=moment + timedelta(seconds=exc.seconds + 15), updated_at=moment)
        except NotSent:
            await self.db.reset_delivery(code, target_id)
            return await self._update(run, next_at=moment + timedelta(seconds=RETRY_S),
                                      updated_at=moment)
        except Rejected as exc:
            if not isinstance(exc, BotDead) and "message to copy not found" in str(exc):
                await self.db.deliveries.update_one(
                    {"code": code, "target_id": target_id}, {"$set": {"status": "failed"}})
                await add_alert(self.db, "post", f"DB post of {code} is missing")
                return await self._update(run, updated_at=moment)
            await self.db.reset_delivery(code, target_id)
            return await self._finish(run, f"Telegram refused: {str(exc)[:200]}")
        else:
            await self.db.finish_delivery(code, target_id, msg_id, moment)
        done = run["done"] + 1
        gap = post_gap(self.cfg.post_gap_s, self.cfg.post_gap_jitter_s)
        await self._update(run, done=done, updated_at=moment,
                           next_at=moment + timedelta(seconds=gap),
                           status="finished" if done >= run["total"] else "running")

    async def tick(self, moment: datetime) -> float:
        """Returns how many seconds to sleep."""
        if not await self._enabled():
            return MAX_SLEEP_S
        await self.open_slots(moment)
        due = self.db.slot_runs.find({"status": "running", "next_at": {"$lte": moment}})
        for run in await due.sort("next_at", 1).to_list():
            if not await self._enabled():
                return MAX_SLEEP_S
            await self.send_next(run, moment)
        waiting = await self.db.slot_runs.find({"status": "running"}).sort("next_at", 1).to_list()
        if not waiting:
            return MAX_SLEEP_S
        return min(MAX_SLEEP_S, max(1.0, (waiting[0]["next_at"] - moment).total_seconds()))

    async def run(self, stop: asyncio.Event) -> None:
        await self.recover()
        while not stop.is_set():
            try:
                wait = await self.tick(now())
            except Exception:
                log.exception("tick failed")
                wait = MAX_SLEEP_S
            await sleep_or_stop(wait, stop)


async def reconcile_deliveries(cfg: Config, db: Database, user: Any) -> bool:
    """Settles unknown copies from the target's history. Runs in the userbot process."""
    row = await db.deliveries.find_one({"status": "needs_review",
                                        "intent_at": {"$lte": now() - timedelta(minutes=2)}})
    if not row:
        return False
    batch = await db.get_batch(row["code"])
    history = await user.recent(row["target_id"], HISTORY)
    marks = (f"/go/{batch['code']}", f"?start={batch['start_payload']}")
    found = next((m for m in history if any(u.endswith(marks) for u in urls_in(m))), None)
    oldest = message_utc(history[-1]) if history else None
    if found:
        change = {"status": "sent", "msg_id": found.id, "sent_at": row["intent_at"]}
    elif len(history) < HISTORY or (oldest is not None and oldest < row["intent_at"]):
        change = {"status": "cancelled" if batch["taken_down"] else "reserved"}
    else:
        change = {"status": "unverified"}
        await add_alert(db, "post", f"Check {row['target_id']} for a copy of {row['code']}")
    await db.deliveries.update_one(
        {"code": row["code"], "target_id": row["target_id"], "status": "needs_review"},
        {"$set": change})
    return True


async def main() -> None:
    import aiohttp

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    cfg, stop = load_config(), asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop.set)
    db = Database.connect(cfg.mongo_uri, cfg.mongo_db)
    await db.ensure_indexes()
    await db.ensure_salt(cfg.salt_fingerprint)
    owner = f"{socket.gethostname()}:{os.getpid()}"
    while (fence := await db.acquire_lock("forwarder", owner, cfg.lease_ttl_s, now())) is None:
        if await sleep_or_stop(cfg.heartbeat_s, stop):
            return

    async def keep() -> None:
        while not await sleep_or_stop(cfg.heartbeat_s, stop):
            try:
                held = await db.renew_lock("forwarder", owner, fence, cfg.lease_ttl_s, now())
            except Exception:
                log.exception("heartbeat failed")
                held = False
            if not held:
                stop.set()

    keeper = asyncio.create_task(keep())
    limiter = RateLimiter(db, cfg.global_sends_per_min, cfg.target_sends_per_min,
                          cfg.target_daily_cap, cfg.tz)
    try:
        async with aiohttp.ClientSession() as http:
            publisher = Publisher(cfg, db, http, limiter, owner)
            await Forwarder(cfg, db, limiter, publisher).run(stop)
    finally:
        stop.set()
        keeper.cancel()
        await db.release_lock("forwarder", owner, fence)
        await db.close()


if __name__ == "__main__":
    asyncio.run(main())
