"""Send pacing, daily caps, idle backoff. Rate state is in MongoDB, shared by all processes.

Sends are spaced evenly (20 per minute = one every 3 s), so there are no minute-edge bursts.
"""
from __future__ import annotations

import asyncio
import random
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from pymongo.errors import DuplicateKeyError

from app.config import FLOOD_EXTRA_S, IDLE_BACKOFF_MAX_S, IDLE_BACKOFF_MIN_S
from app.models.db import Database

GLOBAL_KEY = "send:global"


def _ms(moment: datetime) -> datetime:
    """MongoDB keeps milliseconds; truncate so a stored value compares equal."""
    return moment.replace(microsecond=moment.microsecond // 1000 * 1000)


def day_start(now: datetime, tz: ZoneInfo) -> datetime:
    """Local midnight of the current day, returned in UTC."""
    local = now.astimezone(tz)
    return local.replace(hour=0, minute=0, second=0, microsecond=0).astimezone(timezone.utc)


def next_day_start(now: datetime, tz: ZoneInfo) -> datetime:
    local = now.astimezone(tz) + timedelta(days=1)
    return day_start(local, tz)


@dataclass(frozen=True, slots=True)
class Permit:
    ok: bool
    wait_s: float = 0.0
    reason: str = ""  # "rate" or "daily_cap"


class RateLimiter:
    def __init__(self, db: Database, global_per_min: int, target_per_min: int,
                 daily_cap: int, tz: ZoneInfo) -> None:
        self.db, self.tz, self.daily_cap = db, tz, daily_cap
        self._global_gap = timedelta(seconds=60 / global_per_min)
        self._target_gap = timedelta(seconds=60 / target_per_min)

    async def remaining_today(self, target_id: int, now: datetime) -> int:
        """Unresolved 'sending' rows count too, so a crash can never push past the cap."""
        sent = await self.db.sent_since(target_id, day_start(now, self.tz))
        unresolved = await self.db.deliveries.count_documents(
            {"target_id": target_id, "status": "sending"})
        return max(0, self.daily_cap - sent - unresolved)

    async def _take(self, key: str, gap: timedelta, now: datetime) -> datetime | None:
        until = _ms(now + gap)
        try:
            await self.db.rate_buckets.find_one_and_update(
                {"_id": key, "next_at": {"$lte": now}},
                {"$set": {"next_at": until, "expires_at": until + timedelta(days=1)}},
                upsert=True)
        except DuplicateKeyError:  # the key exists and is not free yet
            return None
        return until

    async def _wait_for(self, key: str, now: datetime) -> float:
        doc = await self.db.rate_buckets.find_one({"_id": key})
        return max(0.1, (doc["next_at"] - now).total_seconds()) if doc else 0.1

    async def try_send(self, chat_id: int, now: datetime, *, capped: bool = True) -> Permit:
        """Reserve one send. capped=False for DB channel publishing, which has no daily cap."""
        now = _ms(now)
        if capped and await self.remaining_today(chat_id, now) == 0:
            wait = (next_day_start(now, self.tz) - now).total_seconds()
            return Permit(False, wait, "daily_cap")
        key = f"send:{chat_id}"
        mine = await self._take(key, self._target_gap, now)
        if mine is None:
            return Permit(False, await self._wait_for(key, now), "rate")
        if await self._take(GLOBAL_KEY, self._global_gap, now) is None:
            # Give the target slot back, unless a flood penalty has replaced it meanwhile.
            await self.db.rate_buckets.update_one(
                {"_id": key, "next_at": mine}, {"$set": {"next_at": now}})
            return Permit(False, await self._wait_for(GLOBAL_KEY, now), "rate")
        return Permit(True)

    async def penalize(self, chat_id: int, seconds: int, now: datetime) -> None:
        """FloodWait: block this chat and all sending. Never shortens an existing block."""
        until = _ms(now + timedelta(seconds=seconds + FLOOD_EXTRA_S))
        for key in (f"send:{chat_id}", GLOBAL_KEY):
            await self.db.rate_buckets.update_one(
                {"_id": key},
                {"$max": {"next_at": until, "expires_at": until + timedelta(days=1)}},
                upsert=True)


async def sleep_or_stop(seconds: float, stop: asyncio.Event) -> bool:
    """Sleep without polling. True if shutdown was requested."""
    try:
        await asyncio.wait_for(stop.wait(), timeout=max(0.0, seconds))
    except TimeoutError:
        return False
    return True


class IdleBackoff:
    """Delay for an empty work queue: doubles from 1 s to 30 s, with jitter."""

    def __init__(self, rng: Callable[[], float] = random.random) -> None:
        self._rng = rng
        self.reset()

    def reset(self) -> None:
        self._base = float(IDLE_BACKOFF_MIN_S)

    def next_delay(self) -> float:
        delay = self._base * (0.8 + 0.4 * self._rng())
        self._base = min(float(IDLE_BACKOFF_MAX_S), self._base * 2)
        return min(float(IDLE_BACKOFF_MAX_S), max(float(IDLE_BACKOFF_MIN_S), delay))


def post_gap(base_s: int, jitter_s: int, rng: Callable[[], float] = random.random) -> float:
    """Gap between posts in a slot: base plus or minus jitter."""
    return max(0.0, base_s + jitter_s * (2 * rng() - 1))


class Pacer:
    """Minimum delay between requests to the storage bot, within one process."""

    def __init__(self, delay_s: float) -> None:
        self.delay_s = delay_s
        self._lock = asyncio.Lock()
        self._last: float | None = None

    async def wait(self) -> None:
        async with self._lock:
            loop = asyncio.get_running_loop()
            if self._last is not None:
                await asyncio.sleep(max(0.0, self._last + self.delay_s - loop.time()))
            self._last = loop.time()
