import asyncio
import unittest
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from tests.fakemongo import FakeDB  # must come before app imports
from app.core import limits as lim
from app.models.db import Database

IST = ZoneInfo("Asia/Kolkata")
NOW = datetime(2026, 12, 30, 12, 0, 0, 123456, tzinfo=timezone.utc)


def later(seconds: float) -> datetime:
    return NOW + timedelta(seconds=seconds)


class LimiterTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.db = Database(FakeDB())
        await self.db.ensure_indexes()
        self.limiter = lim.RateLimiter(self.db, 20, 10, 3, IST)

    async def test_spacing_per_target_and_global(self):
        self.assertTrue((await self.limiter.try_send(1, NOW)).ok)
        self.assertFalse((await self.limiter.try_send(1, later(4))).ok)  # target: 6 s
        self.assertFalse((await self.limiter.try_send(2, later(1))).ok)  # global: 3 s
        self.assertTrue((await self.limiter.try_send(2, later(3.1))).ok)  # slot was returned
        self.assertTrue((await self.limiter.try_send(1, later(6.2))).ok)

    async def test_concurrent_callers_get_one_permit(self):
        permits = await asyncio.gather(*(self.limiter.try_send(1, NOW) for _ in range(5)))
        self.assertEqual(sum(p.ok for p in permits), 1)

    async def test_flood_penalty_never_shortened(self):
        await self.limiter.penalize(1, 100, NOW)
        await self.limiter.penalize(1, 1, NOW)
        permit = await self.limiter.try_send(2, later(60))
        self.assertFalse(permit.ok)
        self.assertAlmostEqual(permit.wait_s, 55, delta=0.5)
        self.assertTrue((await self.limiter.try_send(2, later(116))).ok)

    async def test_daily_cap_counts_and_resets_at_ist_midnight(self):
        for i, status in enumerate(("sent", "sent", "sending")):
            await self.db.deliveries.insert_one(
                {"code": str(i), "target_id": 1, "status": status, "sent_at": NOW})
        permit = await self.limiter.try_send(1, NOW)
        self.assertEqual((permit.ok, permit.reason), (False, "daily_cap"))
        self.assertTrue((await self.limiter.try_send(1, NOW, capped=False)).ok)
        midnight_ist = datetime(2026, 12, 30, 18, 30, tzinfo=timezone.utc)
        self.assertEqual(lim.next_day_start(NOW, IST), midnight_ist)
        self.assertEqual(await self.limiter.remaining_today(1, midnight_ist), 2)


class HelperTests(unittest.IsolatedAsyncioTestCase):
    def test_idle_backoff(self):
        backoff = lim.IdleBackoff(rng=lambda: 0.5)
        self.assertEqual([backoff.next_delay() for _ in range(7)], [1, 2, 4, 8, 16, 30, 30])
        backoff.reset()
        self.assertEqual(backoff.next_delay(), 1)

    def test_post_gap_range(self):
        self.assertEqual(lim.post_gap(60, 15, lambda: 0.0), 45)
        self.assertEqual(lim.post_gap(60, 15, lambda: 1.0), 75)

    async def test_sleep_or_stop(self):
        stop = asyncio.Event()
        self.assertFalse(await lim.sleep_or_stop(0.01, stop))
        stop.set()
        self.assertTrue(await lim.sleep_or_stop(10, stop))

    async def test_pacer(self):
        pacer, loop = lim.Pacer(0.05), asyncio.get_running_loop()
        start = loop.time()
        await asyncio.gather(pacer.wait(), pacer.wait(), pacer.wait())
        self.assertGreaterEqual(loop.time() - start, 0.09)


if __name__ == "__main__":
    unittest.main()
