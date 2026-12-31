"""Runs on the fake by default. Set MONGO_TEST_URI to run against a real MongoDB."""
import asyncio
import os
import unittest
import uuid
from datetime import datetime, timedelta, timezone

from tests.fakemongo import FakeDB  # must come before app.models.db
from app.models import db as m

NOW = datetime(2026, 12, 30, 12, 0, tzinfo=timezone.utc)
URI = os.environ.get("MONGO_TEST_URI")


def later(seconds: int) -> datetime:
    return NOW + timedelta(seconds=seconds)


class DbTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        if URI:
            self.name = f"vault_test_{uuid.uuid4().hex[:10]}"
            self.db = m.Database.connect(URI, self.name)
        else:
            self.db = m.Database(FakeDB())
        await self.db.ensure_indexes()

    async def asyncTearDown(self):
        if URI:
            await self.db._client.drop_database(self.name)
            await self.db.close()

    async def add(self, n: int = 1):
        for i in range(n):
            await self.db.add_batch(f"c{i:03}", f"h{i}", later(i))

    async def publish(self, n: int):
        await self.add(n)
        for stage in ("fetch", "link", "publish"):
            while batch := await self.db.claim_batch(stage, "w", 90, later(1000)):
                extra = {"published_at": batch["created_at"]} if stage == "publish" else {}
                self.assertTrue(await self.db.advance(batch, **extra))

    async def test_duplicate_batch_ignored(self):
        self.assertTrue(await self.db.add_batch("a", "h", NOW))
        self.assertFalse(await self.db.add_batch("a", "h", NOW))

    async def test_two_workers_never_share(self):
        await self.add(100)

        async def work(owner):
            got = []
            while batch := await self.db.claim_batch("fetch", owner, 90, later(500)):
                got.append(batch["code"])
                await asyncio.sleep(0)
            return got

        a, b = await asyncio.gather(work("a"), work("b"))
        self.assertEqual(len(a) + len(b), 100)
        self.assertFalse(set(a) & set(b))

    async def test_expired_lease_fences_old_worker(self):
        await self.add()
        old = await self.db.claim_batch("fetch", "a", 90, later(1))
        new = await self.db.claim_batch("fetch", "b", 90, later(200))
        self.assertFalse(await self.db.advance(old))
        self.assertFalse(await self.db.renew_lease(old, 90, later(201)))
        self.assertTrue(await self.db.advance(new))

    async def test_backoff_then_dead(self):
        await self.add()
        t = 1
        for _ in range(m.MAX_ATTEMPTS):
            batch = await self.db.claim_batch("fetch", "a", 90, later(t))
            await self.db.fail(batch, "boom", later(t))
            self.assertIsNone(await self.db.claim_batch("fetch", "a", 90, later(t + 1)))
            t += 4000
        self.assertEqual((await self.db.get_batch("c000"))["state"], m.DEAD)

    async def test_flood_wait_is_not_an_attempt(self):
        await self.add()
        batch = await self.db.claim_batch("fetch", "a", 90, later(1))
        await self.db.flood_wait(batch, 60, later(1))
        self.assertIsNone(await self.db.claim_batch("fetch", "a", 90, later(75)))
        again = await self.db.claim_batch("fetch", "a", 90, later(77))
        self.assertEqual(again["attempts"], 0)

    async def test_crash_loop_is_buried(self):
        await self.add()
        for i in range(m.MAX_ATTEMPTS):
            self.assertIsNotNone(await self.db.claim_batch("fetch", "a", 90, later(100 * i + 1)))
        self.assertIsNone(await self.db.claim_batch("fetch", "a", 90, later(5000)))
        self.assertEqual(await self.db.bury_stuck(later(5000)), 1)

    async def test_crash_during_publish_blocks_blind_resend(self):
        await self.add()
        for stage in ("fetch", "link"):
            await self.db.advance(await self.db.claim_batch(stage, "a", 90, later(1)))
        first = await self.db.claim_batch("publish", "a", 90, later(2))
        self.assertTrue(await self.db.begin_publish(first, later(2)))
        second = await self.db.claim_batch("publish", "a", 90, later(500))
        self.assertFalse(await self.db.begin_publish(second, later(500)))

    async def test_protected_fields_rejected(self):
        await self.add()
        batch = await self.db.claim_batch("fetch", "a", 90, later(1))
        with self.assertRaises(ValueError):
            await self.db.save_progress(batch, state="published")

    async def test_unique_distribution(self):
        await self.publish(5)
        seen = []
        for i in range(8):
            if batch := await self.db.assign_post(1 + i % 2, unique=True):
                seen.append(batch["code"])
        self.assertEqual(seen, [f"c{i:03}" for i in range(5)])
        self.assertEqual(await self.db.stock(unique=True), 0)

    async def test_non_unique_is_once_per_target(self):
        await self.publish(2)
        for target in (1, 2):
            self.assertIsNotNone(await self.db.assign_post(target, unique=False))
            self.assertIsNotNone(await self.db.assign_post(target, unique=False))
            self.assertIsNone(await self.db.assign_post(target, unique=False))

    async def test_delivery_sent_only_once(self):
        await self.publish(1)
        await self.db.assign_post(1, unique=True)
        self.assertTrue(await self.db.begin_delivery("c000", 1))
        self.assertFalse(await self.db.begin_delivery("c000", 1))
        self.assertTrue(await self.db.finish_delivery("c000", 1, 55, later(9)))
        self.assertEqual(await self.db.sent_since(1, NOW), 1)

    async def test_takedown_blocks_and_lists_copies(self):
        await self.publish(2)
        await self.db.assign_post(1, unique=True)
        await self.db.begin_delivery("c000", 1)
        await self.db.finish_delivery("c000", 1, 55, later(9))
        found = await self.db.takedown("c000")
        self.assertEqual([c["msg_id"] for c in found["copies"]], [55])
        await self.db.takedown("c001")
        self.assertIsNone(await self.db.assign_post(2, unique=False))

    async def test_slot_runs_once(self):
        self.assertTrue(await self.db.start_slot_run(1, "2026-12-30", "21:00"))
        self.assertFalse(await self.db.start_slot_run(1, "2026-12-30", "21:00"))

    async def test_locks(self):
        first = await self.db.acquire_lock("userbot", "a", 90, NOW)
        self.assertIsNone(await self.db.acquire_lock("userbot", "b", 90, later(10)))
        second = await self.db.acquire_lock("userbot", "b", 90, later(100))
        self.assertGreater(second, first)
        self.assertFalse(await self.db.renew_lock("userbot", "a", first, 90, later(101)))

    async def test_salt_and_backup(self):
        await self.db.ensure_salt("x")
        with self.assertRaises(m.SaltMismatch):
            await self.db.ensure_salt("y")
        await self.add()
        batch = await self.db.claim_batch("fetch", "a", 90, later(1))
        await self.db.advance(batch, vault_msg_ids=[1, 2])
        self.assertFalse(await self.db.mark_backed_up("c000", [9]))
        self.assertTrue(await self.db.mark_backed_up("c000", [9, 10]))


if __name__ == "__main__":
    unittest.main()
