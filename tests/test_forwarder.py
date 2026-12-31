import unittest
from datetime import datetime, timedelta, timezone

from tests.fakemongo import FakeDB  # must come before app imports
from tests.test_config import good_env
from app.config import load_config
from app.core.limits import RateLimiter
from app.core.telegram import Ambiguous
from app.forwarder import Forwarder
from app.models.db import Database
from app.publisher import Publisher

# 21:00 IST
AT = datetime(2026, 12, 30, 15, 30, tzinfo=timezone.utc)


class Api:
    def __init__(self):
        self.sent, self.error = [], None

    async def copy_message(self, chat, source, msg_id, keyboard, silent):
        if self.error:
            raise self.error
        self.sent.append((chat, msg_id, silent, keyboard))
        return len(self.sent)


class ForwarderTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.db, self.api = Database(FakeDB()), Api()
        await self.db.ensure_indexes()
        self.cfg = load_config(good_env())
        await self.db.set_setting("active_bot",
                                  {"username": "StoreBot", "token": "t", "generation": 1})
        await self.db.set_setting("button",
                                  {"text": "Join", "url": "https://t.me/ch", "color": "red"})

    def forwarder(self):
        limiter = RateLimiter(self.db, 30, 20, 200, self.cfg.tz)
        publisher = Publisher(self.cfg, self.db, None, limiter, "f",
                              bot_api=lambda h, t: self.api, open_token=lambda k, t: t)
        return Forwarder(self.cfg, self.db, limiter, publisher)

    async def stock(self, n):
        for i in range(n):
            await self.db.add_batch(f"abcDEF1234{i:02}", f"h{i}", AT)
            await self.db.batches.update_one({"source_hash": f"h{i}"}, {"$set": {
                "state": "published", "published_at": AT + timedelta(seconds=i),
                "db_channel_msg_id": 100 + i, "start_payload": "p", "bot_generation": 1}})

    async def target(self, target_id, count, notify="first_last"):
        await self.db.upsert_target(target_id, {
            "active": True, "notify": notify, "slots": [{"time": "21:00", "count": count}]})

    async def play(self, start=AT, ticks=8):
        for i in range(ticks):
            await self.forwarder().tick(start + timedelta(seconds=100 * i))  # "restart" each time

    async def alerts(self):
        return [d["text"] for d in await self.db.meta.find({"kind": "slot"}).to_list()]

    async def test_slot_once_and_first_last_notifies_twice(self):
        await self.stock(10)
        await self.target(-1001, 4)
        await self.play()
        self.assertEqual([s[1] for s in self.api.sent], [100, 101, 102, 103])
        self.assertEqual([s[2] for s in self.api.sent], [False, True, True, False])
        self.assertEqual(len(self.api.sent[0][3]["inline_keyboard"]), 2)

    async def test_no_post_reaches_two_targets_and_short_stock(self):
        await self.stock(3)
        await self.target(-1001, 3)
        await self.target(-1002, 3)
        await self.play()
        posts = [s[1] for s in self.api.sent]
        self.assertEqual(sorted(posts), [100, 101, 102])
        self.assertTrue(any("not enough" in a for a in await self.alerts()))

    async def test_late_slot_is_skipped_once(self):
        await self.stock(3)
        await self.target(-1001, 3)
        await self.play(start=AT + timedelta(minutes=31))
        self.assertEqual(self.api.sent, [])
        self.assertEqual(len(await self.alerts()), 1)

    async def test_unknown_outcome_is_not_resent(self):
        await self.stock(2)
        await self.target(-1001, 1, "none")
        self.api.error = Ambiguous("timeout")
        await self.play()
        self.api.error = None
        await self.forwarder().recover()
        await self.play()
        self.assertEqual(self.api.sent, [])
        rows = await self.db.deliveries.find({}).to_list()
        self.assertEqual([r["status"] for r in rows], ["needs_review"])

    async def test_stop_all(self):
        await self.stock(2)
        await self.target(-1001, 2)
        await self.db.set_setting("stop_all", True)
        await self.play()
        self.assertEqual(self.api.sent, [])

    async def test_wait_for_rebuild_updates_updated_at(self):
        await self.stock(1)
        await self.db.set_setting("permalink", False)
        await self.db.set_setting("active_bot",
                                  {"username": "StoreBot", "token": "t", "generation": 2})
        await self.target(-1001, 1)
        await self.forwarder().tick(AT)
        later = AT + timedelta(minutes=20)
        await self.forwarder().tick(later)
        much_later = later + timedelta(minutes=20)
        await self.forwarder().tick(much_later)
        run = await self.db.slot_runs.find_one({"target_id": -1001})
        self.assertEqual(run["status"], "running")
        self.assertEqual(run["updated_at"], much_later)


if __name__ == "__main__":
    unittest.main()
