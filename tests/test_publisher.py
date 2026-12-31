import unittest
from datetime import datetime, timedelta
from types import SimpleNamespace as NS

from tests.fakemongo import FakeDB  # must come before app imports
from tests.test_config import good_env
from app.config import load_config
from app.core.limits import RateLimiter
from app.core.telegram import Ambiguous, BotDead, FloodWaitError
from app.models.db import EPOCH, Database
from app.publisher import Publisher, post_text, reconcile
from app.userbot import now

CODE = "abcDEF123456"


class Api:
    def __init__(self):
        self.sent, self.error = [], None

    async def send_text(self, chat, text, keyboard):
        if self.error:
            raise self.error
        self.sent.append((text, keyboard))
        return 77


class PublisherTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.db, self.api = Database(FakeDB()), Api()
        await self.db.ensure_indexes()
        self.cfg = load_config(good_env())
        limiter = RateLimiter(self.db, 30, 20, 200, self.cfg.tz)
        self.publisher = Publisher(self.cfg, self.db, None, limiter, "p",
                                   bot_api=lambda h, t: self.api, open_token=lambda k, t: t)
        await self.db.set_setting("active_bot",
                                  {"username": "StoreBot", "token": "t", "generation": 1})
        await self.db.add_batch(CODE, "h", now(), original_caption="Name\nhttps://x.com\n<b>")
        await self.db.batches.update_one({}, {"$set": {
            "state": "linked", "start_payload": "pay", "bot_generation": 1}})

    async def batch(self):
        return await self.db.get_batch(CODE)

    async def test_publishes_with_go_button(self):
        await self.publisher.publish_one()
        batch = await self.batch()
        self.assertEqual((batch["state"], batch["db_channel_msg_id"]), ("published", 77))
        text, keyboard = self.api.sent[0]
        self.assertEqual(text, "Name\n&lt;b&gt;\n\nClick to the button and watch")
        url = keyboard["inline_keyboard"][0][0]["url"]
        self.assertEqual(url, f"https://links.example.com/go/{CODE}")
        self.assertNotIn("t.me", url)

    async def test_unknown_outcome_is_never_resent(self):
        self.api.error = Ambiguous("timeout")
        await self.publisher.publish_one()
        self.api.error = None
        await self.db.retry_review(CODE)
        await self.db.batches.update_one({}, {"$set": {"state": "linked"}})
        await self.db.rate_buckets.update_many({}, {"$set": {"next_at": EPOCH}})
        await self.publisher.publish_one()
        self.assertEqual(self.api.sent, [])
        self.assertEqual((await self.batch())["state"], "needs_review")

    async def reconcile_with(self, history):
        self.api.error = Ambiguous("timeout")
        await self.publisher.publish_one()
        await self.db.batches.update_one(
            {}, {"$set": {"send_intent": {"at": now() - timedelta(minutes=5)}}})

        async def recent(chat, limit):
            return history

        await reconcile(self.cfg, self.db, NS(recent=recent))
        return await self.batch()

    async def test_reconcile_found(self):
        button = NS(url=f"https://links.example.com/go/{CODE}")
        post = NS(id=88, text="x", date=datetime.now(),
                  reply_markup=NS(inline_keyboard=[[button]]))
        batch = await self.reconcile_with([post])
        self.assertEqual((batch["state"], batch["db_channel_msg_id"]), ("published", 88))

    async def test_reconcile_absent_requeues(self):
        batch = await self.reconcile_with([])
        self.assertEqual((batch["state"], batch["send_intent"]), ("linked", None))

    async def test_flood_and_dead_bot_keep_the_batch(self):
        self.api.error = BotDead("sendMessage: 401")
        self.assertEqual(await self.publisher.publish_one(), 300)
        batch = await self.batch()
        self.assertEqual((batch["state"], batch["attempts"], batch["send_intent"]),
                         ("linked", 0, None))
        await self.db.rate_buckets.update_many({}, {"$set": {"next_at": EPOCH}})
        self.api.error = FloodWaitError(9)
        self.assertEqual(await self.publisher.publish_one(), 9)
        self.assertEqual((await self.batch())["attempts"], 0)

    def test_post_text_removes_links(self):
        self.assertEqual(post_text("A t.me/x @channel\n\nwww.site.in"),
                         "A\n\nClick to the button and watch")

    async def test_reconcile_handles_none_and_naive_date(self):
        from app.publisher import HISTORY
        history = [NS(id=i, text="other", date=None) for i in range(HISTORY)]
        batch = await self.reconcile_with(history)
        self.assertEqual(batch["state"], "needs_review")
        self.assertIn("too old to verify", batch["last_error"])

        await self.db.batches.update_one(
            {"code": CODE}, {"$set": {"state": "needs_review", "last_error": "send unresolved",
                                      "send_intent": {"at": now() - timedelta(minutes=5)}}})
        old_naive = (now() - timedelta(days=1)).replace(tzinfo=None)
        history_naive = [NS(id=i, text="other", date=old_naive) for i in range(HISTORY)]
        async def recent(chat, limit):
            return history_naive
        await reconcile(self.cfg, self.db, NS(recent=recent))
        batch = await self.batch()
        self.assertEqual((batch["state"], batch["send_intent"]), ("linked", None))


if __name__ == "__main__":
    unittest.main()
