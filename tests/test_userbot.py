import contextlib
import unittest
from types import SimpleNamespace as NS

from tests.fakemongo import FakeDB  # must come before app imports
from tests.test_config import good_env
from app import userbot as ub
from app.adapter import LinkError
from app.config import load_config
from app.core.telegram import FloodWaitError
from app.core.limits import Pacer
from app.models.db import Database

VAULT = -1001111111


def media(mid, caption=None, group=None, protected=False):
    return NS(id=mid, photo=None, video=NS(file_unique_id=f"u{mid}", thumbs=None),
              caption=caption, text=None, media_group_id=group,
              has_protected_content=protected)


def post(mid, text):
    return NS(id=mid, text=text, caption=None, photo=None, video=None)


class User:
    def __init__(self):
        self.posts, self.replies, self.copied, self.deleted, self.next_id = [], [], [], [], 500

    async def messages(self, chat, ids):
        return [p for p in self.posts if p.id in ids]

    async def resolve_id(self, name):
        return 7

    @contextlib.asynccontextmanager
    async def conversation(self, chat):
        async def send(text):
            return NS(id=1)

        async def collect(quiet, hard, is_file, first):
            return self.replies

        yield NS(send=send, collect=collect)

    async def copy(self, to, source, mid, caption):
        self.next_id += 1
        self.copied.append(([mid], caption))
        return NS(id=self.next_id)

    async def copy_album(self, to, source, first, captions):
        ids = [m.id for m in self.replies if getattr(m, "media_group_id", None) == "g"]
        self.copied.append((ids, captions))
        return [await self._new() for _ in ids]

    async def _new(self):
        self.next_id += 1
        return NS(id=self.next_id)

    async def forward_hidden(self, to, source, ids):
        self.copied.append((ids, None))
        return [(await self._new()).id for _ in ids]

    async def delete(self, chat, ids):
        self.deleted += ids


class WorkerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.db, self.user = Database(FakeDB()), User()
        await self.db.ensure_indexes()
        self.worker = ub.Worker(load_config(good_env()), self.db, self.user, None, "w")
        self.worker.pacer = Pacer(0)
        await self.db.set_setting("skip_first", False)
        await self.db.upsert_source("s", {
            "mode": "backfill", "active": True, "rights_confirmed": True,
            "vault_channel_id": VAULT, "from_post_link": "https://t.me/chan/1",
            "to_post_link": "https://t.me/chan/3"})
        self.user.posts = [post(1, "A https://t.me/FileBot?start=abc"), post(2, "no link"),
                           post(3, "again t.me/filebot?start=abc")]

    async def discover(self):
        return await self.worker.discover((await self.db.active_sources())[0])

    async def only_batch(self):
        return await self.db.batches.find_one({})

    async def test_discovery_is_idempotent(self):
        self.assertEqual(await self.discover(), 1)
        await self.db.sources.update_one({"source_id": "s"},
                                         {"$set": {"last_processed_msg_id": 0}})
        self.assertEqual(await self.discover(), 0)
        self.assertRegex((await self.only_batch())["code"], r"^[0-9A-Za-z]{12}$")

    async def test_rights_required(self):
        source = (await self.db.active_sources())[0] | {"rights_confirmed": False}
        self.assertEqual(await self.worker.discover(source), 0)

    async def test_fetch_filters_and_keeps_album(self):
        await self.discover()
        await self.db.set_setting("whitelist", ["keep"])
        self.user.replies = [media(10, group="g"), media(11, "Keep me", "g"),
                             media(12, "advert"), NS(id=13, text="bye", photo=None, video=None)]
        await self.worker._process("fetch", self.worker.fetch)
        batch = await self.only_batch()
        self.assertEqual((batch["state"], batch["vault_msg_ids"]), ("vaulted", [501, 502]))
        self.assertEqual(self.user.copied, [([10, 11], None)])
        self.assertEqual(self.user.deleted, [1, 10, 11, 12, 13])  # file bot chat cleaned

    async def test_partial_copy_is_cleared_first(self):
        await self.discover()
        await self.db.batches.update_one({}, {"$set": {"vault_msg_ids": [90, 91]}})
        self.user.replies = [media(10)]
        await self.worker._process("fetch", self.worker.fetch)
        self.assertEqual(self.user.deleted[:2], [90, 91])
        self.assertEqual((await self.only_batch())["vault_msg_ids"], [501])

    async def test_join_gate_and_protected_need_review(self):
        for replies in ([NS(id=9, text="join first", photo=None, video=None)],
                        [media(10, protected=True)]):
            await self.asyncSetUp()
            await self.discover()
            self.user.replies = replies
            await self.worker._process("fetch", self.worker.fetch)
            self.assertEqual((await self.only_batch())["state"], "needs_review")
            self.assertEqual(self.user.copied, [])

    async def test_link_writes_d1_before_advancing(self):
        await self.discover()
        self.user.replies = [media(10)]
        await self.worker._process("fetch", self.worker.fetch)
        await self.db.set_setting("active_bot", {"username": "MyBot", "generation": 2})
        order, db = [], self.db

        async def put_link(code, payload, generation):
            order.append((await db.get_batch(code))["state"])

        async def make_link(batch):
            return "pay"

        async def storage_bot(active):
            return NS(make_link=make_link)

        self.worker.d1, self.worker.storage_bot = NS(put_link=put_link), storage_bot
        self.assertTrue(await self.worker.link_one())
        batch = await self.only_batch()
        self.assertEqual(order, ["vaulted"])
        self.assertEqual((batch["state"], batch["start_payload"], batch["bot_generation"]),
                         ("linked", "pay", 2))

    async def test_promo_first_and_flood_retry(self):
        await self.discover()
        await self.db.set_setting("skip_first", True)
        self.user.replies = [media(10), media(11)]
        real, waits = self.user.forward_hidden, []

        async def flaky(*args):
            if not waits:
                waits.append(1)
                raise FloodWaitError(-15)  # no real sleep in the test
            return await real(*args)

        self.user.forward_hidden = flaky
        await self.worker._process("fetch", self.worker.fetch)
        self.assertEqual(self.user.copied, [([11], None)])
        self.assertEqual((await self.only_batch())["state"], "vaulted")

    async def test_link_error_goes_to_review(self):
        await self.discover()

        async def action(batch):
            raise LinkError("bad", "raw")

        await self.worker._process("fetch", action)
        self.assertEqual((await self.only_batch())["raw_reply"], "raw")

    async def test_promo_hash_download_failure_falls_back(self):
        await self.discover()
        await self.db.set_setting("promos", [{"hash": "00ff00ff00ff00ff", "caption": "buy now"}])
        self.user.replies = [NS(id=10, photo=NS(file_id="p1", file_unique_id="u10"),
                                video=None, caption=None, text=None, media_group_id=None,
                                has_protected_content=False)]
        async def fail_dl(_):
            raise RuntimeError("broken download")
        self.user.download_bytes = fail_dl
        await self.worker._process("fetch", self.worker.fetch)
        self.assertEqual((await self.only_batch())["state"], "vaulted")

    async def test_logout_if_asked_preserves_flag_on_failure(self):
        await self.db.set_setting("logout_requested", True)
        async def fail_run(_):
            raise RuntimeError("network blip")
        fake_user = NS(raw=NS(log_out=lambda: None), _run=fail_run)
        with self.assertRaises(RuntimeError):
            await ub.logout_if_asked(self.db, fake_user)
        self.assertTrue(await self.db.get_setting("logout_requested"))


if __name__ == "__main__":
    unittest.main()
