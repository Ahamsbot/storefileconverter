import unittest
from types import SimpleNamespace as NS

from tests.fakemongo import FakeDB  # must come before app imports
from tests.test_config import good_env
from app.adapter import LinkError
from app.config import load_config
from app.core.telegram import Rejected
from app.models.db import Database
from app.recovery import Recovery, SwapRefused
from app.userbot import Worker

TOKEN = "123456:" + "A" * 35


def video(n):
    return NS(photo=None, video=NS(file_unique_id=f"u{n}"))


class World:
    def __init__(self):
        self.active, self.links, self.admin_ok, self.portable, self.broken = None, {}, True, True, set()

    # userbot
    async def messages(self, chat, ids):
        return [video(i) for i in ids]

    # D1
    async def set_active(self, username, generation):
        self.active = (username, generation)

    async def put_link(self, code, payload, generation):
        self.links[code] = (payload, generation)

    # Bot API
    async def get_me(self):
        return {"username": "NewBot"}

    async def admin_rights(self, chat):
        if not self.admin_ok:
            raise Rejected("not admin")

    # storage bot
    async def test_payload(self, username, payload):
        if not self.portable:
            raise LinkError("dead link")
        return [video(int(payload[1:]))]

    async def make_link(self, batch):
        if batch["code"] in self.broken:
            raise LinkError("bad reply")
        return "new" + batch["code"]


class RecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.db, self.world = Database(FakeDB()), World()
        worker = Worker(load_config(good_env()), self.db, self.world, self.world, "w")

        async def storage_bot(active):
            return self.world

        worker.storage_bot = storage_bot
        self.rec = Recovery(worker, None, bot_api=lambda h, t: self.world,
                            seal_fn=lambda k, t: "sealed")
        await self.db.set_setting("active_bot", {"username": "OldBot", "token": "x",
                                                 "generation": await self.db.bump_generation()})
        for n in (1, 2):
            await self.db.batches.insert_one({
                "code": f"c{n}", "source_hash": f"h{n}", "state": "published",
                "taken_down": False, "bot_generation": 1, "created_at": n,
                "vault_channel_id": -1005, "vault_msg_ids": [n], "start_payload": f"p{n}"})

    async def active(self):
        return await self.db.get_setting("active_bot")

    async def test_bad_bot_changes_nothing(self):
        self.world.admin_ok = False
        for token in ("junk", TOKEN):
            with self.assertRaises(SwapRefused):
                await self.rec.set_bot(token)
        self.assertEqual((await self.active())["username"], "OldBot")
        self.assertIsNone(self.world.active)

    async def test_portable_keeps_generation(self):
        await self.rec.set_bot(TOKEN)
        self.assertEqual(self.world.active, ("NewBot", 1))
        self.assertFalse(await self.rec.rebuild_one())

    async def test_rebuild_newest_first_and_resumable(self):
        self.world.portable = False
        report = await self.rec.set_bot(TOKEN)
        self.assertEqual(self.world.active, ("NewBot", 2))
        self.assertNotIn(TOKEN, report + str(await self.active()))
        self.assertTrue(await self.rec.rebuild_one())
        self.assertEqual(self.world.links, {"c2": ("newc2", 2)})
        again = Recovery(self.rec.worker, None)  # a restart keeps the progress
        self.assertTrue(await again.rebuild_one())
        self.assertFalse(await again.rebuild_one())

    async def test_restore_and_bounded_failures(self):
        self.world.portable, self.world.broken = False, {"c2"}
        await self.rec.set_bot(TOKEN)
        await self.rec.restore("c1")
        await self.rec.rebuild_one()
        self.assertEqual(list(self.world.links), ["c1"])
        for _ in range(3):
            self.assertTrue(await self.rec.rebuild_one())
        self.assertFalse(await self.rec.rebuild_one())
        self.assertIn("c2", await self.rec.status())


if __name__ == "__main__":
    unittest.main()
