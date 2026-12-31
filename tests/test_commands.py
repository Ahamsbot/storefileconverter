import unittest
from types import SimpleNamespace as NS

from tests.fakemongo import FakeDB  # must come before app imports
from tests.test_config import good_env
from app.commands import Commands, parse_time, show_time
from app.config import load_config
from app.models.db import Database
from app.recovery import Recovery
from app.userbot import Worker

TARGET = "-1002222222"


class World:
    def __init__(self):
        self.replies, self.deleted, self.d1_deleted = [], [], []

    async def send_text(self, chat, text):
        self.replies.append(text)

    async def delete(self, chat, ids):
        self.deleted.append((chat, ids))

    async def messages(self, chat, ids):
        return [NS(id=i, photo=None, video=NS(file_unique_id=f"u{i}")) for i in ids]

    async def recent(self, chat, limit):
        return [NS(id=900, photo=None, video=NS(file_unique_id="u5"))]

    async def delete_link(self, code):
        self.d1_deleted.append(code)


class CommandTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.db, self.world = Database(FakeDB()), World()
        worker = Worker(load_config(good_env()), self.db, self.world, self.world, "w")
        self.commands = Commands(worker, Recovery(worker, None), None)

    async def run_command(self, text, **extra):
        await self.commands.handle(NS(text=text, id=1, chat=NS(id=42), **extra))
        return self.world.replies[-1] if self.world.replies else None

    async def test_source_needs_rights(self):
        base = "/addsource a -1001111111 https://t.me/chan/1 https://t.me/chan/9"
        self.assertIn("Not done", await self.run_command(base))
        await self.run_command(base + " rights=yes")
        self.assertEqual((await self.db.active_sources())[0]["mode"], "backfill")

    async def test_forwarded_command_ignored(self):
        self.assertIsNone(await self.run_command("/stopall", forward_date=1))
        self.assertFalse(await self.db.get_setting("stop_all", False))

    async def test_setbot_message_deleted_even_if_refused(self):
        reply = await self.run_command("/setbot oops-secret")
        self.assertEqual(self.world.deleted, [(42, [1])])
        self.assertNotIn("oops-secret", reply)

    async def test_slots_in_ist_12_hour(self):
        self.assertEqual((parse_time("12:00", "AM"), parse_time("09:05", "pm")),
                         ("00:00", "21:05"))
        self.assertEqual(show_time("00:00"), "12:00 AM")
        await self.run_command(f"/addtarget {TARGET} first_last")
        self.assertIn("cap", await self.run_command(f"/slot add {TARGET} 09:00 PM 500"))
        self.assertIn("09:00 PM x500", await self.run_command("/slots"))
        await self.run_command(f"/slot remove {TARGET} 09:00 PM")
        self.assertIn("no slots", await self.run_command("/slots"))

    async def test_button_rejects_bot_link(self):
        await self.db.set_setting("active_bot", {"username": "StoreBot"})
        self.assertIn("Not done", await self.run_command("/button A | https://t.me/StoreBot"))
        await self.run_command("/button Join | https://t.me/mychannel | red")
        self.assertEqual((await self.db.get_setting("button"))["color"], "red")

    async def test_takedown_removes_every_copy(self):
        await self.db.set_setting("storage_db_channel", -1003)
        await self.db.upsert_source("s", {"backup_channel_id": -1004})
        await self.db.batches.insert_one({
            "code": "c", "taken_down": False, "source_id": "s", "vault_channel_id": -1005,
            "vault_msg_ids": [5], "backup_msg_ids": [6], "db_channel_msg_id": 7})
        await self.db.deliveries.insert_one(
            {"code": "c", "target_id": -1006, "status": "sent", "msg_id": 8})
        self.assertEqual(await self.run_command("/takedown c"), "c taken down.")
        channel = self.commands.cfg.db_channel_id
        self.assertEqual(self.world.deleted, [(-1003, [900]), (channel, [7]), (-1006, [8]),
                                              (-1004, [6]), (-1005, [5])])
        self.assertEqual(self.world.d1_deleted, ["c"])

    async def test_promo_add_handles_download_error(self):
        async def boom(_):
            raise RuntimeError("download failed")

        self.world.download_bytes = boom
        reply = await self.run_command(
            "/promo add", reply_to_message=NS(photo=NS(file_id="f1"), caption="promo text"))
        self.assertIn("Failed:", reply)

    async def test_takedown_chunks_deletes_and_empty_vault(self):
        await self.db.set_setting("storage_db_channel", -1003)
        await self.db.batches.insert_one({
            "code": "c2", "taken_down": False, "source_id": "s", "vault_channel_id": -1005,
            "vault_msg_ids": list(range(1, 206))})
        await self.run_command("/takedown c2")
        vault_chunks = [len(ids) for chat, ids in self.world.deleted if chat == -1005]
        self.assertEqual(vault_chunks, [100, 100, 5])

        self.world.deleted.clear()
        async def empty_messages(chat, ids):
            return []
        self.world.messages = empty_messages
        reply = await self.run_command("/takedown c2")
        self.assertIn("no vault files found", reply)


if __name__ == "__main__":
    unittest.main()
