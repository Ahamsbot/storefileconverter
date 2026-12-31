import unittest
from datetime import datetime, timezone
from types import SimpleNamespace as NS

from tests.fakemongo import FakeDB  # must come before app imports
from tests.test_config import good_env
from app import dbbackup as bk
from app.config import load_config
from app.models.db import Database
from app.userbot import Worker

try:
    import cryptography  # noqa: F401
except ModuleNotFoundError:
    cryptography = None

NOW = datetime(2026, 12, 31, 12, 0, tzinfo=timezone.utc)


@unittest.skipIf(cryptography is None, "cryptography not installed")
class BackupTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.cfg = load_config(good_env())
        self.db = Database(FakeDB())
        await self.db.ensure_salt(self.cfg.salt_fingerprint)
        await self.db.set_setting("userbot_session", "secret-session")
        await self.db.set_setting("active_bot", {"username": "MyBot", "token": "sealed",
                                                 "generation": 2})
        await self.db.add_batch("c", "h", NOW, thumb=b"\x00jpg")
        await self.db.batches.update_one({}, {"$set": {
            "state": "linked", "start_payload": "pay", "bot_generation": 2}})

    async def test_round_trip_into_empty_database(self):
        data = await bk.dump(self.db, self.cfg.backup_key)
        self.assertNotIn(b"MyBot", data)
        fresh = Database(FakeDB())
        await bk.restore(fresh, self.cfg, data)
        batch = await fresh.get_batch("c")
        self.assertEqual((batch["thumb"], batch["created_at"]), (b"\x00jpg", NOW))
        self.assertIsNone(await fresh.get_setting("userbot_session"))
        self.assertTrue(await fresh.get_setting("stop_all"))
        with self.assertRaises(ValueError):
            await bk.restore(fresh, self.cfg, data)  # not empty any more

    async def test_wrong_key_and_damage_rejected(self):
        data = await bk.dump(self.db, self.cfg.backup_key)
        with self.assertRaises(Exception):
            bk.unpack(data, b"x" * 32)
        with self.assertRaises(Exception):
            bk.unpack(data[:-1] + bytes([data[-1] ^ 1]), self.cfg.backup_key)

    async def test_d1_rebuild(self):
        calls = []

        async def set_active(*args):
            calls.append(args)

        async def put_link(*args):
            calls.append(args)

        async def no_sleep(_):
            return None

        count = await bk.rebuild_d1(self.db, NS(set_active=set_active, put_link=put_link),
                                    no_sleep)
        self.assertEqual((count, calls), (1, [("MyBot", 2), ("c", "pay", 2)]))

    async def test_daily_job_keeps_seven(self):
        sent, deleted = [], []

        async def send_document(chat, file):
            sent.append(file.name)
            return NS(id=100 + len(sent))

        async def delete(chat, ids):
            deleted.extend(ids)

        user = NS(raw=NS(send_document=send_document), delete=delete)
        job = bk.DatabaseBackup(Worker(self.cfg, self.db, user, None, "w"))
        await self.db.set_setting("db_backups", list(range(1, 8)))
        self.assertTrue(await job.job())
        self.assertFalse(await job.job())  # once a day
        self.assertEqual(deleted, [1])
        self.assertEqual(len(await self.db.get_setting("db_backups")), 7)


if __name__ == "__main__":
    unittest.main()
