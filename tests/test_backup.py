import unittest
from datetime import datetime, timezone
from types import SimpleNamespace as NS

from tests.fakemongo import FakeDB  # must come before app imports
from tests.test_config import good_env
from app.backup import Backup, last_due
from app.config import load_config
from app.core.limits import Pacer
from app.models.db import Database
from app.userbot import Worker

VAULT, COPY, NEW = -1001, -1002, -1003


class User:
    def __init__(self):
        self.channels = {VAULT: {1, 2}, COPY: set(), NEW: set()}
        self.next_id, self.deleted = 10, []

    async def messages(self, chat, ids):
        return [NS(id=i, media_group_id=None) for i in ids if i in self.channels[chat]]

    async def copy(self, to, source, mid):
        self.next_id += 1
        self.channels[to].add(self.next_id)
        return NS(id=self.next_id)

    async def delete(self, chat, ids):
        self.deleted += ids


class BackupTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.db, self.user = Database(FakeDB()), User()
        worker = Worker(load_config(good_env()), self.db, self.user, None, "w")
        worker.pacer = Pacer(0)
        self.backup = Backup(worker)
        await self.db.upsert_source("s", {"vault_channel_id": VAULT, "backup_channel_id": COPY})
        await self.db.add_batch("c", "h", datetime.now(timezone.utc), source_id="s",
                                vault_channel_id=VAULT, vault_msg_ids=[1, 2])
        await self.db.batches.update_one({}, {"$set": {"state": "published",
                                                       "bot_generation": 1}})

    async def batch(self):
        return await self.db.get_batch("c")

    async def test_due_time(self):
        tz = self.backup.cfg.tz
        before = datetime(2026, 12, 30, 20, 59, tzinfo=timezone.utc)  # 02:29 IST on the 31st
        self.assertEqual(last_due(before, tz).day, 30)

    async def test_backup_once_a_day(self):
        self.assertTrue(await self.backup.backup_one())
        self.assertFalse(await self.backup.backup_one())  # finishes the run
        self.assertFalse(await self.backup.backup_one())  # not due again
        batch = await self.batch()
        self.assertEqual((batch["backed_up"], batch["backup_msg_ids"]), (True, [11, 12]))

    async def test_partial_copy_is_removed_first(self):
        await self.db.batches.update_one({}, {"$set": {"backup_msg_ids": [7]}})
        await self.backup.backup_one()
        self.assertEqual(self.user.deleted, [7])

    async def test_missing_vault_file_is_not_marked(self):
        self.user.channels[VAULT] = {1}
        await self.backup.backup_one()
        await self.backup.backup_one()
        self.assertFalse((await self.batch())["backed_up"])
        self.assertEqual(await self.db.meta.count_documents({"kind": "backup"}), 1)

    async def test_restore_to_new_vault_forces_rebuild(self):
        await self.backup.backup_one()
        self.user.channels[VAULT] = set()
        self.assertIn("Restoring 1", await self.backup.start_restore("s", NEW))
        self.assertTrue(await self.backup.restore_one())
        self.assertFalse(await self.backup.restore_one())
        batch = await self.batch()
        self.assertEqual((batch["vault_channel_id"], batch["vault_msg_ids"],
                          batch["bot_generation"]), (NEW, [13, 14], 0))


if __name__ == "__main__":
    unittest.main()
