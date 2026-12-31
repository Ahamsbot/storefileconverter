import unittest

from tests.fakemongo import FakeDB  # must come before app imports
from tests.test_config import good_env
from app.config import load_config
from app.control_bot import ControlBot, NeedPassword
from app.models.db import Database


class Api:
    def __init__(self):
        self.calls, self.deleted = [], []

    async def call(self, method, params, photo=None):
        self.calls.append((method, params))
        return {"message_id": 50}

    async def delete_message(self, chat, message_id):
        self.deleted.append(message_id)


class Qr:
    def __init__(self, cfg):
        self.tried = []

    async def start(self):
        pass

    async def poll(self):
        raise NeedPassword

    async def password(self, text):
        return text == "right"

    async def session_string(self):
        return "SESSION"

    async def close(self):
        pass


class ControlBotTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.db, self.api = Database(FakeDB()), Api()
        self.cfg = load_config(good_env())
        self.bot = ControlBot(self.cfg, self.db, self.api, qr_factory=Qr,
                              seal_fn=lambda k, s: "sealed:" + s)

    def message(self, text, sender=None):
        return {"message": {"message_id": 7, "text": text, "chat": {"type": "private"},
                            "from": {"id": sender or self.cfg.admin_id}}}

    def tap(self, data, sender=None):
        return {"callback_query": {"id": "1", "data": data,
                                   "from": {"id": sender or self.cfg.admin_id}}}

    async def test_non_admin_gets_no_response(self):
        await self.bot.handle(self.message("/start", sender=5))
        await self.bot.handle(self.tap("stop", sender=5))
        self.assertEqual(self.api.calls, [])
        self.assertFalse(await self.db.get_setting("stop_all", False))

    async def test_stop_all_persists(self):
        await self.bot.handle(self.tap("stop"))
        other = ControlBot(self.cfg, self.db, self.api)  # a restart
        self.assertTrue(await other.db.get_setting("stop_all"))

    async def test_slot_add_and_confirmed_remove(self):
        await self.db.upsert_target(-1001, {"active": True, "slots": []})
        await self.bot.handle(self.tap("slotadd:-1001"))
        await self.bot.handle(self.message("09:00 PM 10"))
        target = (await self.db.active_targets())[0]
        self.assertEqual(target["slots"], [{"time": "21:00", "count": 10}])
        await self.bot.handle(self.tap("slotask:-1001:21:00"))
        self.assertEqual(len((await self.db.active_targets())[0]["slots"]), 1)
        await self.bot.handle(self.tap("slotdel:-1001:21:00"))
        self.assertEqual((await self.db.active_targets())[0]["slots"], [])

    async def test_2fa_password_is_deleted_and_session_sealed(self):
        await self.bot.handle(self.tap("login"))
        while self.bot.passwords is None:
            await __import__("asyncio").sleep(0)
        await self.bot.handle(self.message("right"))
        await self.bot.login_task
        self.assertIn(7, self.api.deleted)
        self.assertEqual(await self.db.get_setting("userbot_session"), "sealed:SESSION")

    async def test_setbot_refused(self):
        await self.bot.handle(self.message("/setbot 1:abc"))
        self.assertEqual(self.api.deleted, [7])
        self.assertNotIn("1:abc", str(self.api.calls))


if __name__ == "__main__":
    unittest.main()
