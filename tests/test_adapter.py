"""Reply wording here is invented on purpose: the adapter must not depend on it."""
import unittest
from types import SimpleNamespace as NS

from tests.fakemongo import FakeDB  # must come before app imports
from app import adapter as ad
from app.core.limits import Pacer
from app.core.telegram import UserClient
from app.models.db import Database

LINK = "https://t.me/MyBot?start=dF8x"
BATCH = {"vault_channel_id": -1001234567, "vault_msg_ids": [40, 41, 42]}
SINGLE = {"vault_channel_id": -1001234567, "vault_msg_ids": [40]}


class Raw:
    """Answers each thing we send with the next scripted group of replies."""

    def __init__(self, *script):
        self.script, self.sent, self.next_id, self.user = list(script), [], 100, None

    def _reply(self, sent):
        self.next_id += 1
        mine = NS(id=self.next_id)
        self.sent.append(sent)
        for item in self.script.pop(0) if self.script else []:
            self.next_id += 1
            fields = {"text": item} if isinstance(item, str) else item
            self.user.route(NS(**{"id": self.next_id, "chat": NS(id=7), **fields}))
        return mine

    async def send_message(self, chat_id, text, **_):
        return self._reply(text)

    async def copy_message(self, to, source, mid, caption=None):
        return self._reply(f"copy {mid}")

    async def get_chat(self, username):
        return NS(id=7)


class AdapterTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.db = Database(FakeDB())

    def bot(self, *script):
        self.raw = Raw(*script)
        self.raw.user = UserClient(self.raw, reply_params=lambda mid: mid)
        return ad.StorageBot(self.raw.user, self.db, 7, "@mybot", Pacer(0),
                             timeout_s=0.05, quiet_s=0.02, hard_s=0.5)

    async def test_single_ignores_processing_message(self):
        bot = self.bot([], ["working...", f"done {LINK}"])
        self.assertEqual(await bot.make_link(SINGLE), "dF8x")
        self.assertEqual(self.raw.sent, ["copy 40", "/link"])

    async def test_batch(self):
        bot = self.bot(["one?"], ["two?"], [f"3 items, 40 to 42 {LINK}"])
        self.assertEqual(await bot.make_link(BATCH), "dF8x")
        self.assertEqual(self.raw.sent[1:], ["https://t.me/c/1234567/40",
                                             "https://t.me/c/1234567/42"])

    async def test_batch_wrong_count(self):
        bot = self.bot(["one?"], ["two?"], [f"2 items, 40 to 42 {LINK}"])
        with self.assertRaises(ad.LinkError):
            await bot.make_link(BATCH)

    async def test_silence_and_other_urls_fail(self):
        for script in ([], [["x https://t.me/OtherBot?start=a"]],
                       [[f"{LINK} or https://perm.example/abc"]]):
            with self.assertRaises(ad.LinkError):
                await self.bot([], *script).make_link(SINGLE)

    async def test_halts_after_three_failures(self):
        for _ in range(3):
            with self.assertRaises(ad.LinkError):
                await self.bot().make_link(SINGLE)
        bot = self.bot()
        with self.assertRaises(ad.StorageBotHalted):
            await bot.make_link(SINGLE)
        self.assertEqual(self.raw.sent, [])

    def test_link_in_button_and_share_button(self):
        buttons = [[NS(url=LINK)], [NS(url="https://t.me/share/url?url=" + LINK)]]
        message = NS(text="ready", reply_markup=NS(inline_keyboard=buttons))
        self.assertEqual(ad.find_payload(message, "MyBot"), "dF8x")

    async def test_payload_delivery(self):
        video = {"text": None, "video": NS(file_unique_id="u1")}
        bot = self.bot([video, "will be deleted soon"])
        self.assertEqual(ad.file_ids(await bot.test_payload("MyBot", "dF8x")), ["u1"])
        with self.assertRaises(ad.LinkError):
            await self.bot(["please join first"]).test_payload("MyBot", "dF8x")

    def test_payload_with_equals_and_trailing_underscore(self):
        self.assertEqual(ad.find_payload(NS(text="https://t.me/MyBot?start=abc=123_"), "MyBot"),
                         "abc=123_")


if __name__ == "__main__":
    unittest.main()
