import unittest
from types import SimpleNamespace as NS

from tests.fakemongo import FakeDB  # noqa: F401  (makes pymongo importable)
from app import promo
from app.adapter import file_ids
from app.core.telegram import UserClient


async def select(flags, first=True, last=False):
    async def is_promo(item):
        return flags[item] == "p"

    return await promo.select_files(list(range(len(flags))), is_promo, first, last, True)


class PromoTests(unittest.IsolatedAsyncioTestCase):
    async def test_rules(self):
        self.assertEqual(await select("prr"), [1, 2])
        self.assertEqual(await select("rp"), [0])  # rescue: promo came last
        self.assertEqual(await select("rrr", first=False, last=True), [0, 1])
        self.assertEqual(await select("prr", last=True), [1, 2])

    def test_caption_and_saved_promo(self):
        allowed = ["premium on @examplebot"]
        self.assertTrue(promo.caption_allowed("Buy from @examplebot", allowed))
        self.assertFalse(promo.caption_allowed("x" * 80 + " @examplebot", allowed))
        saved = [{"hash": "00ff00ff00ff00ff", "caption": "join our channel"}]
        self.assertTrue(promo.matches_saved("", "00ff00ff00ff00fe", True, saved))
        self.assertFalse(promo.matches_saved("join our channel", None, False, saved))

    def test_video_document_counts(self):
        items = [NS(document=NS(mime_type="video/x-matroska", file_unique_id="a")),
                 NS(document=NS(mime_type="application/pdf", file_unique_id="b"))]
        self.assertEqual(file_ids(items), ["a"])

    async def test_please_wait_text_does_not_end_collect(self):
        user = UserClient(None)
        loop_reply = lambda i, t: NS(id=i, chat=NS(id=7), text=t)
        async with user.conversation(7) as conv:
            import asyncio
            conv.push(loop_reply(1, "wait"))
            asyncio.get_running_loop().call_later(0.06, conv.push, loop_reply(2, "file"))
            found = await conv.collect(0.02, 1, lambda m: m.text == "file", 0.3)
        self.assertEqual([m.id for m in found], [1, 2])


if __name__ == "__main__":
    unittest.main()
