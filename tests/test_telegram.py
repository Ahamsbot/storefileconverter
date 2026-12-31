import asyncio
import unittest
from types import SimpleNamespace

from app.core import telegram as tg

TOKEN = "123:SECRET"


class FakeResponse:
    def __init__(self, status, data):
        self.status, self.data = status, data

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        return None

    async def json(self, content_type=None):
        return self.data


class FakeSession:
    def __init__(self, outcome):
        self.outcome, self.calls = outcome, []

    def post(self, url, **body):
        self.calls.append((url, body))
        if isinstance(self.outcome, Exception):
            raise self.outcome
        return FakeResponse(*self.outcome)


class BotTests(unittest.IsolatedAsyncioTestCase):
    async def fails(self, outcome, error):
        bot = tg.BotAPI(FakeSession(outcome), TOKEN)
        with self.assertRaises(error) as ctx:
            await bot.send_text(-100, "x", {})
        self.assertNotIn("SECRET", str(ctx.exception) + repr(bot))
        return ctx.exception

    async def test_error_classes(self):
        flood = await self.fails((429, {"ok": False, "error_code": 429,
                                        "parameters": {"retry_after": 7}}), tg.FloodWaitError)
        self.assertEqual(flood.seconds, 7)
        await self.fails((401, {"ok": False, "error_code": 401}), tg.BotDead)
        await self.fails((400, {"ok": False, "error_code": 400}), tg.Rejected)
        await self.fails((502, None), tg.Ambiguous)
        await self.fails(ConnectionRefusedError(), tg.NotSent)
        await self.fails(RuntimeError(f"url bot{TOKEN}"), tg.Ambiguous)

    async def test_copy_keeps_buttons(self):
        session = FakeSession((200, {"ok": True, "result": {"message_id": 5}}))
        keyboard = tg.build_keyboard("https://d.com/go/a",
                                     {"text": "More", "url": "https://d.com", "color": "red"})
        self.assertEqual(await tg.BotAPI(session, TOKEN).copy_message(1, 2, 3, keyboard), 5)
        rows = session.calls[0][1]["json"]["reply_markup"]["inline_keyboard"]
        self.assertEqual([r[0]["style"] for r in rows], ["primary", "danger"])


class HelperTests(unittest.TestCase):
    def test_button_url(self):
        bots = {"MyStoreBot"}
        self.assertTrue(tg.validate_button_url("https://t.me/mychannel", bots))
        for bad in ("http://a.com", "https://t.me/mystorebot?start=x",
                    "https://www.telegram.me/MyStoreBot", "https://mystorebot.t.me"):
            with self.assertRaises(ValueError):
                tg.validate_button_url(bad, bots)

    def test_translate(self):
        class RPCError(Exception):
            pass

        class FloodWait(RPCError):
            value = 12

        class ChatForwardsRestricted(RPCError):
            pass

        self.assertEqual(tg.translate(FloodWait()).seconds, 12)
        self.assertIsInstance(tg.translate(ChatForwardsRestricted()), tg.ProtectedContent)
        self.assertIsInstance(tg.translate(OSError()), tg.Ambiguous)
        bug = KeyError("x")
        self.assertIs(tg.translate(bug), bug)


def msg(mid, chat=7, text=""):
    return SimpleNamespace(id=mid, chat=SimpleNamespace(id=chat), text=text)


class RawClient:
    def __init__(self):
        self.user = None

    async def send_message(self, chat_id, text):
        for reply in (msg(3, text="stale"), msg(11, 99), msg(11, text="wait"),
                      msg(11, text="done")):
            self.user.route(reply)
        return msg(10)


class ConversationTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        raw = RawClient()
        self.user = raw.user = tg.UserClient(raw)

    async def test_routes_filters_and_keeps_latest_edit(self):
        async with self.user.conversation(7) as conv:
            await conv.send("/link")
            replies = await conv.collect(quiet_s=0.02, hard_s=1)
        self.assertEqual([m.text for m in replies], ["done"])

    async def test_timeout(self):
        async with self.user.conversation(7) as conv:
            with self.assertRaises(tg.ReplyTimeout):
                await conv.next(0.01)

    async def test_one_conversation_per_bot(self):
        order = []

        async def talk(name):
            async with self.user.conversation(7):
                order.append(name + "+")
                await asyncio.sleep(0.01)
                order.append(name + "-")

        await asyncio.gather(talk("a"), talk("b"))
        self.assertEqual(order, ["a+", "a-", "b+", "b-"])

    async def test_download_bytes_none_raises_rejected(self):
        async def download_media(*_, **__):
            return None

        user = tg.UserClient(SimpleNamespace(download_media=download_media))
        with self.assertRaises(tg.Rejected):
            await user.download_bytes("file_id")

    async def test_message_utc(self):
        from datetime import datetime, timedelta, timezone
        naive = datetime(2026, 1, 1, 12, 0)
        aware = datetime(2026, 1, 1, 17, 30, tzinfo=timezone(timedelta(hours=5, minutes=30)))
        self.assertEqual(tg.message_utc(SimpleNamespace(date=naive)),
                         datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc))
        self.assertEqual(tg.message_utc(SimpleNamespace(date=aware)),
                         datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc))
        self.assertIsNone(tg.message_utc(SimpleNamespace(date=None)))


if __name__ == "__main__":
    unittest.main()
