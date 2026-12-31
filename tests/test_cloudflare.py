"""The fake API runs the real SQL on SQLite, the engine D1 is built on."""
import sqlite3
import unittest
from pathlib import Path

from app.core import cloudflare as cf

CODE = "abcDEF123456"
SCHEMA = Path(__file__).resolve().parents[1] / "worker" / "schema.sql"


class Response:
    def __init__(self, status=200, data=None, headers=None, text=""):
        self.status, self.data, self.headers, self.body = status, data, headers or {}, text

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        return None

    async def json(self, content_type=None):
        return self.data

    async def text(self):
        return self.body


class Session:
    def __init__(self):
        self.db = sqlite3.connect(":memory:")
        self.db.row_factory = sqlite3.Row
        self.db.executescript(SCHEMA.read_text())
        self.queued, self.posts, self.page = [], 0, Response()

    def post(self, url, json, headers):
        self.posts += 1
        if self.queued:
            return self.queued.pop(0)
        rows = [dict(r) for r in self.db.execute(json["sql"], json["params"])]
        return Response(data={"success": True, "result": [{"results": rows}]})

    def get(self, url, allow_redirects):
        return self.page


async def no_sleep(_):
    return None


class CloudflareTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.session = Session()
        self.d1 = cf.D1(self.session, "acc", "db", "SECRET", sleep=no_sleep)

    async def test_link_lifecycle_and_stale_writer(self):
        await self.d1.put_link(CODE, "new", 2)
        with self.assertRaises(cf.CloudflareError):
            await self.d1.put_link(CODE, "old", 1)
        self.assertEqual((await self.d1.get_link(CODE))["payload"], "new")
        self.assertEqual(await self.d1.count_links(), 1)
        await self.d1.delete_link(CODE)
        self.assertEqual(await self.d1.count_links(), 0)

    async def test_active_never_goes_back(self):
        await self.d1.set_active("FirstBot", 1)
        await self.d1.set_active("SecondBot", 1)
        await self.d1.set_active("ThirdBot", 2)
        with self.assertRaises(cf.CloudflareError):
            await self.d1.set_active("FirstBot", 1)

    async def test_retry_is_bounded(self):
        self.session.queued = [Response(503, {}) for _ in range(5)]
        with self.assertRaises(cf.CloudflareError):
            await self.d1.count_links()
        self.assertEqual(self.session.posts, cf.ATTEMPTS)

    async def test_auth_error_not_retried_and_token_hidden(self):
        self.session.queued = [Response(403, {})]
        with self.assertRaises(cf.CloudflareAuthError) as ctx:
            await self.d1.count_links()
        self.assertEqual(self.session.posts, 1)
        self.assertNotIn("SECRET", str(ctx.exception) + repr(self.d1))

    async def test_redirect_and_health(self):
        good = "https://t.me/MyBot?start=abc"
        self.session.page = Response(302, headers={"Location": good})
        args = (self.session, "d.example.com", CODE, "MyBot", "abc")
        self.assertEqual(await cf.check_redirect(*args), (True, "ok"))
        self.session.page = Response(503)
        self.assertFalse((await cf.check_redirect(*args))[0])
        self.session.page = Response(200, text="ok")
        self.assertTrue(await cf.domain_healthy(self.session, "d.example.com"))

    def test_link_url(self):
        self.assertEqual(cf.link_url(True, "d.example.com", CODE, "MyBot", "p"),
                         f"https://d.example.com/go/{CODE}")
        self.assertEqual(cf.link_url(False, "d.example.com", CODE, "MyBot", "p"),
                         "https://t.me/MyBot?start=p")
        with self.assertRaises(ValueError):
            cf.link_url(True, "d.example.com/x", CODE, "MyBot", "p")


if __name__ == "__main__":
    unittest.main()
