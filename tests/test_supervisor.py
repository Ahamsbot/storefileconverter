import asyncio
import sys
import unittest

from tests.fakemongo import FakeDB  # noqa: F401  (makes pymongo importable)
from app import supervisor as sv


def child(code: str) -> sv.Child:
    return sv.Child("x", [sys.executable, "-c", code])


async def get(port: int, path: str) -> bytes:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    writer.write(f"GET {path} HTTP/1.1\r\n\r\n".encode())
    data = await reader.read()
    writer.close()
    return data


class SupervisorTests(unittest.IsolatedAsyncioTestCase):
    async def test_crashed_child_is_restarted(self):
        item, stop = child("raise SystemExit(1)"), asyncio.Event()
        task = asyncio.create_task(item.keep_running(stop, base_delay_s=0.01))
        async with asyncio.timeout(10):
            while item.restarts < 2:
                await asyncio.sleep(0.02)
        stop.set()
        await task

    async def test_stop_terminates_child_and_health(self):
        item, stop = child("import time; time.sleep(60)"), asyncio.Event()
        server = await sv.serve_health([item], 0)
        port = server.sockets[0].getsockname()[1]
        self.assertIn(b"503", await get(port, "/"))
        task = asyncio.create_task(item.keep_running(stop))
        async with asyncio.timeout(10):
            while not item.running:
                await asyncio.sleep(0.02)
        self.assertIn(b"200 OK", await get(port, "/"))
        self.assertIn(b"404", await get(port, "/env"))
        stop.set()
        async with asyncio.timeout(10):
            await task
        self.assertFalse(item.running)
        server.close()

    def test_only_existing_components(self):
        names = [c.name for c in sv.components()]
        self.assertEqual(names[:3], ["userbot", "publisher", "forwarder"])


if __name__ == "__main__":
    unittest.main()
