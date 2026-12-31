"""Entry point: python -m app.supervisor

Runs each component as its own process (they share only MongoDB), restarts a crashed one
with growing delays, and answers the host's health check on GET /.
"""
from __future__ import annotations

import asyncio
import contextlib
import importlib.util
import json
import logging
import signal
import sys

from app.config import Config, load_config
from app.core.limits import sleep_or_stop
from app.models.db import Database

log = logging.getLogger("supervisor")
COMPONENTS = ("userbot", "publisher", "forwarder", "control_bot")
MAX_DELAY_S = 300
STABLE_S = 300  # a child that lived this long starts again from a short delay
STOP_TIMEOUT_S = 30


class Child:
    def __init__(self, name: str, argv: list[str]) -> None:
        self.name, self.argv = name, argv
        self.process: asyncio.subprocess.Process | None = None
        self.restarts = 0

    @property
    def running(self) -> bool:
        return self.process is not None and self.process.returncode is None

    async def keep_running(self, stop: asyncio.Event, base_delay_s: float = 1) -> None:
        loop, delay = asyncio.get_running_loop(), base_delay_s
        while not stop.is_set():
            started = loop.time()
            try:
                self.process = await asyncio.create_subprocess_exec(*self.argv)
            except OSError:
                log.exception("cannot start %s", self.name)
            else:
                ended = asyncio.create_task(self.process.wait())
                stopping = asyncio.create_task(stop.wait())
                await asyncio.wait([ended, stopping], return_when=asyncio.FIRST_COMPLETED)
                stopping.cancel()
                if stop.is_set():
                    await self._terminate()
                    await ended
                    return
                log.warning("%s exited with code %s", self.name, ended.result())
            if loop.time() - started >= STABLE_S:
                delay = base_delay_s
            self.restarts += 1
            if await sleep_or_stop(delay, stop):
                return
            delay = min(MAX_DELAY_S, delay * 2)

    async def _terminate(self) -> None:
        if not self.running:
            return
        with contextlib.suppress(ProcessLookupError):
            self.process.terminate()
        try:
            await asyncio.wait_for(self.process.wait(), STOP_TIMEOUT_S)
        except TimeoutError:
            log.error("%s did not stop; killing it", self.name)
            self.process.kill()


def components() -> list[Child]:
    return [Child(name, [sys.executable, "-m", f"app.{name}"]) for name in COMPONENTS
            if importlib.util.find_spec(f"app.{name}")]


async def serve_health(children: list[Child], port: int) -> asyncio.Server:
    """200 while anything is running, so one broken part does not restart all of them."""

    async def answer(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            async with asyncio.timeout(5):
                request = (await reader.readline()).split()
                if len(request) < 2 or request[0] not in (b"GET", b"HEAD"):
                    return
                state = {c.name: {"running": c.running, "restarts": c.restarts}
                         for c in children}
                if request[1] != b"/":
                    status, body = "404 Not Found", b""
                else:
                    ok = any(c.running for c in children)
                    status = "200 OK" if ok else "503 Service Unavailable"
                    body = json.dumps(state).encode()
                head = (f"HTTP/1.1 {status}\r\nContent-Type: application/json\r\n"
                        f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n").encode()
                writer.write(head + (body if request[0] == b"GET" else b""))
                await writer.drain()
        except (TimeoutError, OSError, ValueError):
            pass
        finally:
            writer.close()

    return await asyncio.start_server(answer, "0.0.0.0", port)


async def check_salt(cfg: Config) -> None:
    """Refuse to start anything when SALT does not match the database."""
    db = Database.connect(cfg.mongo_uri, cfg.mongo_db)
    try:
        await db.ensure_indexes()
        await db.ensure_salt(cfg.salt_fingerprint)
    finally:
        await db.close()


async def supervise(children: list[Child], port: int, stop: asyncio.Event) -> None:
    server = await serve_health(children, port)
    try:
        await asyncio.gather(*(child.keep_running(stop) for child in children))
    finally:
        server.close()
        await server.wait_closed()


async def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    cfg, stop = load_config(), asyncio.Event()
    await check_salt(cfg)
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop.set)
    await supervise(components(), cfg.port, stop)


if __name__ == "__main__":
    asyncio.run(main())
