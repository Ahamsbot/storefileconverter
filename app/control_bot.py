"""Button admin bot. Answers ADMIN_ID only and stores or delivers no files.

It alone calls getUpdates, with its own token. /setbot is not accepted here.
Needs: kurigram==2.2.28, qrcode[pil] (for QR login).
"""
from __future__ import annotations

import asyncio
import base64
import contextlib
import io
import logging
import os
import signal
import socket
import time
from collections.abc import Callable
from typing import Any

from app.alerts import Alerts
from app.commands import SWITCHES, BadCommand, parse_time, show_time
from app.config import Config, load_config
from app.core.limits import IdleBackoff, sleep_or_stop
from app.core.telegram import BotAPI, TelegramError
from app.models.db import Database
from app.userbot import now, seal

log = logging.getLogger("control_bot")
POLL_S = 30
QR_ROUNDS = 6
QR_WAIT_S = 25
PASSWORD_TRIES = 3
HOME = [("📊 Status", "status")]


class NeedPassword(Exception):
    pass


class QrLogin:
    """MTProto QR login. These are Kurigram internals and are the least tested part of the
    project: if login fails here, use `python -m app.login`."""

    def __init__(self, cfg: Config) -> None:
        self.cfg, self.client = cfg, None

    async def start(self) -> None:
        from pyrogram import Client
        self.client = Client("qr", api_id=self.cfg.api_id, api_hash=self.cfg.api_hash,
                             in_memory=True)
        await self.client.connect()

    async def poll(self) -> tuple[str | None, float]:
        """(login URL, expiry timestamp), or (None, 0) once logged in."""
        from pyrogram import errors, raw
        try:
            result = await self.client.invoke(raw.functions.auth.ExportLoginToken(
                api_id=self.cfg.api_id, api_hash=self.cfg.api_hash, except_ids=[]))
            if isinstance(result, raw.types.auth.LoginTokenMigrateTo):
                result = await self._migrate(result)
        except errors.SessionPasswordNeeded:
            raise NeedPassword from None
        if isinstance(result, raw.types.auth.LoginTokenSuccess):
            await self._signed_in(result.authorization.user.id)
            return None, 0
        token = base64.urlsafe_b64encode(result.token).decode().rstrip("=")
        return f"tg://login?token={token}", float(result.expires)

    async def _migrate(self, moved: Any) -> Any:
        from pyrogram import raw
        from pyrogram.session import Auth, Session
        client = self.client
        await client.session.stop()
        await client.storage.dc_id(moved.dc_id)
        test = await client.storage.test_mode()
        await client.storage.auth_key(await Auth(client, moved.dc_id, test).create())
        client.session = Session(client, moved.dc_id, await client.storage.auth_key(), test)
        await client.session.start()
        return await client.invoke(raw.functions.auth.ImportLoginToken(token=moved.token))

    async def _signed_in(self, user_id: int) -> None:
        await self.client.storage.user_id(user_id)
        await self.client.storage.is_bot(False)

    async def password(self, text: str) -> bool:
        from pyrogram import errors
        try:
            user = await self.client.check_password(text)
        except errors.PasswordHashInvalid:
            return False
        await self._signed_in(user.id)
        return True

    async def session_string(self) -> str:
        return await self.client.export_session_string()

    async def close(self) -> None:
        if self.client:
            with contextlib.suppress(Exception):
                await self.client.disconnect()


def qr_png(url: str) -> bytes:
    import qrcode
    buffer = io.BytesIO()
    qrcode.make(url).save(buffer, format="PNG")
    return buffer.getvalue()


def keys(rows: list[tuple[str, str]], home: bool = True) -> dict:
    buttons = [[{"text": text, "callback_data": data}] for text, data in rows]
    if home:
        buttons.append([{"text": "⬅️ Menu", "callback_data": "menu"}])
    return {"inline_keyboard": buttons}


class ControlBot:
    def __init__(self, cfg: Config, db: Database, api: Any,
                 qr_factory: Callable[[Config], Any] = QrLogin,
                 render: Callable[[str], bytes] = qr_png,
                 seal_fn: Callable[[bytes, str], str] = seal) -> None:
        self.cfg, self.db, self.api = cfg, db, api
        self._qr_factory, self._render, self._seal = qr_factory, render, seal_fn
        self.pending_slot: int | None = None
        self.login_task: asyncio.Task | None = None
        self.scanned = asyncio.Event()
        self.passwords: asyncio.Queue | None = None

    async def say(self, text: str, markup: dict | None = None) -> None:
        await self.api.call("sendMessage", {"chat_id": self.cfg.admin_id, "text": text[:4000],
                                            "reply_markup": markup})

    # ---- incoming ----
    async def handle(self, update: dict) -> None:
        query = update.get("callback_query")
        message = update.get("message")
        sender = (query or message or {}).get("from", {}).get("id")
        if sender != self.cfg.admin_id:
            return  # everyone else gets no response at all
        if query:
            await self.api.call("answerCallbackQuery", {"callback_query_id": query["id"]})
            await self.button(query["data"])
        elif message.get("chat", {}).get("type") == "private":
            await self.text(message)

    async def text(self, message: dict) -> None:
        text = str(message.get("text", "")).strip()
        if self.passwords is not None and text and not text.startswith("/"):
            await self.api.delete_message(self.cfg.admin_id, message["message_id"])
            self.passwords.put_nowait(text)
        elif text.startswith("/setbot"):
            await self.api.delete_message(self.cfg.admin_id, message["message_id"])
            await self.say("Send /setbot only in the userbot account's Saved Messages. "
                           "If that token was real, revoke it in BotFather.")
        elif text == "/stopall":
            await self.button("stop")
        elif text == "/startall":
            await self.button("start_all")
        elif self.pending_slot and not text.startswith("/"):
            await self.add_slot(text)
        else:
            await self.menu()

    async def add_slot(self, text: str) -> None:
        words = text.split()
        try:
            if len(words) != 3 or not words[2].isdigit() or not 1 <= int(words[2]) <= 1000:
                raise BadCommand("send it like: 09:00 PM 10")
            at = parse_time(words[0], words[1])
        except BadCommand as exc:
            return await self.say(f"Not saved: {exc}")
        target = await self.db.targets.find_one({"target_id": self.pending_slot})
        slots = [s for s in target.get("slots", []) if s["time"] != at]
        slots.append({"time": at, "count": int(words[2])})
        await self.db.upsert_target(self.pending_slot,
                                    {"slots": sorted(slots, key=lambda s: s["time"])})
        self.pending_slot = None
        await self.say("Slot saved.", keys([("Slots", "slots")]))

    # ---- menus ----
    async def menu(self) -> None:
        stopped = await self.db.get_setting("stop_all", False)
        rows = HOME + [("🔀 Switches", "features"), ("📥 Sources", "sources"),
                       ("🎯 Targets", "targets"), ("🕘 Slots", "slots"),
                       ("⚠️ Needs review", "review"), ("🔐 Userbot login", "account"),
                       ("▶️ Start all", "start_all") if stopped else ("🛑 Stop all", "stop")]
        await self.say("STOP ALL is active." if stopped else "Menu", keys(rows, home=False))

    async def button(self, data: str) -> None:
        self.pending_slot = None
        action, _, arg = data.partition(":")
        handler = getattr(self, f"on_{action}", None)
        if handler:
            await handler(arg)
        else:
            await self.menu()

    async def on_stop(self, _: str) -> None:
        await self.db.set_setting("stop_all", True)
        await self.say("All new sends are stopped. Redirects keep working.",
                       keys([("▶️ Start all", "start_all")]))

    async def on_start_all(self, _: str) -> None:
        await self.db.set_setting("stop_all", False)
        await self.menu()

    async def on_status(self, _: str) -> None:
        states = ("discovered", "vaulted", "linked", "published", "retry_wait",
                  "needs_review", "dead")
        lines = [f"{s}: {await self.db.batches.count_documents({'state': s})}" for s in states]
        active = await self.db.get_setting("active_bot")
        beat = await self.db.get_setting("userbot_heartbeat")
        age = f"{int((now() - beat).total_seconds())}s ago" if beat else "never"
        lines += [f"unassigned posts: {await self.db.stock(unique=True)}",
                  f"storage bot: {'@' + active['username'] if active else 'not set'}",
                  f"userbot heartbeat: {age}"]
        await self.say("\n".join(lines), keys([("🔄 Refresh", "status")]))

    async def on_features(self, name: str) -> None:
        states = await self.db.get_setting("features", {})
        if name in SWITCHES:
            states = states | {name: not states.get(name, True)}
            await self.db.set_setting("features", states)
        rows = [(f"{'✅' if states.get(s, True) else '❌'} {s}", f"features:{s}")
                for s in SWITCHES]
        await self.say("Tap to switch.", keys(rows))

    async def on_sources(self, name: str) -> None:
        if name and (source := await self.db.sources.find_one({"source_id": name})):
            await self.db.upsert_source(name, {"active": not source.get("active")})
        docs = await self.db.sources.find({}).sort("source_id", 1).to_list()
        rows = [(f"{'▶️' if s.get('active') else '⏸'} {s['source_id']}",
                 f"sources:{s['source_id']}") for s in docs]
        await self.say("Tap to pause or resume." if rows else
                       "No sources. Add with /addsource in Saved Messages.", keys(rows))

    async def on_targets(self, arg: str) -> None:
        if arg and (target := await self.db.targets.find_one({"target_id": int(arg)})):
            order = ("all", "first_last", "none")
            mode = order[(order.index(target.get("notify", "all")) + 1) % 3]
            await self.db.upsert_target(int(arg), {"notify": mode})
        rows = [(f"{t['target_id']}: notify {t.get('notify', 'all')}",
                 f"targets:{t['target_id']}") for t in await self.db.active_targets()]
        await self.say("Tap to change notifications." if rows else
                       "No targets. Add with /addtarget in Saved Messages.", keys(rows))

    async def on_slots(self, _: str) -> None:
        rows = []
        for target in await self.db.active_targets():
            tid = target["target_id"]
            rows += [(f"❌ {tid} {show_time(s['time'])} x{s['count']}",
                      f"slotask:{tid}:{s['time']}") for s in target.get("slots", [])]
            rows.append((f"➕ Add to {tid}", f"slotadd:{tid}"))
        await self.say("Slots (IST). ❌ removes.", keys(rows))

    async def on_slotadd(self, arg: str) -> None:
        self.pending_slot = int(arg)
        await self.say("Send time and count, like: 09:00 PM 10", keys([]))

    async def on_slotask(self, arg: str) -> None:
        await self.say("Remove this slot?",
                       keys([("Yes, remove", f"slotdel:{arg}"), ("No", "slots")]))

    async def on_slotdel(self, arg: str) -> None:
        tid, _, at = arg.partition(":")
        target = await self.db.targets.find_one({"target_id": int(tid)})
        if target:
            await self.db.upsert_target(
                int(tid), {"slots": [s for s in target.get("slots", []) if s["time"] != at]})
        await self.on_slots("")

    async def on_review(self, code: str) -> None:
        if code:
            done = await self.db.retry_review(code)
            await self.say(f"{code}: {'queued again' if done else 'not retried'}")
        docs = await self.db.batches.find(
            {"state": {"$in": ["needs_review", "dead"]}, "taken_down": False}
        ).sort("created_at", -1).limit(8).to_list()
        text = "\n".join(f"{d['code']}: {d.get('last_error', '')[:100]}" for d in docs)
        await self.say(text or "Nothing to review.",
                       keys([(f"🔁 Retry {d['code']}", f"review:{d['code']}") for d in docs]))

    # ---- userbot login ----
    async def on_account(self, _: str) -> None:
        stored = await self.db.get_setting("userbot_session")
        out = await self.db.get_setting("userbot_logged_out", False)
        if stored and not out:
            await self.say("Userbot is logged in.", keys([("Log out", "logoutask")]))
        else:
            await self.say("Userbot has no session from here. QR login needs a second screen.",
                           keys([("Log in with QR", "login")]))

    async def on_logoutask(self, _: str) -> None:
        await self.say("Log the userbot out? Ingest and takedown stop until you log in again.",
                       keys([("Yes, log out", "logout"), ("No", "menu")]))

    async def on_logout(self, _: str) -> None:
        await self.db.set_setting("logout_requested", True)
        await self.say("Logout requested. The running userbot will do it.", keys([]))

    async def on_scanned(self, _: str) -> None:
        self.scanned.set()

    async def on_logincancel(self, _: str) -> None:
        if self.login_task:
            self.login_task.cancel()
        await self.say("Login cancelled.", keys([]))

    async def on_login(self, _: str) -> None:
        if self.login_task and not self.login_task.done():
            return await self.say("A login is already running.")
        self.login_task = asyncio.create_task(self.login())

    async def login(self) -> None:
        qr = self._qr_factory(self.cfg)
        try:
            await qr.start()
            if not await self._scan(qr):
                return await self.say("QR login timed out.", keys([("Try again", "login")]))
            session = await qr.session_string()
            await self.db.set_setting("userbot_session", self._seal(self.cfg.token_key, session))
            await self.db.set_setting("userbot_logged_out", False)
            await self.db.set_setting("logout_requested", False)
            await self.say("Logged in. The userbot will start within a minute.", keys([]))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.error("QR login failed: %s", type(exc).__name__)
            await self.say(f"QR login failed ({type(exc).__name__}). Use: python -m app.login")
        finally:
            self.passwords = None
            await qr.close()

    async def _scan(self, qr: Any) -> bool:
        shown = None
        try:
            for _ in range(QR_ROUNDS):
                self.scanned.clear()
                url, expires = await qr.poll()
                if url is None:
                    return True
                if shown:
                    await self.api.delete_message(self.cfg.admin_id, shown)
                sent = await self.api.call("sendPhoto", {
                    "chat_id": self.cfg.admin_id, "protect_content": True,
                    "caption": "Telegram → Settings → Devices → Link Desktop Device",
                    "reply_markup": keys([("✅ I scanned it", "scanned"),
                                          ("Cancel", "logincancel")], home=False)},
                    photo=self._render(url))
                shown = sent["message_id"]
                wait = min(QR_WAIT_S, max(5.0, expires - time.time()))
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self.scanned.wait(), wait)
            return False
        except NeedPassword:
            self.passwords = asyncio.Queue()
            for left in range(PASSWORD_TRIES, 0, -1):
                await self.say(f"Send your 2FA password ({left} tries). It is deleted at once.")
                password = await asyncio.wait_for(self.passwords.get(), 120)
                if await qr.password(password):
                    return True
            return False
        finally:
            if shown:
                with contextlib.suppress(TelegramError):
                    await self.api.delete_message(self.cfg.admin_id, shown)

    # ---- loop ----
    async def run(self, stop: asyncio.Event) -> None:
        idle = IdleBackoff()
        offset = await self.db.get_setting("control_offset", 0)
        while not stop.is_set():
            try:
                updates = await self.api.call("getUpdates", {
                    "offset": offset, "timeout": POLL_S,
                    "allowed_updates": ["message", "callback_query"]})
            except TelegramError as exc:
                log.warning("getUpdates failed: %s", exc)
                await sleep_or_stop(idle.next_delay(), stop)
                continue
            idle.reset()
            for update in updates:
                offset = update["update_id"] + 1
                await self.db.set_setting("control_offset", offset)  # before: never replay
                try:
                    await self.handle(update)
                except Exception as exc:
                    log.error("update failed: %s", type(exc).__name__)


async def main() -> None:
    import aiohttp

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    cfg, stop = load_config(), asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop.set)
    db = Database.connect(cfg.mongo_uri, cfg.mongo_db)
    await db.ensure_indexes()
    await db.ensure_salt(cfg.salt_fingerprint)
    owner = f"{socket.gethostname()}:{os.getpid()}"
    while (fence := await db.acquire_lock("control_bot", owner, cfg.lease_ttl_s, now())) is None:
        if await sleep_or_stop(cfg.heartbeat_s, stop):
            return

    async def keep() -> None:
        while not await sleep_or_stop(cfg.heartbeat_s, stop):
            try:
                held = await db.renew_lock("control_bot", owner, fence, cfg.lease_ttl_s, now())
            except Exception:
                log.exception("heartbeat failed")
                held = False
            if not held:
                stop.set()

    keeper = asyncio.create_task(keep())
    try:
        async with aiohttp.ClientSession() as http:
            bot = ControlBot(cfg, db, BotAPI(http, cfg.control_bot_token))
            job = asyncio.create_task(bot.run(stop))
            watcher = asyncio.create_task(Alerts(cfg, db, http, bot.say).run(stop))
            stopper = asyncio.create_task(stop.wait())
            await asyncio.wait([job, stopper], return_when=asyncio.FIRST_COMPLETED)
            for task in (stopper, job, watcher):
                task.cancel()
            await asyncio.gather(stopper, job, watcher, return_exceptions=True)
    finally:
        stop.set()
        keeper.cancel()
        await db.release_lock("control_bot", owner, fence)
        await db.close()


if __name__ == "__main__":
    asyncio.run(main())
