"""Telegram access: Bot API sends for the clone bot, and a thin Kurigram userbot wrapper.

No retries happen here. Every failure is one of the exceptions below, so the caller knows
whether a message may already exist:
    FloodWaitError, Rejected, NotSent  -> nothing was sent, safe to try later
    Ambiguous                          -> may have been sent, check history first
Needs: kurigram==2.2.28, aiohttp. Never call getUpdates with the clone token.
"""
from __future__ import annotations

import asyncio
import json
import random
from collections.abc import Awaitable, Callable
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlsplit


class TelegramError(Exception):
    pass


class FloodWaitError(TelegramError):
    def __init__(self, seconds: int) -> None:
        super().__init__(f"flood wait {seconds}s")
        self.seconds = seconds


class Rejected(TelegramError):
    """Telegram answered with an error."""


class BotDead(Rejected):
    """Clone token invalid or bot deleted: raise an alert."""


class NotSent(TelegramError):
    """The request never left this machine."""


class Ambiguous(TelegramError):
    pass


class ProtectedContent(Rejected):
    """Protected chat. It is never bypassed."""


class LoggedOut(TelegramError):
    pass


class ReplyTimeout(TelegramError):
    pass


# ---------------------------------------------------------------- buttons
STYLES = {"blue": "primary", "green": "success", "red": "danger"}


def validate_button_url(url: str, bot_usernames: set[str]) -> str:
    """https only, and never a direct link to the storage bot (pass old names too)."""
    parts = urlsplit(url.strip())
    host = (parts.hostname or "").rstrip(".")
    if parts.scheme != "https" or not host:
        raise ValueError("URL must start with https://")
    bots = {name.lstrip("@").lower() for name in bot_usernames}
    telegram = {"t.me", "telegram.me", "telegram.dog"}
    first = parts.path.strip("/").split("/")[0].lower()
    subdomain = any(host == f"{bot}.{domain}" for bot in bots for domain in telegram)
    if (host.removeprefix("www.") in telegram and first in bots) or subdomain:
        raise ValueError("direct link to the storage bot is not allowed")
    return url.strip()


def build_keyboard(watch_url: str, second: dict | None = None) -> dict:
    rows = [[{"text": "▶️ Watch Now", "url": watch_url, "style": "primary"}]]
    if second:
        rows.append([{"text": second["text"], "url": second["url"],
                      "style": STYLES[second.get("color", "green")]}])
    return {"inline_keyboard": rows}


# ---------------------------------------------------------------- Bot API
def _not_sent_errors() -> tuple[type[BaseException], ...]:
    try:
        import aiohttp
    except ModuleNotFoundError:
        return (ConnectionRefusedError,)
    return (aiohttp.ClientConnectorError, ConnectionRefusedError)


class BotAPI:
    def __init__(self, session: Any, token: str, timeout_s: float = 60) -> None:
        self._session, self._timeout_s = session, timeout_s
        self._base = f"https://api.telegram.org/bot{token}/"
        self._not_sent = _not_sent_errors()

    def __repr__(self) -> str:
        return "BotAPI(<token hidden>)"

    async def call(self, method: str, params: dict, photo: bytes | None = None) -> Any:
        params = {k: v for k, v in params.items() if v is not None}
        if photo is None:
            body: dict = {"json": params}
        else:
            import aiohttp
            form = aiohttp.FormData()
            for key, value in params.items():
                form.add_field(key, value if isinstance(value, str) else json.dumps(value))
            form.add_field("photo", photo, filename="thumb.jpg", content_type="image/jpeg")
            body = {"data": form}
        try:
            async with asyncio.timeout(self._timeout_s):
                async with self._session.post(self._base + method, **body) as response:
                    status = response.status
                    data = await response.json(content_type=None)
        except self._not_sent:
            raise NotSent(f"{method}: could not connect") from None
        except Exception as exc:  # the text of exc may contain the URL with the token
            raise Ambiguous(f"{method}: {type(exc).__name__}") from None
        if isinstance(data, dict) and data.get("ok"):
            return data["result"]
        data = data if isinstance(data, dict) else {}
        code = data.get("error_code", status)
        text = f"{method}: {code} {data.get('description', '')}"
        if code == 429:
            raise FloodWaitError(int(data.get("parameters", {}).get("retry_after", 30)))
        if code == 401:
            raise BotDead(text)
        if code >= 500 or not data:
            raise Ambiguous(text)
        raise Rejected(text)

    async def get_me(self) -> dict:
        return await self.call("getMe", {})

    async def admin_rights(self, chat_id: int) -> dict:
        """Returns the bot's member record; raises Rejected if it is not an admin."""
        me = await self.get_me()
        member = await self.call("getChatMember", {"chat_id": chat_id, "user_id": me["id"]})
        if member.get("status") not in ("administrator", "creator"):
            raise Rejected(f"bot is not admin in {chat_id}")
        return member

    async def send_text(self, chat_id: int, html: str, keyboard: dict,
                        silent: bool = False) -> int:
        result = await self.call("sendMessage", {
            "chat_id": chat_id, "text": html, "parse_mode": "HTML", "reply_markup": keyboard,
            "disable_notification": silent, "link_preview_options": {"is_disabled": True}})
        return result["message_id"]

    async def send_photo(self, chat_id: int, photo: bytes | str, html: str, keyboard: dict,
                         silent: bool = False) -> int:
        params = {"chat_id": chat_id, "caption": html, "parse_mode": "HTML",
                  "reply_markup": keyboard, "disable_notification": silent}
        if isinstance(photo, str):
            result = await self.call("sendPhoto", {**params, "photo": photo})
        else:
            result = await self.call("sendPhoto", params, photo=photo)
        return result["message_id"]

    async def copy_message(self, chat_id: int, from_chat_id: int, message_id: int,
                           keyboard: dict, silent: bool = False) -> int:
        result = await self.call("copyMessage", {
            "chat_id": chat_id, "from_chat_id": from_chat_id, "message_id": message_id,
            "reply_markup": keyboard, "disable_notification": silent})
        return result["message_id"]

    async def delete_message(self, chat_id: int, message_id: int) -> None:
        await self.call("deleteMessage", {"chat_id": chat_id, "message_id": message_id})


# ---------------------------------------------------------------- userbot
_LOGGED_OUT = {"AuthKeyUnregistered", "AuthKeyDuplicated", "SessionRevoked",
               "SessionExpired", "UserDeactivated", "UserDeactivatedBan"}


def translate(exc: Exception) -> Exception:
    """Map Kurigram errors by class name. Unknown programming errors pass through."""
    names = {cls.__name__ for cls in type(exc).__mro__}
    if names & {"FloodWait", "SlowmodeWait"}:
        return FloodWaitError(int(exc.value))
    if names & _LOGGED_OUT:
        return LoggedOut(type(exc).__name__)
    if "ChatForwardsRestricted" in names:
        return ProtectedContent("protected content")
    if names & {"InternalServerError", "ServiceUnavailable"}:
        return Ambiguous(type(exc).__name__)
    if "RPCError" in names:
        return Rejected(f"{type(exc).__name__}: {exc}")
    if isinstance(exc, (TimeoutError, OSError)):
        return Ambiguous(type(exc).__name__)
    return exc


class Conversation:
    """One exchange with a bot. The queue is registered before anything is sent."""

    def __init__(self, user: "UserClient", chat_id: int) -> None:
        self.user, self.chat_id = user, chat_id
        self._queue: asyncio.Queue = asyncio.Queue(maxsize=2000)
        self._floor: int | None = None  # id of our first message; older ones are stale
        self.overflow = False

    async def __aenter__(self) -> "Conversation":
        self._lock = self.user._chat_locks.setdefault(self.chat_id, asyncio.Lock())
        await self._lock.acquire()
        self.user._open[self.chat_id] = self
        return self

    async def __aexit__(self, *_: object) -> None:
        self.user._open.pop(self.chat_id, None)
        self._lock.release()

    def push(self, message: Any) -> None:
        try:
            self._queue.put_nowait(message)
        except asyncio.QueueFull:
            self.overflow = True

    def _sent(self, message: Any) -> Any:
        if self._floor is None:
            self._floor = message.id
        return message

    async def send(self, text: str, reply_to: int | None = None) -> Any:
        return self._sent(await self.user.send_text(self.chat_id, text, reply_to))

    async def send_copy(self, from_chat_id: int, message_id: int) -> Any:
        return self._sent(await self.user.copy(self.chat_id, from_chat_id, message_id))

    async def next(self, timeout_s: float) -> Any:
        """Next new or edited message from the bot."""
        try:
            async with asyncio.timeout(timeout_s):
                while True:
                    message = await self._queue.get()
                    if self._floor is None or message.id > self._floor:
                        if self.overflow:
                            raise Rejected("too many replies")
                        return message
        except TimeoutError:
            raise ReplyTimeout(f"no reply in {timeout_s:g}s") from None

    async def collect(self, quiet_s: float, hard_s: float,
                      is_file: Callable[[Any], Any] | None = None,
                      first_s: float | None = None) -> list[Any]:
        """All replies until quiet_s of silence after the first file (any reply when
        is_file is None). Before that it waits first_s. Raises if still busy at hard_s."""
        loop = asyncio.get_running_loop()
        end = loop.time() + hard_s
        found: dict[int, Any] = {}
        have_file = False
        while True:
            left = end - loop.time()
            window = quiet_s if have_file else (first_s or hard_s)
            try:
                if left <= 0:
                    raise ReplyTimeout("hard limit")
                message = await self.next(min(left, window))
            except ReplyTimeout:
                if found and (left > window or not have_file):
                    return [found[i] for i in sorted(found)]
                raise ReplyTimeout("replies still arriving at the hard limit" if found
                                   else "no reply") from None
            found[message.id] = message  # an edit replaces the earlier version
            have_file = have_file or is_file is None or bool(is_file(message))


class UserClient:
    def __init__(self, raw: Any, timeout_s: float = 60,
                 reply_params: Callable[[int], Any] | None = None) -> None:
        self.raw, self._timeout_s = raw, timeout_s
        self._reply_params = reply_params
        self._open: dict[int, Conversation] = {}
        self._chat_locks: dict[int, asyncio.Lock] = {}

    @classmethod
    def create(cls, api_id: int, api_hash: str, session_string: str) -> "UserClient":
        """Call from inside the running event loop."""
        asyncio.get_running_loop()
        from pyrogram import Client, filters
        from pyrogram.handlers import EditedMessageHandler, MessageHandler
        from pyrogram.types import ReplyParameters

        raw = Client("userbot", api_id=api_id, api_hash=api_hash, session_string=session_string,
                     in_memory=True, sleep_threshold=0)  # 0: every FloodWait reaches us
        user = cls(raw, reply_params=lambda mid: ReplyParameters(message_id=mid))

        async def route(_: Any, message: Any) -> None:
            user.route(message)

        private = filters.private & filters.incoming
        raw.add_handler(MessageHandler(route, private), group=-10)
        raw.add_handler(EditedMessageHandler(route, private), group=-10)
        return user

    def route(self, message: Any) -> None:
        conversation = self._open.get(message.chat.id)
        if conversation:
            conversation.push(message)

    def conversation(self, chat_id: int) -> Conversation:
        return Conversation(self, chat_id)

    async def _run(self, action: Callable[[], Awaitable[Any]]) -> Any:
        try:
            async with asyncio.timeout(self._timeout_s):
                return await action()
        except Exception as exc:
            mapped = translate(exc)
            if mapped is exc:
                raise
            raise mapped from None

    async def start(self) -> None:
        await self._run(self.raw.start)

    async def stop(self) -> None:
        await self.raw.stop()

    async def resolve_id(self, username: str) -> int:
        return (await self._run(lambda: self.raw.get_chat(username))).id

    async def messages(self, chat_id: int, ids: list[int]) -> list[Any]:
        """Existing messages only. At most 200 ids per call."""
        if not ids or len(ids) > 200:
            raise ValueError("1 to 200 ids")
        found = await self._run(lambda: self.raw.get_messages(chat_id, ids))
        return [m for m in found if not getattr(m, "empty", False)]

    async def recent(self, chat_id: int, limit: int = 50) -> list[Any]:
        """Newest first; used to reconcile an ambiguous send."""
        async def read() -> list[Any]:
            return [m async for m in self.raw.get_chat_history(chat_id, limit=limit)]
        return await self._run(read)

    async def send_text(self, chat_id: int, text: str, reply_to: int | None = None) -> Any:
        extra = {}
        if reply_to is not None:
            extra["reply_parameters"] = self._reply_params(reply_to)
        return await self._run(lambda: self.raw.send_message(chat_id, text, **extra))

    async def forward_hidden(self, to_chat: int, from_chat: int, ids: list[int]) -> list[int]:
        """One request: no "forwarded from", no captions, albums stay. Returns new ids."""
        randoms = [random.randrange(-2 ** 63, 2 ** 63) for _ in ids]

        async def act() -> list[int]:
            from pyrogram import raw
            result = await self.raw.invoke(raw.functions.messages.ForwardMessages(
                from_peer=await self.raw.resolve_peer(from_chat), id=ids,
                to_peer=await self.raw.resolve_peer(to_chat), random_id=randoms,
                drop_author=True, drop_media_captions=True))
            new = {u.random_id: u.id for u in result.updates
                   if type(u).__name__ == "UpdateMessageID"}
            if any(r not in new for r in randoms):
                raise Ambiguous("forward result is incomplete")
            return [new[r] for r in randoms]

        return await self._run(act)

    async def copy(self, to_chat: int, from_chat: int, message_id: int,
                   caption: str | None = None) -> Any:
        """caption None keeps the original, "" removes it."""
        return await self._run(
            lambda: self.raw.copy_message(to_chat, from_chat, message_id, caption=caption))

    async def copy_album(self, to_chat: int, from_chat: int, first_id: int,
                         captions: list[str]) -> list[Any]:
        """One caption per item, "" for none."""
        return await self._run(lambda: self.raw.copy_media_group(
            to_chat, from_chat, first_id, captions=captions))

    async def delete(self, chat_id: int, ids: list[int]) -> None:
        await self._run(lambda: self.raw.delete_messages(chat_id, ids))

    async def download_bytes(self, media: Any) -> bytes:
        buffer = await self._run(lambda: self.raw.download_media(media, in_memory=True))
        if buffer is None:
            raise Rejected("media could not be downloaded")
        return bytes(buffer.getbuffer())


def message_utc(message: Any) -> datetime | None:
    """UTC timestamp of a Telegram message; treats naive datetimes as UTC."""
    stamp = getattr(message, "date", None)
    if stamp is None:
        return None
    return stamp.replace(tzinfo=timezone.utc) if stamp.tzinfo is None else stamp.astimezone(timezone.utc)
