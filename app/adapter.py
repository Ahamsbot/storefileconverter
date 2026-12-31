"""The only module that talks to the storage bot. Bot wording is never matched.

Replies are accepted by what they contain: a start link for the active bot and, for a
batch, the message count and the first and last vault IDs. Everything else fails closed.
FloodWaitError, NotSent, Ambiguous and LoggedOut pass through to the caller.
"""
from __future__ import annotations

import asyncio
import re
from typing import Any
from urllib.parse import parse_qs, urlsplit

from app.config import (FETCH_FIRST_S, FETCH_QUIET_S, FETCH_TIMEOUT_S, LINK_TIMEOUT_S,
                        STORAGE_BOT_FAIL_LIMIT)
from app.core.limits import Pacer
from app.core.telegram import ReplyTimeout, UserClient
from app.models.db import Database

_URL = re.compile(r"(?:https?://|(?<![\w./])t\.me/)[^\s<>\"'`]+", re.IGNORECASE)
_START = re.compile(r"(?:https?://)?(?:t\.me|telegram\.me|telegram\.dog)/(\w+)"
                    r"\?start=([A-Za-z0-9_=-]{1,64})", re.IGNORECASE)


class LinkError(Exception):
    """Mark the batch needs_review and keep raw_reply."""

    def __init__(self, reason: str, raw_reply: str = "") -> None:
        super().__init__(reason)
        self.reason, self.raw_reply = reason, raw_reply


class StorageBotHalted(Exception):
    """Too many failures in a row: stop link work and alert the admin."""


def _text(message: Any) -> str:
    return str(getattr(message, "text", None) or getattr(message, "caption", None) or "")


def urls_in(message: Any) -> list[str]:
    found = [u.rstrip(".,;:!?)]}*_~|") if "?start=" not in u else u.rstrip(".,;:!?)]}*~|")
             for u in _URL.findall(_text(message))]
    for name in ("entities", "caption_entities"):
        found += [e.url for e in getattr(message, name, None) or [] if getattr(e, "url", None)]
    markup = getattr(message, "reply_markup", None)
    for row in getattr(markup, "inline_keyboard", None) or []:
        found += [b.url for b in row if getattr(b, "url", None)]
    return found


def find_payload(message: Any, username: str) -> str | None:
    """The start payload, None if there is no link, LinkError if the reply is suspicious."""
    payloads, others = set(), []
    for url in urls_in(message):
        parts = urlsplit(url if "://" in url else "https://" + url)
        is_telegram = (parts.hostname or "") in ("t.me", "telegram.me", "telegram.dog")
        if is_telegram and parts.path == "/share/url":  # share button around the same link
            url = parse_qs(parts.query).get("url", [""])[0]
        elif is_telegram and parts.path.startswith("/c/"):  # vault range in a batch result
            continue
        match = _START.fullmatch(url)
        if match and match[1].lower() == username.lower():
            payloads.add(match[2])
        else:
            others.append(url)
    if not payloads:
        return None
    if others or len(payloads) > 1:
        raise LinkError("unexpected extra URL (is Permanent Link turned on?)", _text(message))
    return payloads.pop()


def post_link(channel_id: int, msg_id: int) -> str:
    return f"https://t.me/c/{str(channel_id).removeprefix('-100')}/{msg_id}"


def media_of(message: Any) -> Any:
    """The photo or video, including a video sent as a file; otherwise None."""
    document = getattr(message, "document", None)
    if document and not str(getattr(document, "mime_type", "") or "").startswith("video/"):
        document = None
    return getattr(message, "photo", None) or getattr(message, "video", None) or document


def file_ids(messages: list[Any]) -> list[str]:
    """file_unique_id of each photo or video, in order."""
    media = (media_of(m) for m in messages)
    return [item.file_unique_id for item in media if item]


class StorageBot:
    def __init__(self, user: UserClient, db: Database, bot_id: int, username: str,
                 pacer: Pacer, timeout_s: float = LINK_TIMEOUT_S,
                 quiet_s: float = FETCH_QUIET_S, hard_s: float = FETCH_TIMEOUT_S) -> None:
        self.user, self.db, self.pacer = user, db, pacer
        self.bot_id, self.username = bot_id, username.lstrip("@")
        self._timeout_s, self._quiet_s, self._hard_s = timeout_s, quiet_s, hard_s

    async def _halted(self) -> bool:
        doc = await self.db.meta.find_one({"_id": "storage_bot_failures"})
        return bool(doc) and doc["value"] >= STORAGE_BOT_FAIL_LIMIT

    async def make_link(self, batch: dict) -> str:
        """Returns the start payload, to be stored as it is."""
        ids, vault = batch["vault_msg_ids"], batch["vault_channel_id"]
        if not ids or any(a >= b for a, b in zip(ids, ids[1:])):
            raise ValueError("vault_msg_ids must be non-empty and increasing")
        if await self._halted():
            raise StorageBotHalted("resume after checking the storage bot")
        try:
            flow = self._single if len(ids) == 1 else self._batch
            payload = await flow(vault, ids)
        except LinkError:
            await self.db.storage_bot_result(False)
            raise
        await self.db.storage_bot_result(True)
        return payload

    async def _wait(self, conv: Any, accept: Any, last: list[str]) -> Any:
        """First reply for which accept() is true, within one overall timeout."""
        loop = asyncio.get_running_loop()
        end = loop.time() + self._timeout_s
        while True:
            try:
                message = await conv.next(max(0.0, end - loop.time()))
            except ReplyTimeout:
                raise LinkError("no usable reply in time", last[-1] if last else "") from None
            last.append(_text(message))
            if accept(message):
                return message

    async def _single(self, vault: int, ids: list[int]) -> str:
        async with self.user.conversation(self.bot_id) as conv:
            await self.pacer.wait()
            file = await conv.send_copy(vault, ids[0])
            await self.pacer.wait()
            command = await conv.send("/link", reply_to=file.id)

            def has_link(message: Any) -> bool:  # processing messages have none
                answered = getattr(message, "reply_to_message_id", None)
                return (message.id > command.id and answered in (None, file.id, command.id)
                        and find_payload(message, self.username) is not None)

            return find_payload(await self._wait(conv, has_link, []), self.username)

    async def _batch(self, vault: int, ids: list[int]) -> str:
        last: list[str] = []
        async with self.user.conversation(self.bot_id) as conv:
            await self.pacer.wait()
            command = await conv.send("/batch")
            prompt = await self._wait(conv, lambda m: m.id > command.id, last)
            self._no_link_yet(prompt)
            seen = _text(prompt)
            await self.pacer.wait()
            first = await conv.send(post_link(vault, ids[0]))
            # The bot may send a new prompt or edit the old one.
            second = await self._wait(
                conv, lambda m: m.id > first.id or (m.id == prompt.id and _text(m) != seen),
                last)
            self._no_link_yet(second)
            await self.pacer.wait()
            end = await conv.send(post_link(vault, ids[-1]))
            result = await self._wait(
                conv, lambda m: find_payload(m, self.username) is not None
                and (m.id > end.id or m.id in (prompt.id, second.id)), last)
        numbers = set(re.findall(r"\d+", _START.sub(" ", _text(result))))
        if not {str(len(ids)), str(ids[0]), str(ids[-1])} <= numbers:
            raise LinkError("batch count or range does not match", _text(result))
        return find_payload(result, self.username)

    def _no_link_yet(self, message: Any) -> None:
        if find_payload(message, self.username) is not None:
            raise LinkError("link arrived before both messages were given", _text(message))

    async def test_payload(self, username: str, payload: str) -> list[Any]:
        """Opens a link as a user would and returns the photos and videos delivered.

        Join gates and ads are never bypassed: they raise LinkError for the admin.
        """
        bot_id = await self.user.resolve_id(username)
        async with self.user.conversation(bot_id) as conv:
            await self.pacer.wait()
            await conv.send(f"/start {payload}")
            try:
                replies = await conv.collect(self._quiet_s, self._hard_s, media_of, FETCH_FIRST_S)
            except ReplyTimeout as exc:
                raise LinkError(str(exc)) from None
        media = [m for m in replies if file_ids([m])]
        if not media:
            raise LinkError("no files delivered (join gate, ad step or dead link)",
                            "\n".join(_text(m) for m in replies))
        return media
