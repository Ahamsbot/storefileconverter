"""DB channel posts, sent with the clone's token (send methods only, never getUpdates).

The publisher never resends a post whose outcome is unknown. It parks the batch, and
reconcile() (run by the userbot, which can read channel history) settles it.
"""
from __future__ import annotations

import asyncio
import contextlib
import html
import logging
import os
import re
import signal
import socket
from collections.abc import Callable
from datetime import timedelta
from typing import Any

from app.adapter import urls_in
from app.config import Config, load_config
from app.core.cloudflare import link_url
from app.core.limits import IdleBackoff, RateLimiter, sleep_or_stop
from app.core.telegram import (Ambiguous, BotAPI, BotDead, FloodWaitError, NotSent, Rejected,
                               build_keyboard, message_utc, validate_button_url)
from app.models.db import Database
from app.userbot import now, unseal

log = logging.getLogger("publisher")
CALL_TO_ACTION = "Click to the button and watch"
UNRESOLVED = "send unresolved"
BLOCKED_WAIT_S = 300
DEFER_S = 600
HISTORY = 200
_LINKS = re.compile(
    r"(?:https?://|tg://|www\.)\S+|@\w{4,}"
    r"|\b(?:[\w-]+\.)+(?:com|net|org|in|me|io|xyz|co|link|info)\b(?:/\S*)?", re.IGNORECASE)


def post_text(caption: str) -> str:
    """First three non-empty lines without links, escaped, then the call to action."""
    lines = [" ".join(_LINKS.sub("", line).split())[:300] for line in caption.splitlines()]
    top = [html.escape(line, quote=False) for line in lines if line][:3]
    return "\n".join(top) + "\n\n" + CALL_TO_ACTION if top else CALL_TO_ACTION


class Publisher:
    def __init__(self, cfg: Config, db: Database, http: Any, limiter: RateLimiter,
                 owner: str, bot_api: Callable[[Any, str], Any] = BotAPI,
                 open_token: Callable[[bytes, str], str] = unseal) -> None:
        self.cfg, self.db, self.http, self.limiter, self.owner = cfg, db, http, limiter, owner
        self._bot_api, self._open = bot_api, open_token

    async def _enabled(self) -> bool:
        if await self.db.get_setting("stop_all", False):
            return False
        return (await self.db.get_setting("features", {})).get("db_publish", True)

    async def keyboard(self, batch: dict, username: str) -> dict:
        url = link_url(await self.db.get_setting("permalink", True),
                       await self.db.get_setting("domain", self.cfg.public_domain),
                       batch["code"], username, batch["start_payload"])
        second = None
        if (await self.db.get_setting("features", {})).get("second_button", True):
            second = await self.db.get_setting("button")
        if second:
            names = set(await self.db.get_setting("bot_usernames", [])) | {username}
            try:
                validate_button_url(second["url"], names)
            except ValueError:
                log.warning("second button points at a storage bot; left out")
                second = None
        return build_keyboard(url, second)

    async def _send(self, api: Any, batch: dict, keyboard: dict) -> int:
        chat, text = self.cfg.db_channel_id, post_text(batch.get("original_caption", ""))
        if batch.get("thumb"):
            try:
                return await api.send_photo(chat, bytes(batch["thumb"]), text, keyboard)
            except Rejected as exc:  # rejected means not sent, so a text post is safe
                if not re.search("photo|image", str(exc), re.IGNORECASE):
                    raise
        return await api.send_text(chat, text, keyboard)

    async def publish_one(self) -> float | None:
        """Seconds to wait before the next call, or None when there is nothing to do."""
        active = await self.db.get_setting("active_bot")
        if not active or not await self._enabled():
            return None
        ready = {"$or": [{"state": {"$in": ["linked", "publishing"]}},
                         {"state": "retry_wait", "resume_state": "linked",
                          "retry_at": {"$lte": now()}}],
                 "taken_down": False, "lease_until": {"$lte": now()}}
        if not await self.db.batches.count_documents(ready):
            return None
        permit = await self.limiter.try_send(self.cfg.db_channel_id, now(), capped=False)
        if not permit.ok:
            return permit.wait_s
        batch = await self.db.claim_batch("publish", self.owner, self.cfg.lease_ttl_s, now())
        if not batch:
            return None
        if batch.get("db_channel_msg_id"):  # sent earlier; only the state was not saved
            await self.db.advance(batch, published_at=now())
            return 0
        if batch["bot_generation"] < active["generation"]:  # wait for the link rebuild
            await self.db.flood_wait(batch, DEFER_S, now())
            return 0
        try:
            api = self._bot_api(self.http, self._open(self.cfg.token_key, active["token"]))
            keyboard = await self.keyboard(batch, active["username"])
            if not await self.db.begin_publish(batch, now()):
                await self.db.needs_review(batch, UNRESOLVED)
                return 0
            msg_id = await self._send(api, batch, keyboard)
        except Ambiguous:
            await self.db.needs_review(batch, UNRESOLVED)
        except FloodWaitError as exc:
            await self.db.clear_publish_intent(batch)
            await self.limiter.penalize(self.cfg.db_channel_id, exc.seconds, now())
            await self.db.flood_wait(batch, exc.seconds, now())
            return exc.seconds
        except (BotDead, Rejected, NotSent) as exc:
            await self.db.clear_publish_intent(batch)
            text = str(exc)
            if isinstance(exc, BotDead) or " 403 " in text or "chat not found" in text:
                await self.db.release(batch)  # the bot is the problem, not this batch
                await self.db.set_setting("publisher_blocked", text[:300])
                return BLOCKED_WAIT_S
            await self.db.fail(batch, text, now())
        except Exception as exc:
            log.error("publish of %s failed: %s", batch["code"], type(exc).__name__)
            await self.db.fail(batch, type(exc).__name__, now())
        else:
            await self.db.record_post(batch["code"], msg_id)
            await self.db.advance(batch, published_at=now())
            await self.db.set_setting("publisher_blocked", None)
        return 0

    async def run(self, stop: asyncio.Event) -> None:
        idle = IdleBackoff()
        while not stop.is_set():
            try:
                wait = await self.publish_one()
            except Exception:
                log.exception("publish step failed")
                wait = None
            if wait is None:
                wait = idle.next_delay()
            else:
                idle.reset()
            await sleep_or_stop(wait, stop)


async def reconcile(cfg: Config, db: Database, user: Any) -> bool:
    """Settles unresolved sends from DB channel history. Runs in the userbot process."""
    query = {"state": "needs_review", "last_error": UNRESOLVED, "taken_down": False}
    batch = await db.batches.find_one(query)
    # Give a slow request time to land before deciding that it never did.
    if not batch or not batch.get("send_intent"):
        return False
    sent_at = batch["send_intent"]["at"]
    if now() - sent_at < timedelta(minutes=2):
        return False
    history = await user.recent(cfg.db_channel_id, HISTORY)
    marks = (f"/go/{batch['code']}", f"?start={batch['start_payload']}")
    found = next((m for m in history if any(u.endswith(marks) for u in urls_in(m))), None)
    oldest = message_utc(history[-1]) if history else None
    if found:
        change = {"state": "published", "published_at": sent_at, "db_channel_msg_id": found.id,
                  "send_intent": None}
    elif len(history) < HISTORY or (oldest is not None and oldest < sent_at):
        change = {"state": "linked", "send_intent": None}  # history covers it: never sent
    else:
        change = {"last_error": "send unresolved and too old to verify: check the DB channel"}
    await db.batches.update_one({"code": batch["code"], "state": "needs_review"},
                                {"$set": change})
    return True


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
    while (fence := await db.acquire_lock("publisher", owner, cfg.lease_ttl_s, now())) is None:
        if await sleep_or_stop(cfg.heartbeat_s, stop):
            return

    async def keep() -> None:
        while not await sleep_or_stop(cfg.heartbeat_s, stop):
            try:
                held = await db.renew_lock("publisher", owner, fence, cfg.lease_ttl_s, now())
            except Exception:
                log.exception("heartbeat failed")
                held = False
            if not held:
                stop.set()

    keeper = asyncio.create_task(keep())
    limiter = RateLimiter(db, cfg.global_sends_per_min, cfg.target_sends_per_min,
                          cfg.target_daily_cap, cfg.tz)
    try:
        async with aiohttp.ClientSession() as http:
            await Publisher(cfg, db, http, limiter, owner).run(stop)
    finally:
        stop.set()
        keeper.cancel()
        await db.release_lock("publisher", owner, fence)
        await db.close()


if __name__ == "__main__":
    asyncio.run(main())
