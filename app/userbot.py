"""Ingest pipeline: discover -> fetch -> vault copy -> storage link -> D1 row.

Publishing is publisher.py's job. One userbot runs at a time (lease lock "userbot"),
and it is the only writer to the vaults.
Needs: cryptography (for sealed secrets in MongoDB), kurigram, aiohttp.
"""
from __future__ import annotations

import asyncio
import base64
import contextlib
import hashlib
import hmac
import logging
import os
import re
import signal
import socket
from collections import Counter
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlsplit

from app.adapter import LinkError, StorageBot, StorageBotHalted, media_of, urls_in
from app.config import (FETCH_FIRST_S, FETCH_QUIET_S, FETCH_TIMEOUT_S, FLOOD_EXTRA_S,
                        Config, load_config)
from app.core.cloudflare import D1
from app.core.limits import IdleBackoff, Pacer, sleep_or_stop
from app.core.telegram import (FloodWaitError, LoggedOut, ProtectedContent, ReplyTimeout,
                               UserClient)
from app.models.db import Database
from app.promo import caption_allowed, image_hash, matches_saved, select_files

log = logging.getLogger("userbot")
ALPHABET = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
SCAN_CHUNK = 100
FWD_BATCH = 20
FLOOD_RETRIES = 12
PENDING_LIMIT = 100  # discovery pauses for a source that already has this many waiting


class LostLease(Exception):
    pass


def now() -> datetime:
    return datetime.now(timezone.utc)


def seal(key: bytes, text: str) -> str:
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    nonce = os.urandom(12)
    return base64.b64encode(nonce + AESGCM(key).encrypt(nonce, text.encode(), None)).decode()


def unseal(key: bytes, sealed: str) -> str:
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    raw = base64.b64decode(sealed)
    return AESGCM(key).decrypt(raw[:12], raw[12:], None).decode()


def batch_ids(salt: str, source_id: str, bot: str, payload: str) -> tuple[str, str]:
    """(code, source_hash). Both are stable for the same source link."""
    source_hash = hashlib.sha256(f"v1|{source_id}|{bot}|{payload}".encode()).hexdigest()
    number = int.from_bytes(hmac.new(salt.encode(), source_hash.encode(),
                                     hashlib.sha256).digest(), "big")
    chars = []
    for _ in range(43):
        number, rest = divmod(number, 62)
        chars.append(ALPHABET[rest])
    return "".join(reversed(chars))[:12], source_hash


def bot_links(message: Any) -> list[tuple[str, str]]:
    """(bot username, payload) from text, entities and buttons, without repeats."""
    found: dict[tuple[str, str], None] = {}
    for url in urls_in(message):
        parts = urlsplit(url if "://" in url else "https://" + url)
        name = parts.path.strip("/")
        match = re.fullmatch(r"start=([A-Za-z0-9_=-]{1,64})", parts.query)
        if (parts.hostname in ("t.me", "telegram.me", "telegram.dog") and match
                and name.lower().endswith("bot") and "/" not in name):
            found[(name.lower(), match[1])] = None
    return list(found)


def parse_post_link(link: str) -> tuple[int | str, int]:
    match = re.fullmatch(r"(?:https://)?t\.me/(c/)?(\w+)/(\d+)", link.strip())
    if not match or (match[1] and not match[2].isdigit()):
        raise ValueError("expected https://t.me/<channel>/<id> or https://t.me/c/<id>/<id>")
    chat = int(f"-100{match[2]}") if match[1] else match[2]
    return chat, int(match[3])


def is_media(message: Any) -> bool:
    return media_of(message) is not None


def chunks(kept: list[Any], limit: int = FWD_BATCH) -> list[list[list[Any]]]:
    """Requests of up to `limit` files; each is a list of albums and single files."""
    groups: list[list[Any]] = []
    for message in kept:
        group = getattr(message, "media_group_id", None)
        if group and groups and getattr(groups[-1][0], "media_group_id", None) == group:
            groups[-1].append(message)
        else:
            groups.append([message])
    result: list[list[list[Any]]] = []
    size = limit
    for group in groups:
        if size + len(group) > limit:
            result.append([])
            size = 0
        result[-1].append(group)
        size += len(group)
    return result


class Worker:
    def __init__(self, cfg: Config, db: Database, user: UserClient, d1: D1,
                 owner: str) -> None:
        self.cfg, self.db, self.user, self.d1, self.owner = cfg, db, user, d1, owner
        self.pacer = Pacer(cfg.request_delay_s)
        self.wake = asyncio.Event()  # set by live channel events
        self._turn = 0
        self._ids: dict[str, int] = {}
        self.jobs: list[Any] = []  # extra units of work, e.g. link rebuild

    async def enabled(self, switch: str) -> bool:
        if await self.db.get_setting("stop_all", False):
            return False
        return (await self.db.get_setting("features", {})).get(switch, True)

    async def _resolve(self, username: str) -> int:
        """Cached: repeated username lookups quickly cause FloodWait."""
        key = username.lower()
        if key not in self._ids:
            self._ids[key] = await self.user.resolve_id(username)
        return self._ids[key]

    # ---- discovery ----
    async def discover(self, source: dict) -> int:
        """Scans one chunk of one source. Returns how many new batches were added."""
        if not source.get("rights_confirmed") or not source.get("active"):
            return 0
        live = source["mode"] == "live"
        if not await self.enabled("ingest_live" if live else "ingest_backfill"):
            return 0
        sid = source["source_id"]
        if await self.db.batches.count_documents(
                {"source_id": sid, "state": "discovered"}) >= PENDING_LIMIT:
            return 0
        chat, first = parse_post_link(source["from_post_link"])
        start = max(first, source.get("last_processed_msg_id", 0) + 1)
        if live:
            newest = await self.user.recent(chat, 1)
            end = newest[0].id if newest else 0
        else:
            end = parse_post_link(source["to_post_link"])[1]
        if start > end:
            return 0
        end = min(end, start + SCAN_CHUNK - 1)
        added = 0
        for message in await self.user.messages(chat, list(range(start, end + 1))):
            if getattr(message, "has_protected_content", False):
                log.warning("source %s post %s is protected; skipped", sid, message.id)
            else:
                added += await self._add_links(source, message)
            await self.db.mark_processed(sid, message.id)
        await self.db.mark_processed(sid, end)
        return added

    async def _add_links(self, source: dict, message: Any) -> int:
        added, thumb = 0, None
        for bot, payload in bot_links(message):
            code, source_hash = batch_ids(self.cfg.salt, source["source_id"], bot, payload)
            if await self.db.get_batch(code):
                continue
            thumb = thumb or await self._thumbnail(message)
            added += await self.db.add_batch(
                code, source_hash, now(), source_id=source["source_id"],
                source_msg_id=message.id, bot=bot, payload=payload,
                vault_channel_id=source["vault_channel_id"], vault_msg_ids=[], thumb=thumb,
                original_caption=str(message.caption or message.text or ""))
        return added

    async def _thumbnail(self, message: Any) -> bytes | None:
        video = getattr(message, "video", None) or getattr(message, "document", None)
        media = getattr(message, "photo", None) or (video.thumbs[-1] if video and
                                                    getattr(video, "thumbs", None) else None)
        if not media:
            return None
        try:
            return await self.user.download_bytes(media.file_id)
        except (FloodWaitError, LoggedOut):
            raise
        except Exception as exc:  # a post without a picture is still publishable
            log.warning("thumbnail failed: %s", type(exc).__name__)
            return None

    # ---- shared claim handling ----
    async def _keep_lease(self, batch: dict) -> None:
        while True:
            await asyncio.sleep(self.cfg.heartbeat_s)
            if not await self.db.renew_lease(batch, self.cfg.lease_ttl_s, now()):
                return

    async def _process(self, stage: str, action: Any, source_id: str | None = None) -> bool:
        batch = await self.db.claim_batch(stage, self.owner, self.cfg.lease_ttl_s, now(),
                                          source_id)
        if not batch:
            return False
        keeper = asyncio.create_task(self._keep_lease(batch))
        try:
            await action(batch)
        except asyncio.CancelledError:
            await self.db.release(batch)
            raise
        except FloodWaitError as exc:
            await self.db.flood_wait(batch, exc.seconds, now())
        except LinkError as exc:
            await self.db.needs_review(batch, exc.reason, exc.raw_reply)
        except ProtectedContent:
            await self.db.needs_review(batch, "protected content is never bypassed")
        except StorageBotHalted:
            await self.db.release(batch)
            return False
        except LoggedOut:
            await self.db.release(batch)
            raise
        except LostLease:
            log.warning("lost lease on %s", batch["code"])
        except Exception as exc:
            log.exception("%s failed for %s", stage, batch["code"])
            await self.db.fail(batch, f"{type(exc).__name__}: {exc}", now())
        finally:
            keeper.cancel()
        return True

    async def _save(self, batch: dict, **fields: Any) -> None:
        if not await self.db.save_progress(batch, **fields):
            raise LostLease

    # ---- fetch and vault ----
    async def fetch(self, batch: dict) -> None:
        vault = batch["vault_channel_id"]
        if batch.get("vault_msg_ids"):  # partial copy from an earlier attempt: start clean
            await self.user.delete(vault, batch["vault_msg_ids"])
            await self._save(batch, vault_msg_ids=[])
        caption = await self.db.get_setting("vault_caption", "")
        chat = await self._resolve(batch["bot"])
        async with self.user.conversation(chat) as conv:
            await self.pacer.wait()
            sent = await conv.send(f"/start {batch['payload']}")
            try:
                replies = await conv.collect(FETCH_QUIET_S, FETCH_TIMEOUT_S, is_media,
                                             FETCH_FIRST_S)
            except ReplyTimeout as exc:
                raise LinkError(f"fetch incomplete: {exc}") from None
            if any(getattr(m, "has_protected_content", False) for m in replies):
                raise ProtectedContent("source files are protected")
            media = [m for m in replies if is_media(m)]
            kept = await self._select(media)
            if not kept:
                text = "\n".join(str(getattr(m, "text", None) or "") for m in replies)
                raise LinkError("no usable photo or video (join gate, ad step, or every "
                                "file skipped as promo)", text)
            sizes = Counter(getattr(m, "media_group_id", None) for m in media)
            saved: list[int] = []
            for request in chunks(kept):
                if not caption:  # up to 20 files in one request, far fewer flood waits
                    ids = [m.id for group in request for m in group]
                    saved += await self._patiently(
                        lambda: self.user.forward_hidden(vault, chat, ids))
                    await self._save(batch, vault_msg_ids=saved)
                    continue
                for group in request:
                    album = len(group) > 1 and len(group) == sizes[group[0].media_group_id]
                    if album:
                        copies = await self._patiently(lambda: self.user.copy_album(
                            vault, chat, group[0].id, [caption] + [""] * (len(group) - 1)))
                        saved += [m.id for m in copies]
                    else:
                        for message in group:
                            copy = await self._patiently(
                                lambda: self.user.copy(vault, chat, message.id, caption))
                            saved.append(copy.id)
                    await self._save(batch, vault_msg_ids=saved)
        if saved != list(range(saved[0], saved[0] + len(saved))):
            raise RuntimeError("someone else posted in the vault during the copy")
        if not await self.db.advance(batch):
            raise LostLease
        await self._clean(chat, [sent.id] + [m.id for m in replies])

    async def _patiently(self, action: Any) -> Any:
        """A flood wait means nothing was sent, so wait and repeat only that request."""
        for attempt in range(FLOOD_RETRIES):
            await self.pacer.wait()
            try:
                return await action()
            except FloodWaitError as exc:
                if exc.seconds > 3600 or attempt == FLOOD_RETRIES - 1:
                    raise
                log.warning("flood wait %ss", exc.seconds)
                await asyncio.sleep(exc.seconds + FLOOD_EXTRA_S)

    async def _clean(self, chat: int, ids: list[int]) -> None:
        """Empties the file bot chat after success; failure here never fails the batch."""
        try:
            for i in range(0, len(ids), 100):
                await self.user.delete(chat, ids[i:i + 100])
        except Exception as exc:
            log.warning("could not clean the file bot chat: %s", type(exc).__name__)

    async def _select(self, media: list[Any]) -> list[Any]:
        whitelist = await self.db.get_setting("whitelist", [])
        promos = await self.db.get_setting("promos", [])

        async def is_promo(message: Any) -> bool:
            text = str(getattr(message, "caption", None) or "")
            if not caption_allowed(text, whitelist):
                return True
            photo = getattr(message, "photo", None)
            digest = None
            if photo and any(p.get("hash") for p in promos):
                try:
                    digest = image_hash(await self.user.download_bytes(photo.file_id))
                except (FloodWaitError, LoggedOut):
                    raise
                except Exception as exc:
                    log.warning("promo image hash failed: %s", type(exc).__name__)
            return matches_saved(text, digest, bool(photo), promos)

        return await select_files(
            media, is_promo, await self.db.get_setting("skip_first", True),
            await self.db.get_setting("skip_last", False),
            await self.db.get_setting("rescue_first", True))

    # ---- storage link ----
    async def storage_bot(self, active: dict) -> StorageBot:
        bot_id = await self._resolve(active["username"])
        return StorageBot(self.user, self.db, bot_id, active["username"], self.pacer)

    async def link_one(self) -> bool:
        active = await self.db.get_setting("active_bot")
        if not active or await self.db.get_setting("stop_all", False):
            return False
        bot = await self.storage_bot(active)

        async def action(batch: dict) -> None:
            payload = await bot.make_link(batch)
            await self.d1.put_link(batch["code"], payload, active["generation"])  # D1 first
            if not await self.db.advance(batch, start_payload=payload,
                                         bot_generation=active["generation"]):
                raise LostLease

        return await self._process("link", action)

    # ---- loop ----
    async def step(self) -> bool:
        """One unit of work. Sources take turns."""
        worked = await self.link_one()
        for job in self.jobs:
            worked |= await job()
        sources = await self.db.active_sources()
        if sources:
            source = sources[self._turn % len(sources)]
            self._turn += 1
            worked |= bool(await self.discover(source))
            live = source["mode"] == "live"
            if await self.enabled("ingest_live" if live else "ingest_backfill"):
                worked |= await self._process("fetch", self.fetch, source["source_id"])
        return worked

    async def run(self, stop: asyncio.Event) -> None:
        idle = IdleBackoff()
        while not stop.is_set():
            await self.db.bury_stuck(now())
            try:
                worked = await self.step()
            except FloodWaitError as exc:
                await sleep_or_stop(exc.seconds + 15, stop)
                continue
            except LoggedOut:
                await self.db.set_setting("userbot_logged_out", True)
                raise
            except Exception:
                log.exception("step failed")
                worked = False
            if worked:
                idle.reset()
                continue
            self.wake.clear()
            waits = [asyncio.create_task(stop.wait()), asyncio.create_task(self.wake.wait())]
            await asyncio.wait(waits, timeout=idle.next_delay(),
                               return_when=asyncio.FIRST_COMPLETED)
            for task in waits:
                task.cancel()


async def current_session(db: Database, cfg: Config) -> str | None:
    """The stored session wins. After a logout the env session is no longer used."""
    sealed = await db.get_setting("userbot_session")
    if sealed:
        return unseal(cfg.token_key, sealed)
    if await db.get_setting("logged_out_by_admin", False):
        return None
    return cfg.userbot_session


async def logout_if_asked(db: Database, user: UserClient) -> bool:
    if not await db.get_setting("logout_requested", False):
        return False
    try:
        await user._run(user.raw.log_out)
    except LoggedOut:
        pass
    await db.set_setting("logout_requested", False)
    await db.set_setting("userbot_session", None)
    await db.set_setting("logged_out_by_admin", True)
    raise LoggedOut("logged out by admin")


async def warm_peer_cache(user: UserClient) -> None:
    """A session string carries no chat list, so private channel IDs are unknown to
    Kurigram after a restart until the dialogs have been read once."""
    try:
        async for _ in user.raw.get_dialogs():
            pass
    except Exception as exc:  # start anyway; chats are also learned from new updates
        log.warning("could not read the chat list: %s", type(exc).__name__)


def listen_live(worker: Worker) -> None:
    """A channel post only wakes the loop; the gap fill does the reading."""
    from pyrogram import filters
    from pyrogram.handlers import MessageHandler

    async def on_post(_: Any, __: Any) -> None:
        worker.wake.set()

    worker.user.raw.add_handler(MessageHandler(on_post, filters.channel), group=5)


async def hold_lock(db: Database, cfg: Config, owner: str, fence: int,
                    stop: asyncio.Event) -> None:
    """Renews the process lease and writes the heartbeat that alerts watch."""
    while not await sleep_or_stop(cfg.heartbeat_s, stop):
        try:
            held = await db.renew_lock("userbot", owner, fence, cfg.lease_ttl_s, now())
            if held:
                await db.set_setting("userbot_heartbeat", now())
        except Exception:
            log.exception("heartbeat failed")
            held = False
        if not held:
            log.error("process lock lost; stopping")
            stop.set()
            return


async def main() -> None:
    import aiohttp

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    cfg, stop = load_config(), asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):  # not available on Windows
            loop.add_signal_handler(sig, stop.set)
    db = Database.connect(cfg.mongo_uri, cfg.mongo_db)
    await db.ensure_indexes()
    await db.ensure_salt(cfg.salt_fingerprint)
    owner = f"{socket.gethostname()}:{os.getpid()}"
    while (fence := await db.acquire_lock("userbot", owner, cfg.lease_ttl_s, now())) is None:
        log.info("another userbot holds the lock; waiting")
        if await sleep_or_stop(cfg.heartbeat_s, stop):
            return
    keeper = asyncio.create_task(hold_lock(db, cfg, owner, fence, stop))
    while not (session_string := await current_session(db, cfg)):
        await db.set_setting("userbot_logged_out", True)
        log.info("no session: log in from the control bot or run python -m app.login")
        if await sleep_or_stop(cfg.heartbeat_s, stop):
            keeper.cancel()
            await db.release_lock("userbot", owner, fence)
            await db.close()
            return
    user = UserClient.create(cfg.api_id, cfg.api_hash, session_string)
    try:
        async with aiohttp.ClientSession() as http:
            d1 = D1(http, cfg.cf_account_id, cfg.cf_d1_database_id, cfg.cf_api_token)
            worker = Worker(cfg, db, user, d1, owner)
            from app.recovery import Recovery  # imported here: it imports this module

            from app.backup import Backup
            from app.commands import attach
            from app.dbbackup import DatabaseBackup
            from app.forwarder import reconcile_deliveries
            from app.publisher import reconcile

            recovery = Recovery(worker, http)
            worker.jobs.append(recovery.rebuild_one)
            backup = Backup(worker)
            worker.jobs += [backup.restore_one, backup.backup_one]
            worker.jobs.append(DatabaseBackup(worker).job)
            worker.jobs.append(lambda: reconcile(cfg, db, user))
            worker.jobs.append(lambda: reconcile_deliveries(cfg, db, user))
            worker.jobs.append(lambda: logout_if_asked(db, user))
            await user.start()
            await warm_peer_cache(user)
            attach(worker, recovery, http, (await user.raw.get_me()).id)
            listen_live(worker)
            job = asyncio.create_task(worker.run(stop))
            stopper = asyncio.create_task(stop.wait())
            await asyncio.wait([job, stopper], return_when=asyncio.FIRST_COMPLETED)
            stopper.cancel()
            job.cancel()  # releases the claimed batch
            with contextlib.suppress(asyncio.CancelledError):
                await stopper
            with contextlib.suppress(asyncio.CancelledError):
                await job
    finally:
        stop.set()
        keeper.cancel()
        with contextlib.suppress(Exception):
            await user.stop()
        await db.release_lock("userbot", owner, fence)
        await db.close()


if __name__ == "__main__":
    asyncio.run(main())
