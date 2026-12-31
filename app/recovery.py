"""Storage bot swap after a ban: /setbot, /setusername, /restore and the link rebuild.

Nothing changes until the new bot has passed every check. Report strings never hold the token.
"""
from __future__ import annotations

import logging
import re
from collections.abc import Callable
from typing import Any

from app.adapter import LinkError, StorageBotHalted, file_ids
from app.core.telegram import BotAPI, FloodWaitError, LoggedOut, TelegramError
from app.userbot import Worker, seal

log = logging.getLogger("recovery")
SAMPLES_PER_KIND = 3
REBUILD_TRIES = 3
LINKED_STATES = ["linked", "publishing", "published"]


class SwapRefused(Exception):
    """The switch was not made; nothing changed."""


class Recovery:
    def __init__(self, worker: Worker, http: Any,
                 bot_api: Callable[[Any, str], Any] = BotAPI,
                 seal_fn: Callable[[bytes, str], str] = seal) -> None:
        self.worker, self.http, self._bot_api, self._seal = worker, http, bot_api, seal_fn
        self.db, self.user, self.d1, self.cfg = worker.db, worker.user, worker.d1, worker.cfg

    # ---- switching ----
    async def set_bot(self, token: str) -> str:
        if not re.fullmatch(r"\d+:[A-Za-z0-9_-]{30,}", token):
            raise SwapRefused("that is not a bot token")
        api = self._bot_api(self.http, token)
        try:
            username = (await api.get_me())["username"]
            warnings = await self._check_admin(api)
        except TelegramError as exc:
            raise SwapRefused(f"new bot failed the check: {exc}") from None
        sealed = self._seal(self.cfg.token_key, token)
        return await self._switch(username, sealed, warnings)

    async def set_username(self, username: str) -> str:
        username = username.lstrip("@")
        if not re.fullmatch(r"[A-Za-z]\w{3,31}", username, re.ASCII):
            raise SwapRefused("invalid username")
        active = await self.db.get_setting("active_bot")
        if not active:
            raise SwapRefused("use /setbot first")
        return await self._switch(username, active["token"], [
            "button posting still uses the old token; send /setbot if that bot is gone",
            "admin rights of the new bot were not checked"])

    async def _check_admin(self, api: Any) -> list[str]:
        sources = await self.db.sources.find({}).to_list()
        chats = {s["vault_channel_id"] for s in sources} | {self.cfg.db_channel_id}
        chats |= {t["target_id"] for t in await self.db.active_targets()}
        storage = await self.db.get_setting("storage_db_channel")
        warnings = []
        if storage:
            chats.add(storage)
        else:
            warnings.append("bot's database channel is not set, so it was not checked")
        for chat in sorted(chats):
            await api.admin_rights(chat)
        return warnings

    async def _samples(self, generation: int) -> list[dict]:
        cursor = self.db.batches.find({"state": {"$in": LINKED_STATES}, "taken_down": False,
                                       "bot_generation": generation})
        docs = await cursor.sort("created_at", -1).limit(200).to_list()
        single = [d for d in docs if len(d["vault_msg_ids"]) == 1]
        multi = [d for d in docs if len(d["vault_msg_ids"]) > 1]
        return single[:SAMPLES_PER_KIND] + multi[:SAMPLES_PER_KIND]

    async def _portable(self, username: str, samples: list[dict]) -> bool:
        """True only if every old payload delivers exactly the vault files on the new bot.

        Transient errors propagate: they must not trigger a rebuild.
        """
        bot = await self.worker.storage_bot({"username": username})
        for batch in samples:
            ids, expected = batch["vault_msg_ids"], []
            for i in range(0, len(ids), 200):
                expected += file_ids(await self.user.messages(batch["vault_channel_id"],
                                                              ids[i:i + 200]))
            if len(expected) != len(ids):
                raise SwapRefused(f"vault files of {batch['code']} are not readable")
            try:
                delivered = file_ids(await bot.test_payload(username, batch["start_payload"]))
            except LinkError as exc:
                log.info("payload of %s not portable: %s", batch["code"], exc.reason)
                return False
            if delivered != expected:
                return False
        return True

    async def _switch(self, username: str, sealed: str, warnings: list[str]) -> str:
        active = await self.db.get_setting("active_bot")
        portable, tested = False, 0
        if active:
            samples = await self._samples(active["generation"])
            tested = len(samples)
            if samples:
                try:
                    portable = await self._portable(username, samples)
                except TelegramError as exc:
                    raise SwapRefused(f"payload test could not finish: {exc}") from None
            else:  # nothing to test: keep the generation only if nothing is linked at all
                portable = not await self.db.batches.count_documents(
                    {"state": {"$in": LINKED_STATES}, "taken_down": False})
        generation = active["generation"] if portable else await self.db.bump_generation()
        # D1 first: if it fails, the local state is untouched.
        await self.d1.set_active(username, generation)
        await self.db.set_setting("active_bot", {"username": username, "token": sealed,
                                                 "generation": generation})
        await self.db.set_setting("rebuild_failures", {})
        await self.db.storage_bot_result(True)
        if portable:
            result = f"Switched to @{username}. {tested} links tested; old links work."
        else:
            result = (f"Switched to @{username}, generation {generation}. "
                      f"{await self.pending(generation)} links will be rebuilt, newest first.")
        return "\n".join([result, *("Warning: " + w for w in warnings)])

    # ---- rebuild ----
    def _stale(self, generation: int) -> dict:
        return {"state": {"$in": LINKED_STATES}, "taken_down": False,
                "bot_generation": {"$lt": generation}}

    async def pending(self, generation: int) -> int:
        return await self.db.batches.count_documents(self._stale(generation))

    async def restore(self, code: str) -> str:
        batch = await self.db.get_batch(code)
        if not batch or batch["taken_down"] or not batch.get("start_payload"):
            return f"{code}: no link to restore"
        failures = await self.db.get_setting("rebuild_failures", {})
        failures.pop(code, None)
        await self.db.set_setting("rebuild_failures", failures)
        queue = [c for c in await self.db.get_setting("restore_queue", []) if c != code]
        await self.db.set_setting("restore_queue", [code, *queue])
        return f"{code}: moved to the front"

    async def _next(self, generation: int, failures: dict) -> tuple[dict | None, list[str]]:
        queue = await self.db.get_setting("restore_queue", [])
        while queue:
            batch = await self.db.get_batch(queue[0])
            if batch and not batch["taken_down"]:
                return batch, queue
            queue = queue[1:]
            await self.db.set_setting("restore_queue", queue)
        docs = await self.db.needing_rebuild(generation, limit=50 + len(failures))
        docs = [d for d in docs if failures.get(d["code"], 0) < REBUILD_TRIES]
        docs.sort(key=lambda d: failures.get(d["code"], 0))  # stable: newest stays first
        return (docs[0] if docs else None), []

    async def rebuild_one(self) -> bool:
        """One link per call, so ingest keeps running. Resumable after any restart."""
        active = await self.db.get_setting("active_bot")
        if not active or await self.db.get_setting("stop_all", False):
            return False
        generation = active["generation"]
        failures = await self.db.get_setting("rebuild_failures", {})
        batch, queue = await self._next(generation, failures)
        if not batch:
            return False
        code = batch["code"]
        try:
            if batch["bot_generation"] < generation:
                bot = await self.worker.storage_bot(active)
                payload = await bot.make_link(batch)
            else:  # already current: /restore just rewrites the D1 row
                payload = batch["start_payload"]
            await self.d1.put_link(code, payload, generation)
            await self.db.set_link(code, payload, generation)
            failures.pop(code, None)
        except StorageBotHalted:
            return False
        except (FloodWaitError, LoggedOut):
            raise
        except Exception as exc:
            log.warning("rebuild of %s failed: %s", code, exc)
            failures[code] = failures.get(code, 0) + 1
        await self.db.set_setting("rebuild_failures", failures)
        if queue:  # leave /restore entries added while we worked
            latest = await self.db.get_setting("restore_queue", [])
            await self.db.set_setting("restore_queue", [c for c in latest if c != code])
        return True

    async def status(self) -> str:
        active = await self.db.get_setting("active_bot")
        if not active:
            return "No storage bot yet. Send /setbot <token>."
        failures = await self.db.get_setting("rebuild_failures", {})
        stuck = [c for c, n in failures.items() if n >= REBUILD_TRIES]
        lines = [f"Bot: @{active['username']} (generation {active['generation']})",
                 f"Links waiting for rebuild: {await self.pending(active['generation'])}"]
        if stuck:
            lines.append(f"Failed {REBUILD_TRIES} times, use /restore: {', '.join(stuck[:20])}")
        return "\n".join(lines)
