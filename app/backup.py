"""Daily vault backup (02:30 IST) and restore of a lost vault.

Runs as a job inside the userbot process, because only one process may use the session.
Each call handles one batch, so ingest keeps moving.
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta
from typing import Any

from app.config import VAULT_BACKUP_AT
from app.core.telegram import FloodWaitError, LoggedOut
from app.forwarder import add_alert
from app.userbot import Worker, now

log = logging.getLogger("backup")
HAS_FILES = ["vaulted", "linked", "publishing", "published"]


def last_due(moment: datetime, tz: Any) -> datetime:
    """The most recent 02:30 IST at or before moment."""
    local = moment.astimezone(tz)
    due = local.replace(hour=VAULT_BACKUP_AT.hour, minute=VAULT_BACKUP_AT.minute,
                        second=0, microsecond=0)
    return due if due <= local else due - timedelta(days=1)


class Backup:
    def __init__(self, worker: Worker) -> None:
        self.worker, self.db, self.user, self.cfg = worker, worker.db, worker.user, worker.cfg

    async def _copy(self, batch: dict, source: int, ids: list[int], target: int,
                    progress: str) -> list[int]:
        """Copies ids in order, albums intact. progress names the field with partial copies."""
        if batch.get(progress):  # left over from an interrupted attempt
            await self.user.delete(target, batch[progress])
        key = {"code": batch["code"]}
        await self.db.batches.update_one(key, {"$set": {progress: []}})
        messages = await self.user.messages(source, ids)
        if [m.id for m in messages] != ids:
            raise RuntimeError("files are missing from the source channel")
        groups: list[list[Any]] = []
        for message in messages:
            group = getattr(message, "media_group_id", None)
            if group and groups and getattr(groups[-1][0], "media_group_id", None) == group:
                groups[-1].append(message)
            else:
                groups.append([message])
        done: list[int] = []
        for group in groups:
            await self.worker.pacer.wait()
            if len(group) > 1:
                captions = [str(getattr(m, "caption", None) or "") for m in group]
                copies = await self.user.copy_album(target, source, group[0].id, captions)
            else:
                copies = [await self.user.copy(target, source, group[0].id)]
            done += [m.id for m in copies]
            await self.db.batches.update_one(key, {"$set": {progress: done}})
        return done

    # ---- daily backup ----
    async def backup_one(self) -> bool:
        if await self.db.get_setting("stop_all", False) \
                or not (await self.db.get_setting("features", {})).get("backup", True):
            return False
        started = await self.db.get_setting("backup_running")
        if not started:
            last = await self.db.get_setting("backup_last_run")
            if last and last >= last_due(now(), self.cfg.tz):
                return False
            started = now()
            await self.db.set_setting("backup_running", started)
            await self.db.set_setting("backup_failed", [])
        sources = {s["source_id"]: s["backup_channel_id"]
                   for s in await self.db.sources.find({}).to_list()
                   if s.get("backup_channel_id")}
        failed = await self.db.get_setting("backup_failed", [])
        docs = await self.db.batches.find(
            {"state": {"$in": HAS_FILES}, "taken_down": False, "backed_up": False,
             "source_id": {"$in": list(sources)}}
        ).sort("created_at", 1).limit(len(failed) + 1).to_list()
        batch = next((d for d in docs if d["code"] not in failed), None)
        if not batch:
            if failed:
                await add_alert(self.db, "backup", f"{len(failed)} batch(es) not backed up: "
                                                   f"{', '.join(failed[:20])}")
            await self.db.set_setting("backup_last_run", started)
            await self.db.set_setting("backup_running", None)
            return False
        target = sources[batch["source_id"]]
        try:
            copies = await self._copy(batch, batch["vault_channel_id"], batch["vault_msg_ids"],
                                      target, "backup_msg_ids")
            current = await self.db.get_batch(batch["code"])
            if current["taken_down"]:
                await self.user.delete(target, copies)
            elif not await self.db.mark_backed_up(batch["code"], copies):
                raise RuntimeError("copy count does not match")
        except (FloodWaitError, LoggedOut):
            raise
        except Exception as exc:
            log.warning("backup of %s failed: %s", batch["code"], exc)
            await self.db.set_setting("backup_failed", [*failed, batch["code"]])
        return True

    # ---- restore a lost vault ----
    async def start_restore(self, name: str, new_vault: int) -> str:
        source = await self.db.sources.find_one({"source_id": name})
        if not source or not source.get("backup_channel_id"):
            return "That source does not exist or has no backup channel."
        if new_vault in (source["vault_channel_id"], source["backup_channel_id"]):
            return "Give a new, different vault channel."
        await self.db.upsert_source(name, {"vault_channel_id": new_vault})
        await self.db.batches.update_many(
            {"source_id": name, "state": {"$in": ["discovered", "fetching", "retry_wait"]},
             "bot_generation": None},
            {"$set": {"vault_channel_id": new_vault, "vault_msg_ids": []}})
        await self.db.set_setting("vault_restore", {"source": name, "vault": new_vault,
                                                    "failed": []})
        query = {"source_id": name, "taken_down": False, "state": {"$in": HAS_FILES},
                 "vault_channel_id": {"$ne": new_vault}}
        ready = await self.db.batches.count_documents(query | {"backed_up": True})
        lost = await self.db.batches.count_documents(query | {"backed_up": False})
        return (f"Restoring {ready} batches. {lost} have no backup and cannot be restored.")

    async def restore_one(self) -> bool:
        job = await self.db.get_setting("vault_restore")
        if not job or await self.db.get_setting("stop_all", False):
            return False
        source = await self.db.sources.find_one({"source_id": job["source"]})
        docs = await self.db.batches.find(
            {"source_id": job["source"], "taken_down": False, "backed_up": True,
             "state": {"$in": HAS_FILES}, "vault_channel_id": {"$ne": job["vault"]}}
        ).sort("created_at", 1).limit(len(job["failed"]) + 1).to_list()
        batch = next((d for d in docs if d["code"] not in job["failed"]), None)
        if not batch:
            await add_alert(self.db, "backup", f"Vault restore of {job['source']} finished, "
                                               f"{len(job['failed'])} failed")
            await self.db.set_setting("vault_restore", None)
            return False
        try:
            ids = await self._copy(batch, source["backup_channel_id"], batch["backup_msg_ids"],
                                   job["vault"], "restore_msg_ids")
            if ids != list(range(ids[0], ids[0] + len(ids))):
                raise RuntimeError("someone else posted in the new vault")
            # Generation 0 makes the rebuild job create a new link from the new vault.
            await self.db.batches.update_one({"code": batch["code"]}, {"$set": {
                "vault_channel_id": job["vault"], "vault_msg_ids": ids,
                "restore_msg_ids": [], "bot_generation": 0}})
        except (FloodWaitError, LoggedOut):
            raise
        except Exception as exc:
            log.warning("restore of %s failed: %s", batch["code"], exc)
            job["failed"].append(batch["code"])
            await self.db.set_setting("vault_restore", job)
        return True
