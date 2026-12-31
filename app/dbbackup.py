"""Encrypted MongoDB backup (02:00 IST, last 7 kept) and restore.

The daily job runs inside the userbot process, which can upload files up to 2 GB.

    python -m app.dbbackup restore <file>   into an EMPTY database, then rebuilds D1
    python -m app.dbbackup rebuild-d1       rewrite D1 from MongoDB (safe to repeat)

SALT, TOKEN_KEY and BACKUP_KEY are never in a backup: keep them offline.
"""
from __future__ import annotations

import asyncio
import base64
import gzip
import io
import json
import logging
import os
import sys
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta
from typing import Any

from app.config import DB_BACKUP_AT, DB_BACKUPS_KEPT, Config, load_config
from app.core.cloudflare import D1
from app.core.telegram import FloodWaitError, LoggedOut
from app.forwarder import add_alert
from app.models.db import EPOCH, Database
from app.userbot import Worker, now

log = logging.getLogger("dbbackup")
MAGIC = b"VDB1"
COLLECTIONS = ("meta", "sources", "targets", "batches", "deliveries", "slot_runs")
SECRET_IDS = {"setting:userbot_session"}  # log in again after a restore
LINKED_STATES = ["linked", "publishing", "published"]
RETRY_AFTER = timedelta(hours=1)
UPLOAD_TIMEOUT_S = 900
D1_PACE_S = 0.6  # two API requests per link


def _encode(value: Any) -> Any:
    if isinstance(value, datetime):
        return {"$date": value.isoformat()}
    if isinstance(value, (bytes, bytearray)):
        return {"$bytes": base64.b64encode(bytes(value)).decode()}
    if type(value).__name__ == "ObjectId":
        return {"$oid": str(value)}
    raise TypeError(f"cannot back up {type(value).__name__}")


def _decode(doc: dict) -> Any:
    if set(doc) == {"$date"}:
        return datetime.fromisoformat(doc["$date"])
    if set(doc) == {"$bytes"}:
        return base64.b64decode(doc["$bytes"])
    if set(doc) == {"$oid"}:
        from bson import ObjectId
        return ObjectId(doc["$oid"])
    return doc


async def dump(db: Database, key: bytes) -> bytes:
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM

    lines = []
    for name in COLLECTIONS:
        for doc in await getattr(db, name).find({}).to_list():
            if doc.get("_id") in SECRET_IDS:
                continue
            if name == "batches" and doc.get("state") == "published":
                doc.pop("thumb", None)  # no longer needed; keeps the file small
            lines.append(json.dumps({"c": name, "d": doc}, default=_encode))
    packed = gzip.compress("\n".join(lines).encode())
    nonce = os.urandom(12)
    return MAGIC + nonce + AESGCM(key).encrypt(nonce, packed, MAGIC)


def unpack(data: bytes, key: bytes) -> list[tuple[str, dict]]:
    """Raises on a wrong key or a damaged file."""
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM

    if data[:4] != MAGIC:
        raise ValueError("not a vault database backup")
    text = gzip.decompress(AESGCM(key).decrypt(data[4:16], data[16:], MAGIC)).decode()
    rows = [json.loads(line, object_hook=_decode) for line in text.splitlines()]
    return [(row["c"], row["d"]) for row in rows]


async def restore(db: Database, cfg: Config, data: bytes) -> int:
    rows = unpack(data, cfg.backup_key)
    salt = next((d for c, d in rows if c == "meta" and d.get("_id") == "salt"), None)
    if not salt or salt["value"] != cfg.salt_fingerprint:
        raise ValueError("this backup was made with a different SALT")
    for name in COLLECTIONS:
        if await getattr(db, name).count_documents({}):
            raise ValueError("database is not empty: use a new MONGO_DB name")
    await db.ensure_indexes()
    for name, doc in rows:
        if name == "batches":
            doc |= {"lease_owner": None, "lease_until": EPOCH, "open_claims": 0}
        await getattr(db, name).insert_one(doc)
    # Posts sent after this backup look unsent here, so nothing may run until checked.
    await db.set_setting("stop_all", True)
    return len(rows)


async def rebuild_d1(db: Database, d1: Any,
                     sleep: Callable[[float], Awaitable[None]] = asyncio.sleep) -> int:
    active = await db.get_setting("active_bot")
    if not active:
        return 0
    await d1.set_active(active["username"], active["generation"])
    docs = await db.batches.find(
        {"state": {"$in": LINKED_STATES}, "taken_down": False}).to_list()
    for doc in docs:
        await d1.put_link(doc["code"], doc["start_payload"], doc["bot_generation"])
        await sleep(D1_PACE_S)
    return len(docs)


def last_due(moment: datetime, tz: Any) -> datetime:
    local = moment.astimezone(tz)
    due = local.replace(hour=DB_BACKUP_AT.hour, minute=DB_BACKUP_AT.minute,
                        second=0, microsecond=0)
    return due if due <= local else due - timedelta(days=1)


class DatabaseBackup:
    def __init__(self, worker: Worker) -> None:
        self.db, self.user, self.cfg = worker.db, worker.user, worker.cfg

    async def job(self) -> bool:
        moment = now()
        last = await self.db.get_setting("dbbackup_last_run")
        retry = await self.db.get_setting("dbbackup_retry_after")
        if (last and last >= last_due(moment, self.cfg.tz)) or (retry and moment < retry):
            return False
        try:
            await self._upload(await dump(self.db, self.cfg.backup_key), moment)
        except (FloodWaitError, LoggedOut):
            raise
        except Exception as exc:
            log.warning("database backup failed: %s", type(exc).__name__)
            await add_alert(self.db, "dbbackup", f"Database backup failed: {type(exc).__name__}")
            await self.db.set_setting("dbbackup_retry_after", moment + RETRY_AFTER)
            return True
        await self.db.set_setting("dbbackup_last_run", moment)
        await self.db.set_setting("dbbackup_retry_after", None)
        return True

    async def _upload(self, data: bytes, moment: datetime) -> None:
        file = io.BytesIO(data)
        file.name = f"vaultdb-{moment.astimezone(self.cfg.tz):%Y%m%d-%H%M}.bin"
        async with asyncio.timeout(UPLOAD_TIMEOUT_S):
            sent = await self.user.raw.send_document(self.cfg.db_backup_chat_id, file)
        kept = [*await self.db.get_setting("db_backups", []), sent.id]
        if len(kept) > DB_BACKUPS_KEPT:  # delete old ones only after the new one is up
            await self.user.delete(self.cfg.db_backup_chat_id, kept[:-DB_BACKUPS_KEPT])
            kept = kept[-DB_BACKUPS_KEPT:]
        await self.db.set_setting("db_backups", kept)


async def main(argv: list[str]) -> int:
    if not (len(argv) == 2 and argv[0] == "restore") and argv != ["rebuild-d1"]:
        print(__doc__, file=sys.stderr)
        return 2
    import aiohttp

    cfg = load_config()
    db = Database.connect(cfg.mongo_uri, cfg.mongo_db)
    try:
        if argv[0] == "restore":
            with open(argv[1], "rb") as handle:
                count = await restore(db, cfg, handle.read())
            print(f"Restored {count} records. STOP ALL is on: check the DB channel and "
                  "targets, then send /startall.")
        else:
            await db.ensure_salt(cfg.salt_fingerprint)
        async with aiohttp.ClientSession() as http:
            d1 = D1(http, cfg.cf_account_id, cfg.cf_d1_database_id, cfg.cf_api_token)
            try:
                print(f"D1: {await rebuild_d1(db, d1)} links written.")
            except Exception as exc:
                print(f"D1 rebuild stopped ({exc}). Run: python -m app.dbbackup rebuild-d1",
                      file=sys.stderr)
                return 1
    finally:
        await db.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main(sys.argv[1:])))
