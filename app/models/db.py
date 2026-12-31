"""MongoDB layer: indexes, batch state machine, leases, distribution claims, settings.

Every time argument is a timezone-aware UTC datetime passed by the caller.
A "batch" argument is the document returned by claim_batch(); it carries the fence.
"""
from __future__ import annotations

import random
from datetime import datetime, timedelta, timezone
from typing import Any

from pymongo import AsyncMongoClient, ReturnDocument
from pymongo.errors import DuplicateKeyError

from app.config import BACKOFF_BASE_S, BACKOFF_CAP_S, FLOOD_EXTRA_S, MAX_ATTEMPTS

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)

DISCOVERED, FETCHING, VAULTED = "discovered", "fetching", "vaulted"
LINKED, PUBLISHING, PUBLISHED = "linked", "publishing", "published"
RETRY_WAIT, NEEDS_REVIEW, DEAD = "retry_wait", "needs_review", "dead"

# stage -> (ready state, state while a worker holds it)
STAGES = {"fetch": (DISCOVERED, FETCHING), "link": (VAULTED, VAULTED),
          "publish": (LINKED, PUBLISHING)}
NEXT_STATE = {FETCHING: VAULTED, VAULTED: LINKED, PUBLISHING: PUBLISHED}
READY_OF = {working: ready for ready, working in STAGES.values()}
# Fields a worker may write. State, lease and fence fields change only through methods.
WORK_FIELDS = frozenset({"vault_channel_id", "vault_msg_ids", "original_caption", "thumb",
                         "start_payload", "bot_generation", "published_at"})


class SaltMismatch(RuntimeError):
    pass


class Database:
    def __init__(self, db: Any, client: Any = None) -> None:
        self._client = client
        self.sources, self.batches = db["sources"], db["batches"]
        self.targets, self.deliveries = db["targets"], db["deliveries"]
        self.slot_runs, self.rate_buckets = db["slot_runs"], db["rate_buckets"]
        self.locks, self.meta = db["locks"], db["meta"]

    @classmethod
    def connect(cls, uri: str, name: str) -> "Database":
        client = AsyncMongoClient(uri, tz_aware=True, serverSelectionTimeoutMS=10000)
        return cls(client[name], client)

    async def close(self) -> None:
        if self._client is not None:
            await self._client.close()

    async def ensure_indexes(self) -> None:
        await self.sources.create_index("source_id", unique=True)
        await self.batches.create_index("code", unique=True)
        await self.batches.create_index("source_hash", unique=True)
        await self.batches.create_index([("state", 1), ("lease_until", 1), ("created_at", 1)])
        await self.batches.create_index([("state", 1), ("assigned_target", 1), ("published_at", 1)])
        await self.batches.create_index("dispatch_pending")
        await self.targets.create_index("target_id", unique=True)
        await self.deliveries.create_index([("code", 1), ("target_id", 1)], unique=True)
        await self.deliveries.create_index([("target_id", 1), ("status", 1), ("sent_at", 1)])
        await self.slot_runs.create_index([("target_id", 1), ("date", 1), ("slot", 1)], unique=True)
        await self.rate_buckets.create_index("expires_at", expireAfterSeconds=0)

    # ---- meta and settings ----
    async def ensure_salt(self, fingerprint: str) -> None:
        await self.meta.update_one({"_id": "salt"}, {"$setOnInsert": {"value": fingerprint}},
                                   upsert=True)
        if (await self.meta.find_one({"_id": "salt"}))["value"] != fingerprint:
            raise SaltMismatch("SALT differs from the one this database was created with")

    async def get_setting(self, name: str, default: Any = None) -> Any:
        doc = await self.meta.find_one({"_id": f"setting:{name}"})
        return default if doc is None else doc["value"]

    async def set_setting(self, name: str, value: Any) -> None:
        await self.meta.update_one({"_id": f"setting:{name}"}, {"$set": {"value": value}},
                                   upsert=True)

    async def bump_generation(self) -> int:
        doc = await self.meta.find_one_and_update(
            {"_id": "generation"}, {"$inc": {"value": 1}}, upsert=True,
            return_document=ReturnDocument.AFTER)
        return doc["value"]

    async def storage_bot_result(self, ok: bool) -> int:
        """Returns consecutive failures; the caller stops at STORAGE_BOT_FAIL_LIMIT."""
        change = {"$set": {"value": 0}} if ok else {"$inc": {"value": 1}}
        doc = await self.meta.find_one_and_update(
            {"_id": "storage_bot_failures"}, change, upsert=True,
            return_document=ReturnDocument.AFTER)
        return doc["value"]

    # ---- sources and targets ----
    async def upsert_source(self, source_id: str, config: dict) -> None:
        await self.sources.update_one(
            {"source_id": source_id},
            {"$set": config, "$setOnInsert": {"last_processed_msg_id": 0}}, upsert=True)

    async def active_sources(self) -> list[dict]:
        cursor = self.sources.find({"active": True, "rights_confirmed": True})
        return await cursor.sort("source_id", 1).to_list()

    async def mark_processed(self, source_id: str, msg_id: int) -> None:
        await self.sources.update_one({"source_id": source_id},
                                      {"$max": {"last_processed_msg_id": msg_id}})

    async def upsert_target(self, target_id: int, config: dict) -> None:
        await self.targets.update_one({"target_id": target_id}, {"$set": config}, upsert=True)

    async def active_targets(self) -> list[dict]:
        return await self.targets.find({"active": True}).sort("target_id", 1).to_list()

    async def start_slot_run(self, target_id: int, date: str, slot: str) -> bool:
        """False if this slot already ran today, so a restart cannot repeat it."""
        try:
            await self.slot_runs.insert_one({"target_id": target_id, "date": date, "slot": slot})
        except DuplicateKeyError:
            return False
        return True

    # ---- batch state machine ----
    async def add_batch(self, code: str, source_hash: str, now: datetime, **fields: Any) -> bool:
        """False if already known, so re-running a backfill creates nothing."""
        doc = {
            **fields, "code": code, "source_hash": source_hash, "state": DISCOVERED,
            "created_at": now, "attempts": 0, "open_claims": 0, "fence": 0,
            "lease_owner": None, "lease_until": EPOCH, "retry_at": EPOCH,
            "taken_down": False, "assigned_target": None, "sent_to": [],
            "dispatch_pending": [], "backed_up": False, "send_intent": None,
        }
        try:
            await self.batches.insert_one(doc)
        except DuplicateKeyError:
            return False
        return True

    async def get_batch(self, code: str) -> dict | None:
        return await self.batches.find_one({"code": code})

    async def claim_batch(self, stage: str, owner: str, ttl_s: int, now: datetime,
                          source_id: str | None = None) -> dict | None:
        ready, working = STAGES[stage]
        query: dict = {
            "taken_down": False, "lease_until": {"$lte": now},
            "open_claims": {"$lt": MAX_ATTEMPTS},
            "$or": [{"state": {"$in": [ready, working]}},
                    {"state": RETRY_WAIT, "resume_state": ready, "retry_at": {"$lte": now}}],
        }
        if source_id is not None:
            query["source_id"] = source_id
        return await self.batches.find_one_and_update(
            query,
            {"$set": {"state": working, "resume_state": ready, "lease_owner": owner,
                      "lease_until": now + timedelta(seconds=ttl_s)},
             "$inc": {"fence": 1, "open_claims": 1}},
            sort=[("created_at", 1), ("source_msg_id", 1)],
            return_document=ReturnDocument.AFTER)

    async def bury_stuck(self, now: datetime) -> int:
        """A batch that crashed its worker MAX_ATTEMPTS times must not loop forever."""
        result = await self.batches.update_many(
            {"state": {"$in": [DISCOVERED, FETCHING, VAULTED, LINKED, PUBLISHING, RETRY_WAIT]},
             "open_claims": {"$gte": MAX_ATTEMPTS}, "lease_until": {"$lte": now}},
            {"$set": {"state": DEAD, "last_error": "worker stopped repeatedly on this batch"}})
        return result.modified_count

    async def _guarded(self, batch: dict, change: dict, **extra: Any) -> bool:
        query = {"code": batch["code"], "fence": batch["fence"], "state": batch["state"],
                 "taken_down": False, **extra}
        return (await self.batches.update_one(query, change)).matched_count == 1

    async def renew_lease(self, batch: dict, ttl_s: int, now: datetime) -> bool:
        """False means the worker has lost the batch and must stop before sending."""
        return await self._guarded(
            batch, {"$set": {"lease_until": now + timedelta(seconds=ttl_s)}})

    async def save_progress(self, batch: dict, **fields: Any) -> bool:
        bad = set(fields) - WORK_FIELDS
        if bad:
            raise ValueError(f"protected or unknown fields: {sorted(bad)}")
        return await self._guarded(batch, {"$set": fields})

    async def _finish(self, batch: dict, fields: dict) -> bool:
        return await self._guarded(batch, {"$set": {
            **fields, "lease_owner": None, "lease_until": EPOCH, "open_claims": 0}})

    async def advance(self, batch: dict, **fields: Any) -> bool:
        if set(fields) - WORK_FIELDS:
            raise ValueError("protected or unknown fields")
        return await self._finish(
            batch, {**fields, "state": NEXT_STATE[batch["state"]], "attempts": 0})

    async def release(self, batch: dict) -> bool:
        """Give back unchanged (pause or shutdown)."""
        return await self._finish(batch, {"state": READY_OF[batch["state"]]})

    async def fail(self, batch: dict, error: str, now: datetime) -> bool:
        attempts = batch["attempts"] + 1
        delay = min(BACKOFF_CAP_S, BACKOFF_BASE_S * 2 ** attempts)
        delay = min(BACKOFF_CAP_S, delay * random.uniform(1.0, 1.2))
        state = DEAD if attempts >= MAX_ATTEMPTS else RETRY_WAIT
        return await self._finish(batch, {
            "state": state, "attempts": attempts, "last_error": error[:500],
            "retry_at": now + timedelta(seconds=delay)})

    async def flood_wait(self, batch: dict, seconds: int, now: datetime) -> bool:
        return await self._finish(batch, {
            "state": RETRY_WAIT, "retry_at": now + timedelta(seconds=seconds + FLOOD_EXTRA_S)})

    async def needs_review(self, batch: dict, reason: str, raw_reply: str = "") -> bool:
        return await self._finish(batch, {
            "state": NEEDS_REVIEW, "last_error": reason[:500], "raw_reply": raw_reply[:4000]})

    async def retry_review(self, code: str) -> bool:
        """Admin retry. An unresolved send_intent stays, so the worker reconciles first."""
        doc = await self.batches.find_one({"code": code})
        if not doc or doc["state"] not in (NEEDS_REVIEW, DEAD) or doc["taken_down"]:
            return False
        result = await self.batches.update_one(
            {"code": code, "state": doc["state"]},
            {"$set": {"state": doc.get("resume_state", DISCOVERED), "attempts": 0,
                      "open_claims": 0}})
        return result.matched_count == 1

    # ---- DB channel publish ----
    async def begin_publish(self, batch: dict, now: datetime) -> bool:
        """False: an earlier send is unresolved. Check channel history, never resend blindly."""
        return await self._guarded(batch, {"$set": {"send_intent": {"at": now}}},
                                   send_intent=None)

    async def clear_publish_intent(self, batch: dict) -> bool:
        """Only when the post is known not to exist (rejected, or absent from history)."""
        return await self._guarded(batch, {"$set": {"send_intent": None}})

    async def record_post(self, code: str, msg_id: int) -> None:
        """Deliberately unguarded: a post that exists must be known, even for takedown."""
        await self.batches.update_one(
            {"code": code}, {"$set": {"db_channel_msg_id": msg_id, "send_intent": None}})

    # ---- distribution ----
    async def assign_post(self, target_id: int, unique: bool) -> dict | None:
        """Claim the oldest published post for a target and create its delivery row."""
        query: dict = {"state": PUBLISHED, "taken_down": False}
        change: dict = {"$addToSet": {"sent_to": target_id, "dispatch_pending": target_id}}
        if unique:
            query |= {"assigned_target": None, "sent_to": []}
            change["$set"] = {"assigned_target": target_id}
        else:
            query["sent_to"] = {"$ne": target_id}
        batch = await self.batches.find_one_and_update(
            query, change, sort=[("published_at", 1), ("created_at", 1)],
            return_document=ReturnDocument.AFTER)
        if batch:
            await self._make_delivery(batch["code"], target_id)
        return batch

    async def _make_delivery(self, code: str, target_id: int) -> None:
        try:
            await self.deliveries.insert_one(
                {"code": code, "target_id": target_id, "status": "reserved"})
        except DuplicateKeyError:
            pass
        await self.batches.update_one({"code": code},
                                      {"$pull": {"dispatch_pending": target_id}})

    async def repair_dispatch(self) -> int:
        """Run at startup: covers a crash between claiming a post and creating its delivery."""
        docs = await self.batches.find(
            {"dispatch_pending": {"$ne": []}, "taken_down": False}).to_list()
        for doc in docs:
            for target_id in doc["dispatch_pending"]:
                await self._make_delivery(doc["code"], target_id)
        return len(docs)

    async def deliveries_with_status(self, target_id: int, status: str) -> list[dict]:
        """'reserved' is safe to send; 'sending' left after a restart needs history check."""
        return await self.deliveries.find({"target_id": target_id, "status": status}).to_list()

    async def _move_delivery(self, code: str, target_id: int, old: str, fields: dict) -> bool:
        result = await self.deliveries.update_one(
            {"code": code, "target_id": target_id, "status": old}, {"$set": fields})
        return result.matched_count == 1

    async def begin_delivery(self, code: str, target_id: int) -> bool:
        batch = await self.get_batch(code)
        if not batch or batch["taken_down"]:
            return False
        return await self._move_delivery(code, target_id, "reserved", {"status": "sending"})

    async def finish_delivery(self, code: str, target_id: int, msg_id: int,
                              now: datetime) -> bool:
        return await self._move_delivery(code, target_id, "sending",
                                         {"status": "sent", "msg_id": msg_id, "sent_at": now})

    async def reset_delivery(self, code: str, target_id: int) -> bool:
        """Only when the message is known not to have been sent."""
        return await self._move_delivery(code, target_id, "sending", {"status": "reserved"})

    async def review_delivery(self, code: str, target_id: int, reason: str) -> bool:
        return await self._move_delivery(code, target_id, "sending",
                                         {"status": "needs_review", "error": reason[:500]})

    async def sent_since(self, target_id: int, since: datetime) -> int:
        return await self.deliveries.count_documents(
            {"target_id": target_id, "status": "sent", "sent_at": {"$gte": since}})

    async def stock(self, unique: bool, target_id: int | None = None) -> int:
        query: dict = {"state": PUBLISHED, "taken_down": False}
        if unique:
            query |= {"assigned_target": None, "sent_to": []}
        else:
            if target_id is None:
                raise ValueError("target_id is required when unique distribution is off")
            query["sent_to"] = {"$ne": target_id}
        return await self.batches.count_documents(query)

    # ---- rebuild, backup, takedown ----
    async def needing_rebuild(self, generation: int, limit: int = 50) -> list[dict]:
        cursor = self.batches.find({"state": {"$in": [LINKED, PUBLISHING, PUBLISHED]},
                                    "taken_down": False, "bot_generation": {"$lt": generation}})
        return await cursor.sort("created_at", -1).limit(limit).to_list()

    async def set_link(self, code: str, payload: str, generation: int) -> None:
        await self.batches.update_one(
            {"code": code, "taken_down": False},
            {"$set": {"start_payload": payload, "bot_generation": generation}})

    async def not_backed_up(self, limit: int = 100) -> list[dict]:
        cursor = self.batches.find({"state": {"$in": [VAULTED, LINKED, PUBLISHING, PUBLISHED]},
                                    "taken_down": False, "backed_up": False})
        return await cursor.sort("created_at", 1).limit(limit).to_list()

    async def mark_backed_up(self, code: str, backup_msg_ids: list[int]) -> bool:
        """Refused unless every vault message has a copy."""
        doc = await self.get_batch(code)
        if not doc or len(backup_msg_ids) != len(doc.get("vault_msg_ids", [])) or not backup_msg_ids:
            return False
        await self.batches.update_one(
            {"code": code}, {"$set": {"backed_up": True, "backup_msg_ids": backup_msg_ids}})
        return True

    async def takedown(self, code: str) -> dict | None:
        """Blocks all further work and returns what has to be deleted. Safe to repeat."""
        batch = await self.batches.find_one_and_update(
            {"code": code}, {"$set": {"taken_down": True}},
            return_document=ReturnDocument.AFTER)
        if not batch:
            return None
        await self.deliveries.update_many(
            {"code": code, "status": "reserved"}, {"$set": {"status": "cancelled"}})
        copies = await self.deliveries.find({"code": code, "status": "sent"}).to_list()
        return {"batch": batch, "copies": copies}

    # ---- process leases ----
    async def acquire_lock(self, name: str, owner: str, ttl_s: int,
                           now: datetime) -> int | None:
        """Returns the fence number, or None while another owner holds the lock."""
        try:
            doc = await self.locks.find_one_and_update(
                {"_id": name, "$or": [{"until": {"$lte": now}}, {"owner": owner}]},
                {"$set": {"owner": owner, "until": now + timedelta(seconds=ttl_s)},
                 "$inc": {"fence": 1}},
                upsert=True, return_document=ReturnDocument.AFTER)
        except DuplicateKeyError:
            return None
        return doc["fence"]

    async def renew_lock(self, name: str, owner: str, fence: int, ttl_s: int,
                         now: datetime) -> bool:
        result = await self.locks.update_one(
            {"_id": name, "owner": owner, "fence": fence},
            {"$set": {"until": now + timedelta(seconds=ttl_s)}})
        return result.matched_count == 1

    async def release_lock(self, name: str, owner: str, fence: int) -> None:
        await self.locks.update_one({"_id": name, "owner": owner, "fence": fence},
                                    {"$set": {"until": EPOCH}})
