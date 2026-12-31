"""Admin commands typed in the userbot account's Saved Messages. Send /help there."""
from __future__ import annotations

import asyncio
import logging
import re
from typing import Any

from app.adapter import file_ids
from app.backup import Backup
from app.core import cloudflare as cf
from app.core.telegram import STYLES, validate_button_url
from app.promo import image_hash, normalize
from app.recovery import Recovery, SwapRefused
from app.userbot import Worker, now, parse_post_link

log = logging.getLogger("commands")
SWITCHES = ("ingest_backfill", "ingest_live", "db_publish", "distribution",
            "unique_distribution", "backup", "second_button")
NOTIFY = ("all", "none", "first_last")
STORAGE_SCAN_LIMIT = 3000
HELP = """/addsource <name> <vault_id> <from_link> [to_link] [backup=<id>] rights=yes
/pause <name> | /resume <name> | /resume bot
/addtarget <chat_id> [all|none|first_last]
/slot add <chat_id> 09:00 PM 10 | /slot remove <chat_id> 09:00 PM | /slots
/setbot <token> | /setusername @bot | /storagedb <id> | /restore <code>
/permalink on|off | /domain <host> | /cfcheck
/features | /toggle <name> on|off | /stopall | /startall
/wl add|remove|list [text] | /caption set <text> | /caption off
/promo add (reply to a promo) | /promo list | /promo clear
/skip first|last|rescue on|off
/button <text> | <url> | blue|green|red   or   /button off
/stats | /health | /retry <code|all> | /takedown <code>
/backupnow | /restorevault <source_name> <new_vault_id>"""


class BadCommand(Exception):
    pass


def channel_id(text: str) -> int:
    if not re.fullmatch(r"-100\d{5,}", text):
        raise BadCommand("a channel ID starts with -100")
    return int(text)


def parse_time(clock: str, half: str) -> str:
    """'09:00', 'PM' -> '21:00'."""
    match = re.fullmatch(r"(1[0-2]|0?[1-9]):([0-5]\d)", clock)
    if not match or half.upper() not in ("AM", "PM"):
        raise BadCommand("time must look like 09:00 PM")
    hour = int(match[1]) % 12 + (12 if half.upper() == "PM" else 0)
    return f"{hour:02}:{match[2]}"


def show_time(value: str) -> str:
    hour, minute = value.split(":")
    return f"{int(hour) % 12 or 12:02}:{minute} {'PM' if int(hour) >= 12 else 'AM'}"


def on_off(text: str) -> bool:
    if text not in ("on", "off"):
        raise BadCommand("use on or off")
    return text == "on"


class Commands:
    def __init__(self, worker: Worker, recovery: Recovery, http: Any) -> None:
        self.worker, self.recovery, self.http = worker, recovery, http
        self.db, self.user, self.d1, self.cfg = worker.db, worker.user, worker.d1, worker.cfg
        self._lock = asyncio.Lock()

    async def handle(self, message: Any) -> None:
        text = str(getattr(message, "text", None) or "").strip()
        if not text.startswith("/") or getattr(message, "forward_origin", None) \
                or getattr(message, "forward_date", None):  # never run forwarded commands
            return
        head, _, rest = text.partition(" ")
        name = head[1:].lower()
        if name == "setbot":  # remove the token from the chat before anything else
            try:
                await self.user.delete(message.chat.id, [message.id])
            except Exception:
                await self.user.send_text("me", "Delete your /setbot message by hand.")
        async with self._lock:
            handler = getattr(self, f"cmd_{name}", None)
            try:
                if name == "promo" and rest.strip() == "add":
                    reply = await self.add_promo(getattr(message, "reply_to_message", None))
                else:
                    reply = await handler(rest.strip()) if handler else "Unknown command. /help"
            except (BadCommand, SwapRefused, ValueError) as exc:
                reply = f"Not done: {exc}"
            except Exception as exc:
                log.error("command %s failed: %s", name, type(exc).__name__)
                reply = f"Failed: {type(exc).__name__}. Check the logs."
        await self.user.send_text("me", reply[:4000])

    async def add_promo(self, promo: Any) -> str:
        if not promo:
            return "Forward the promo here, then reply to it with /promo add"
        caption = normalize(getattr(promo, "caption", None) or getattr(promo, "text", None))
        photo = getattr(promo, "photo", None)
        digest = image_hash(await self.user.download_bytes(photo.file_id)) if photo else None
        if not digest and len(caption) < 10:
            return "Not done: it needs an image or a caption of 10+ characters"
        promos = await self.db.get_setting("promos", [])
        await self.db.set_setting("promos",
                                  [*promos, {"hash": digest, "caption": caption}][-20:])
        return "Promo saved."

    async def cmd_promo(self, rest: str) -> str:
        if rest == "clear":
            await self.db.set_setting("promos", [])
            return "Saved promos cleared."
        if rest != "list":
            raise BadCommand("/promo add|list|clear")
        promos = await self.db.get_setting("promos", [])
        return "\n".join(f"{i}. {'image ' if p['hash'] else ''}{p['caption'][:60]}"
                         for i, p in enumerate(promos, 1)) or "No saved promos."

    async def cmd_skip(self, rest: str) -> str:
        keys = {"first": "skip_first", "last": "skip_last", "rescue": "rescue_first"}
        words = rest.split()
        if len(words) != 2 or words[0] not in keys:
            raise BadCommand("/skip first|last|rescue on|off")
        await self.db.set_setting(keys[words[0]], on_off(words[1]))
        return f"skip {words[0]}: {words[1]}"

    async def cmd_help(self, _: str) -> str:
        return HELP

    # ---- sources and targets ----
    async def cmd_addsource(self, rest: str) -> str:
        words = rest.split()
        if "rights=yes" not in words:
            raise BadCommand("add rights=yes only if you are authorised to use this content")
        backup = next((w[7:] for w in words if w.startswith("backup=")), None)
        words = [w for w in words if w != "rights=yes" and not w.startswith("backup=")]
        if len(words) not in (3, 4) or not re.fullmatch(r"[\w-]{1,32}", words[0]):
            raise BadCommand("/addsource <name> <vault_id> <from_link> [to_link] rights=yes")
        first = parse_post_link(words[2])
        if len(words) == 4:
            last = parse_post_link(words[3])
            if last[0] != first[0] or last[1] < first[1]:
                raise BadCommand("both links must be from one channel, oldest first")
        config = {"vault_channel_id": channel_id(words[1]), "from_post_link": words[2],
                  "to_post_link": words[3] if len(words) == 4 else None,
                  "mode": "backfill" if len(words) == 4 else "live",
                  "backup_channel_id": channel_id(backup) if backup else None,
                  "active": True, "rights_confirmed": True}
        await self.db.upsert_source(words[0], config)
        return f"Source {words[0]} saved ({config['mode']})."

    async def _set_source(self, name: str, active: bool) -> str:
        if not await self.db.sources.find_one({"source_id": name}):
            raise BadCommand("no such source")
        await self.db.upsert_source(name, {"active": active})
        return f"{name}: {'running' if active else 'paused'}"

    async def cmd_pause(self, rest: str) -> str:
        return await self._set_source(rest, False)

    async def cmd_resume(self, rest: str) -> str:
        if rest == "bot":
            await self.db.storage_bot_result(True)
            return "Storage bot work resumed."
        return await self._set_source(rest, True)

    async def _target(self, text: str) -> dict:
        target = await self.db.targets.find_one({"target_id": channel_id(text)})
        if not target:
            raise BadCommand("unknown target; use /addtarget first")
        return target

    async def cmd_addtarget(self, rest: str) -> str:
        words = rest.split()
        if len(words) not in (1, 2) or (len(words) == 2 and words[1] not in NOTIFY):
            raise BadCommand("/addtarget <chat_id> [all|none|first_last]")
        target_id = channel_id(words[0])
        old = await self.db.targets.find_one({"target_id": target_id}) or {}
        notify = words[1] if len(words) == 2 else old.get("notify", "all")
        await self.db.upsert_target(target_id, {"active": True, "notify": notify,
                                                "slots": old.get("slots", [])})
        return f"Target {target_id} saved (notify: {notify})."

    async def cmd_slot(self, rest: str) -> str:
        words = rest.split()
        adding = words[:1] == ["add"] and len(words) == 5
        if not adding and not (words[:1] == ["remove"] and len(words) == 4):
            raise BadCommand("/slot add <chat_id> 09:00 PM 10")
        target = await self._target(words[1])
        at = parse_time(words[2], words[3])
        slots = [s for s in target.get("slots", []) if s["time"] != at]
        if adding:
            if not words[4].isdigit() or not 1 <= int(words[4]) <= 1000:
                raise BadCommand("count must be 1 to 1000")
            slots.append({"time": at, "count": int(words[4])})
        slots.sort(key=lambda s: s["time"])
        await self.db.upsert_target(target["target_id"], {"slots": slots})
        total, cap = sum(s["count"] for s in slots), self.cfg.target_daily_cap
        warning = f"\nWarning: {total} posts a day, but the daily cap {cap} wins." \
            if total > cap else ""
        return f"Slots saved. {total} posts a day.{warning}"

    async def cmd_slots(self, _: str) -> str:
        lines = []
        for target in await self.db.active_targets():
            times = ", ".join(f"{show_time(s['time'])} x{s['count']}"
                              for s in target.get("slots", [])) or "no slots"
            lines.append(f"{target['target_id']} ({target.get('notify', 'all')}): {times}")
        return "\n".join(lines) or "No targets."

    # ---- storage bot and links ----
    async def _remember_bot(self) -> None:
        """Old names stay blocked for the second button."""
        active = await self.db.get_setting("active_bot")
        if active:
            names = set(await self.db.get_setting("bot_usernames", []))
            await self.db.set_setting("bot_usernames", sorted(names | {active["username"]}))

    async def cmd_setbot(self, rest: str) -> str:
        await self._remember_bot()
        report = await self.recovery.set_bot(rest)
        await self._remember_bot()
        return report

    async def cmd_setusername(self, rest: str) -> str:
        await self._remember_bot()
        report = await self.recovery.set_username(rest)
        await self._remember_bot()
        return report

    async def cmd_storagedb(self, rest: str) -> str:
        await self.db.set_setting("storage_db_channel", channel_id(rest))
        return "Storage bot database channel saved."

    async def cmd_restore(self, rest: str) -> str:
        return await self.recovery.restore(rest)

    async def cmd_permalink(self, rest: str) -> str:
        enabled = on_off(rest)
        await self.db.set_setting("permalink", enabled)
        if enabled:
            return "Permanent links on."
        return ("Permanent links off. Posts made while it is off stop working "
                "if the bot is banned.")

    async def cmd_domain(self, rest: str) -> str:
        host = rest.lower()
        if not cf.HOST.fullmatch(host) or not await cf.domain_healthy(self.http, host):
            raise BadCommand("that host did not answer /health; domain unchanged")
        await self.db.set_setting("domain", host)
        return f"New posts use {host}. Keep the old domain attached for earlier buttons."

    async def cmd_cfcheck(self, _: str) -> str:
        active = await self.d1.get_active()
        domain = await self.db.get_setting("domain", self.cfg.public_domain)
        permalink = await self.db.get_setting("permalink", True)
        lines = [f"Active: {active['username'] if active else 'none'}",
                 f"Generation: {active['generation'] if active else '-'}",
                 f"Permanent links: {'on' if permalink else 'off'}",
                 f"D1 rows: {await self.d1.count_links()}"]
        batch = active and await self.db.batches.find_one(
            {"state": "published", "taken_down": False,
             "bot_generation": int(active["generation"])})
        if batch:
            ok, detail = await cf.check_redirect(self.http, domain, batch["code"],
                                                 active["username"], batch["start_payload"])
            lines.append(f"Redirect test: {'OK' if ok else 'FAILED, ' + detail}")
        else:
            lines.append("Redirect test: no published link to test")
        return "\n".join(lines)

    # ---- switches and post settings ----
    async def cmd_features(self, _: str) -> str:
        states = await self.db.get_setting("features", {})
        lines = [f"{s}: {'on' if states.get(s, True) else 'off'}" for s in SWITCHES]
        if await self.db.get_setting("stop_all", False):
            lines.insert(0, "STOP ALL is active")
        return "\n".join(lines)

    async def cmd_toggle(self, rest: str) -> str:
        words = rest.split()
        if len(words) != 2 or words[0] not in SWITCHES:
            raise BadCommand("/toggle <name> on|off; names: " + ", ".join(SWITCHES))
        states = await self.db.get_setting("features", {})
        await self.db.set_setting("features", states | {words[0]: on_off(words[1])})
        return f"{words[0]}: {words[1]}"

    async def cmd_stopall(self, _: str) -> str:
        await self.db.set_setting("stop_all", True)
        return "All new work stopped. Redirects keep working."

    async def cmd_startall(self, _: str) -> str:
        await self.db.set_setting("stop_all", False)
        return "Resumed with your earlier switches."

    async def cmd_wl(self, rest: str) -> str:
        action, _, value = rest.partition(" ")
        words, value = await self.db.get_setting("whitelist", []), value.strip()
        if action == "list":
            return "\n".join(words) or "Whitelist is empty: captioned media is skipped."
        if action not in ("add", "remove") or not value:
            raise BadCommand("/wl add|remove|list [text]")
        words = [w for w in words if w.lower() != value.lower()]
        await self.db.set_setting("whitelist", words + ([value] if action == "add" else []))
        return "Whitelist saved."

    async def cmd_caption(self, rest: str) -> str:
        action, _, value = rest.partition(" ")
        if action == "off" and not value:
            await self.db.set_setting("vault_caption", "")
        elif action == "set" and 0 < len(value.strip()) <= 1024:
            await self.db.set_setting("vault_caption", value.strip())
        else:
            raise BadCommand("/caption set <text> (max 1024) or /caption off")
        return "Vault caption saved."

    async def cmd_button(self, rest: str) -> str:
        if rest == "off":
            await self.db.set_setting("button", None)
            return "Second button removed."
        parts = [p.strip() for p in rest.split("|")]
        color = parts[2].lower() if len(parts) == 3 else "green"
        if len(parts) not in (2, 3) or not parts[0] or color not in STYLES:
            raise BadCommand("/button <text> | <url> | blue|green|red")
        await self._remember_bot()
        url = validate_button_url(parts[1], set(await self.db.get_setting("bot_usernames", [])))
        await self.db.set_setting("button", {"text": parts[0], "url": url, "color": color})
        return "Second button saved."

    async def cmd_backupnow(self, _: str) -> str:
        await self.db.set_setting("backup_last_run", None)
        return "Backup queued."

    async def cmd_restorevault(self, rest: str) -> str:
        words = rest.split()
        if len(words) != 2:
            raise BadCommand("/restorevault <source_name> <new_vault_id>")
        return await Backup(self.worker).start_restore(words[0], channel_id(words[1]))

    # ---- status, retry, takedown ----
    async def cmd_stats(self, _: str) -> str:
        states = ("discovered", "fetching", "vaulted", "linked", "publishing", "published",
                  "retry_wait", "needs_review", "dead")
        lines = [f"{s}: {await self.db.batches.count_documents({'state': s})}" for s in states]
        lines.append(f"unassigned posts: {await self.db.stock(unique=True)}")
        return "\n".join(lines)

    async def cmd_health(self, _: str) -> str:
        failures = await self.db.meta.find_one({"_id": "storage_bot_failures"})
        review = await self.db.batches.find(
            {"state": {"$in": ["needs_review", "dead"]}, "taken_down": False}
        ).sort("created_at", -1).limit(10).to_list()
        lines = [await self.recovery.status(),
                 f"Storage bot failures in a row: {failures['value'] if failures else 0}"]
        lines += [f"{b['code']} {b['state']}: {b.get('last_error', '')[:80]}" for b in review]
        return "\n".join(lines)

    async def cmd_retry(self, rest: str) -> str:
        if rest == "all":
            docs = await self.db.batches.find(
                {"state": {"$in": ["needs_review", "dead"]}, "taken_down": False}).to_list()
            codes = [d["code"] for d in docs]
        else:
            codes = [rest]
        count = sum([await self.db.retry_review(code) for code in codes])
        return f"{count} batch(es) queued again."

    async def cmd_takedown(self, rest: str) -> str:
        found = await self.db.takedown(rest)
        if not found:
            raise BadCommand("unknown code")
        batch, copies = found["batch"], found["copies"]
        vault, ids = batch.get("vault_channel_id"), batch.get("vault_msg_ids") or []
        problems: list[str] = []

        async def step(label: str, action: Any) -> None:
            try:
                await action()
            except Exception as exc:
                problems.append(f"{label}: {type(exc).__name__}")

        async def delete_chunks(chat_id: int, target_ids: list[int]) -> None:
            for i in range(0, len(target_ids), 100):
                await self.user.delete(chat_id, target_ids[i:i + 100])

        async def storage_copy() -> None:  # must run while the vault files still exist
            channel = await self.db.get_setting("storage_db_channel")
            if not channel:
                problems.append("storage database channel not set: delete there by hand")
                return
            if not ids:
                return
            wanted: set[str] = set()
            for i in range(0, len(ids), 200):
                wanted |= set(file_ids(await self.user.messages(vault, ids[i:i + 200])))
            if not wanted:
                problems.append("no vault files found to match storage database channel: check by hand")
                return
            recent = await self.user.recent(channel, STORAGE_SCAN_LIMIT)
            matches = [m.id for m in recent if wanted & set(file_ids([m]))]
            if matches:
                await delete_chunks(channel, matches)
            else:
                problems.append("no copy found in storage database channel: check by hand")

        await step("storage database channel", storage_copy)
        if batch.get("db_channel_msg_id"):
            await step("DB post", lambda: self.user.delete(self.cfg.db_channel_id,
                                                           [batch["db_channel_msg_id"]]))
        elif batch.get("send_intent"):
            problems.append("a DB post may exist: check the DB channel")
        for copy in copies:
            await step(f"copy in {copy['target_id']}",
                       lambda c=copy: self.user.delete(c["target_id"], [c["msg_id"]]))
        for row in await self.db.deliveries.find({"code": rest, "status": "sending"}).to_list():
            problems.append(f"a copy may exist in {row['target_id']}: check by hand")
        await step("D1 row", lambda: self.d1.delete_link(rest))
        source = await self.db.sources.find_one({"source_id": batch.get("source_id")}) or {}
        if batch.get("backup_msg_ids") and source.get("backup_channel_id"):
            await step("backup copies", lambda: delete_chunks(
                source["backup_channel_id"], batch["backup_msg_ids"]))
        if ids:
            await step("vault copies", lambda: delete_chunks(vault, ids))
        if batch.get("lease_until") and batch["lease_until"] > now():
            problems.append("it was being processed: check the vault for stray files")
        head = f"{rest} taken down."
        return head if not problems else head + "\nNeeds attention:\n- " + "\n- ".join(problems)


def attach(worker: Worker, recovery: Recovery, http: Any, me_id: int) -> None:
    from pyrogram import filters
    from pyrogram.handlers import MessageHandler

    commands = Commands(worker, recovery, http)

    async def on_command(_: Any, message: Any) -> None:
        await commands.handle(message)

    worker.user.raw.add_handler(MessageHandler(on_command, filters.chat(me_id) & filters.text),
                                group=10)
