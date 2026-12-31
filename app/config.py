"""Environment configuration. Standard library only.

    python -m app.config --check      validate the current environment
    python -m app.config --gen-keys   print new SALT, TOKEN_KEY, BACKUP_KEY
"""
from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import os
import re
import secrets
import sys
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import time
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

# Fixed rules from the spec; changing one is a code change, not an env change.
FETCH_QUIET_S = 15      # silence after a file that ends a link
FETCH_FIRST_S = 60      # wait for the first file ("please wait" texts do not end it)
FETCH_TIMEOUT_S = 1800
LINK_TIMEOUT_S = 180
STORAGE_BOT_FAIL_LIMIT = 3
BACKOFF_BASE_S = 5
BACKOFF_CAP_S = 3600
MAX_ATTEMPTS = 6
FLOOD_EXTRA_S = 15
IDLE_BACKOFF_MIN_S = 1
IDLE_BACKOFF_MAX_S = 30
SLOT_GRACE_MIN = 30
DB_BACKUPS_KEPT = 7
DB_BACKUP_AT = time(2, 0)
VAULT_BACKUP_AT = time(2, 30)
DAILY_CAP_RESET_AT = time(0, 0)


class ConfigError(Exception):
    """Lists every problem at once. Never contains a configured value."""


@dataclass(frozen=True, slots=True)
class Config:
    api_id: int
    api_hash: str = field(repr=False)
    userbot_session: str | None = field(repr=False)  # optional: QR login stores it in MongoDB
    control_bot_token: str = field(repr=False)
    admin_id: int
    mongo_uri: str = field(repr=False)
    mongo_db: str
    salt: str = field(repr=False)
    token_key: bytes = field(repr=False)
    backup_key: bytes = field(repr=False)
    db_channel_id: int
    db_backup_chat_id: int
    public_domain: str  # initial value; /domain overrides it in MongoDB
    cf_account_id: str
    cf_d1_database_id: str
    cf_api_token: str = field(repr=False)
    port: int
    tz_name: str
    request_delay_s: int
    post_gap_s: int
    post_gap_jitter_s: int
    global_sends_per_min: int
    target_sends_per_min: int
    target_daily_cap: int
    stock_alert_days: int
    lease_ttl_s: int
    heartbeat_s: int
    queue_maxsize: int

    @property
    def tz(self) -> ZoneInfo:
        return ZoneInfo(self.tz_name)

    @property
    def salt_fingerprint(self) -> str:
        """Stored in meta on first start; a mismatch later must stop the app."""
        return hmac.new(self.salt.encode(), b"salt-fingerprint-v1", hashlib.sha256).hexdigest()


_DOMAIN = re.compile(r"(?=.{4,253}$)([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}")


def load_config(env: Mapping[str, str] | None = None) -> Config:
    env = os.environ if env is None else env
    errors: list[str] = []

    def text(name: str, pattern: str | None = None, hint: str = "") -> str:
        value = env.get(name, "").strip()
        if not value:
            errors.append(f"{name} is missing")
        elif pattern and not re.fullmatch(pattern, value):
            errors.append(f"{name} has a wrong format{': ' + hint if hint else ''}")
        return value

    def number(name: str, default: int | None = None, lo: int | None = None,
               hi: int | None = None) -> int:
        raw = env.get(name, "").strip()
        if not raw:
            if default is None:
                errors.append(f"{name} is missing")
                return 0
            return default
        try:
            value = int(raw)
        except ValueError:
            errors.append(f"{name} must be a whole number")
            return default or 0
        if (lo is not None and value < lo) or (hi is not None and value > hi):
            errors.append(f"{name} is out of range ({lo} to {hi})")
        return value

    def key(name: str) -> bytes:
        value = text(name)
        if not value:
            return b""
        try:
            if not re.fullmatch(r"[A-Za-z0-9_-]{43}=?", value):
                raise ValueError
            return base64.urlsafe_b64decode(value.rstrip("=") + "=")
        except (ValueError, binascii.Error):
            errors.append(f"{name} must be 32 bytes in base64url (use --gen-keys)")
            return b""

    salt = text("SALT")
    if salt and len(salt) < 32:
        errors.append("SALT must be at least 32 characters")
    token_key, backup_key = key("TOKEN_KEY"), key("BACKUP_KEY")
    if token_key and token_key == backup_key:
        errors.append("TOKEN_KEY and BACKUP_KEY must be different")

    domain = text("PUBLIC_DOMAIN").lower()
    if domain and (not _DOMAIN.fullmatch(domain) or domain in {"t.me", "telegram.me"}):
        errors.append("PUBLIC_DOMAIN must be your host name only, without https:// or a path")

    channel = r"-100\d{5,}"
    db_channel = text("DB_CHANNEL_ID", channel, "it starts with -100")
    backup_chat = text("DB_BACKUP_CHAT_ID", channel, "use a private channel, starts with -100")
    if db_channel and db_channel == backup_chat:
        errors.append("DB_BACKUP_CHAT_ID must not be the public DB channel")

    tz_name = env.get("TZ_NAME", "").strip() or "Asia/Kolkata"
    try:
        ZoneInfo(tz_name)
    except (ZoneInfoNotFoundError, ValueError):
        errors.append("TZ_NAME is unknown (is the tzdata package installed?)")

    values = dict(
        api_id=number("API_ID", lo=1),
        api_hash=text("API_HASH", r"[0-9a-fA-F]{32}", "32 hex characters"),
        userbot_session=env.get("USERBOT_SESSION", "").strip() or None,
        control_bot_token=text("CONTROL_BOT_TOKEN", r"\d+:[A-Za-z0-9_-]{30,}"),
        admin_id=number("ADMIN_ID", lo=1),
        mongo_uri=text("MONGO_URI", r"mongodb(\+srv)?://\S+", "mongodb:// or mongodb+srv://"),
        mongo_db=text("MONGO_DB", r"[A-Za-z0-9_-]{1,63}"),
        salt=salt,
        token_key=token_key,
        backup_key=backup_key,
        db_channel_id=db_channel,
        db_backup_chat_id=backup_chat,
        public_domain=domain,
        cf_account_id=text("CF_ACCOUNT_ID", r"[0-9a-f]{32}"),
        cf_d1_database_id=text("CF_D1_DATABASE_ID", r"[0-9a-f-]{36}"),
        cf_api_token=text("CF_API_TOKEN"),
        port=number("PORT", 8000, 1, 65535),
        tz_name=tz_name,
        request_delay_s=number("REQUEST_DELAY_S", 3, 1, 60),
        post_gap_s=number("POST_GAP_S", 60, 3, 3600),
        post_gap_jitter_s=number("POST_GAP_JITTER_S", 15, 0, 600),
        global_sends_per_min=number("GLOBAL_SENDS_PER_MIN", 20, 1, 30),
        target_sends_per_min=number("TARGET_SENDS_PER_MIN", 10, 1, 20),
        target_daily_cap=number("TARGET_DAILY_CAP", 200, 1, 1000),
        stock_alert_days=number("STOCK_ALERT_DAYS", 2, 0, 90),
        lease_ttl_s=number("LEASE_TTL_S", 90, 30, 600),
        heartbeat_s=number("HEARTBEAT_S", 20, 5, 200),
        queue_maxsize=number("QUEUE_MAXSIZE", 100, 1, 10000),
    )
    # A lease must survive two missed heartbeats, or a second worker can take over too early.
    if values["heartbeat_s"] * 3 > values["lease_ttl_s"]:
        errors.append("LEASE_TTL_S must be at least 3 times HEARTBEAT_S")
    if values["post_gap_jitter_s"] > values["post_gap_s"]:
        errors.append("POST_GAP_JITTER_S must not exceed POST_GAP_S")
    if values["target_sends_per_min"] > values["global_sends_per_min"]:
        errors.append("TARGET_SENDS_PER_MIN must not exceed GLOBAL_SENDS_PER_MIN")

    if errors:
        raise ConfigError("Invalid configuration:\n- " + "\n- ".join(errors))
    values["db_channel_id"] = int(db_channel)
    values["db_backup_chat_id"] = int(backup_chat)
    return Config(**values)


def generate_keys() -> dict[str, str]:
    def key() -> str:
        return base64.urlsafe_b64encode(secrets.token_bytes(32)).decode()

    return {"SALT": secrets.token_urlsafe(48), "TOKEN_KEY": key(), "BACKUP_KEY": key()}


def main(argv: list[str]) -> int:
    if argv == ["--gen-keys"]:
        print("\n".join(f"{k}={v}" for k, v in generate_keys().items()))
        print("# Save these offline. Never change SALT after first start.", file=sys.stderr)
        return 0
    if argv == ["--check"]:
        try:
            load_config()
        except ConfigError as exc:
            print(exc, file=sys.stderr)
            return 1
        print("Configuration OK")
        return 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
