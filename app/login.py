"""Phone number + code + 2FA login in a terminal: python -m app.login

Stores the session encrypted in MongoDB. Nothing is printed or written to disk.
"""
from __future__ import annotations

import asyncio

from app.config import load_config
from app.models.db import Database
from app.userbot import seal


async def main() -> None:
    from pyrogram import Client

    cfg = load_config()
    db = Database.connect(cfg.mongo_uri, cfg.mongo_db)
    try:
        await db.ensure_salt(cfg.salt_fingerprint)
        client = Client("login", api_id=cfg.api_id, api_hash=cfg.api_hash, in_memory=True)
        async with client:  # asks for phone, code and password
            session = await client.export_session_string()
        await db.set_setting("userbot_session", seal(cfg.token_key, session))
        await db.set_setting("userbot_logged_out", False)
        await db.set_setting("logout_requested", False)
        print("Logged in. Session saved.")
    finally:
        await db.close()


if __name__ == "__main__":
    asyncio.run(main())
