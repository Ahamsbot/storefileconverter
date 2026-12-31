"""Drops the file bot's promo files. Rules ported from the earlier Telethon bot."""
from __future__ import annotations

import difflib
import io
import re
from collections.abc import Awaitable, Callable
from typing import Any

PROMO_CAPTION_SIMILARITY = 0.85
PROMO_HASH_DISTANCE = 10  # of 64 bits
KEEP_SIMILARITY = 0.9
KEEP_MAX_LEN = 60  # a shared @handle only counts in a short caption


def normalize(text: str | None) -> str:
    return re.sub(r"[^\w@]+", " ", (text or "").lower()).strip()


def caption_allowed(caption: str | None, whitelist: list[str]) -> bool:
    """No caption, or one that matches the whitelist."""
    cap = normalize(caption)
    if not cap:
        return True
    for entry in whitelist:
        want = normalize(entry)
        if not want:
            continue
        if want in cap or difflib.SequenceMatcher(None, cap, want).ratio() >= KEEP_SIMILARITY:
            return True
        handles = set(re.findall(r"@\w{4,}", want))
        if len(cap) <= KEEP_MAX_LEN and handles & set(re.findall(r"@\w{4,}", cap)):
            return True
    return False


def image_hash(data: bytes) -> str | None:
    """64-bit difference hash as hex; None for a bad image."""
    try:
        from PIL import Image
        image = Image.open(io.BytesIO(data)).convert("L").resize((9, 8), Image.LANCZOS)
        pixels = list(image.get_flattened_data() if hasattr(image, "get_flattened_data")
                      else image.getdata())
    except Exception:
        return None
    bits = 0
    for row in range(8):
        for col in range(8):
            bits = (bits << 1) | (pixels[row * 9 + col] > pixels[row * 9 + col + 1])
    return f"{bits:016x}"


def matches_saved(caption: str | None, digest: str | None, is_photo: bool,
                  promos: list[dict]) -> bool:
    cap = normalize(caption)
    for promo in promos:
        if is_photo and digest and promo.get("hash"):
            if bin(int(digest, 16) ^ int(promo["hash"], 16)).count("1") <= PROMO_HASH_DISTANCE:
                return True
        # an image promo never removes a video by caption alone
        if cap and promo.get("caption") and (is_photo or not promo.get("hash")):
            ratio = difflib.SequenceMatcher(None, cap, promo["caption"]).ratio()
            if ratio >= PROMO_CAPTION_SIMILARITY:
                return True
    return False


async def select_files(media: list[Any], is_promo: Callable[[Any], Awaitable[bool]],
                       skip_first: bool, skip_last: bool, rescue_first: bool) -> list[Any]:
    """media is in arrival order. is_promo applies the caption and saved-promo rules."""
    first, held, later_promo = None, None, 0
    kept: list[Any] = []
    for message in media:
        if skip_first and first is None:
            first = message
            continue
        if await is_promo(message):
            later_promo += 1
            continue
        if skip_last:
            if held is not None:
                kept.append(held)
            held = message
        else:
            kept.append(message)
    # If a promo was already removed, the last file is a real one.
    if held is not None and (first is not None or later_promo):
        kept.append(held)
    # Some bots send the promo last: then "skip first" removed the only real file.
    if not kept and first is not None and later_promo and rescue_first:
        if not await is_promo(first):
            kept.append(first)
    return kept
