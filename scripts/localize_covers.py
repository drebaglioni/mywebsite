#!/usr/bin/env python3
"""Save Library covers into this site, so they no longer load from other websites.

Run it from the project folder after syncing the Library:

    python3 scripts/localize_covers.py

Needs Pillow (python3 -m pip install Pillow). Covers already saved are skipped, unless
the cover was changed in Obsidian since.
Any cover that cannot be downloaded keeps loading from its original address.
"""

from __future__ import annotations

import io
import json
import re
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from PIL import Image

ROOT = Path(__file__).resolve().parents[1]
FOLDER = Path("assets/images/library")
MANIFEST = ROOT / "data/library-covers.json"
MAX_WIDTH = 464
MIN_WIDTH = 60


def isbn10(isbn: str) -> str:
    """Convert a 978 ISBN to the older ten-character form used in Amazon image addresses."""
    if len(isbn) != 13 or not isbn.startswith("978"):
        return isbn if len(isbn) == 10 else ""
    digits = isbn[3:12]
    check = (11 - sum(int(digit) * (10 - place) for place, digit in enumerate(digits)) % 11) % 11
    return digits + ("X" if check == 10 else str(check))


def source(item: dict) -> str:
    """The address the page would otherwise load. scripts/library.js works it out the same way."""
    if item.get("cover_image"):
        return item["cover_image"]
    return f"https://covers.openlibrary.org/b/isbn/{item['isbn']}-L.jpg?default=false" if item.get("isbn") else ""


def addresses(item: dict) -> list[str]:
    found = []
    cover = (item.get("cover_image") or "").strip()
    if cover.startswith("http"):
        found.append(cover)
    isbn = re.sub(r"[^0-9X]", "", (item.get("isbn") or "").upper())
    if isbn:
        found.append(f"https://covers.openlibrary.org/b/isbn/{isbn}-L.jpg?default=false")
        if isbn10(isbn):
            found.append(f"https://m.media-amazon.com/images/P/{isbn10(isbn)}.01._SCLZZZZZZZ_.jpg")
    return list(dict.fromkeys(found))


def save(item: dict) -> tuple[str, str | None, str]:
    problem = "no cover address"
    for address in addresses(item):
        try:
            request = urllib.request.Request(address, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(request, timeout=20) as response:
                image = Image.open(io.BytesIO(response.read())).convert("RGB")
            if image.width < MIN_WIDTH:
                raise ValueError("image is only a placeholder")
            image.thumbnail((MAX_WIDTH, MAX_WIDTH * 2))
            path = FOLDER / f"{item['id']}.webp"
            image.save(ROOT / path, quality=78, method=6)
            return item["id"], source(item), ""
        except Exception as error:  # Report it and carry on with the next cover.
            problem = f"{address}: {error}"
    return item["id"], None, problem


def main() -> None:
    items = json.loads((ROOT / "data/library.json").read_text(encoding="utf-8"))
    saved = json.loads(MANIFEST.read_text(encoding="utf-8")) if MANIFEST.exists() else {}
    (ROOT / FOLDER).mkdir(parents=True, exist_ok=True)
    missing = [item for item in items if addresses(item) and saved.get(item["id"]) != source(item)]
    with ThreadPoolExecutor(6) as pool:
        for item_id, address, problem in pool.map(save, missing):
            if address:
                saved[item_id] = address
            else:
                print(f"Not saved: {item_id} ({problem})")
    MANIFEST.write_text(json.dumps(dict(sorted(saved.items())), indent=0) + "\n", encoding="utf-8")
    print(f"{len(saved)} covers are now stored in the site.")


if __name__ == "__main__":
    main()
