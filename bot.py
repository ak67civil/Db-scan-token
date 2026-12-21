"""Telegram bot that extracts bot tokens and channel IDs from a JSON export."""

import asyncio
import logging
import mmap
import os
import re
import tempfile
import time

from pyrogram import Client, filters

logging.basicConfig(level=logging.INFO)
logging.getLogger("pyrogram").setLevel(logging.WARNING)
log = logging.getLogger("scanner")

API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
BOT_TOKEN = os.environ["BOT_TOKEN"]
OWNER_ID = int(os.environ["OWNER_ID"])

MAX_FILE_MB = 100

TOKEN_RE = re.compile(rb"(?<!\d)\d{6,12}:[A-Za-z0-9_-]{35}(?![A-Za-z0-9_-])")
CHANNEL_RE = re.compile(rb"(?<!\d)-100\d{10}(?!\d)")

app = Client(
    "scanner",
    api_id=API_ID,
    api_hash=API_HASH,
    bot_token=BOT_TOKEN,
    in_memory=True,
)
scan_lock = asyncio.Lock()


def scan_file(path):
    """Return unique bot tokens and channel IDs in order of appearance."""
    with open(path, "rb") as file:
        with mmap.mmap(file.fileno(), 0, access=mmap.ACCESS_READ) as data:
            tokens = dict.fromkeys(m.group().decode() for m in TOKEN_RE.finditer(data))
            channels = dict.fromkeys(m.group().decode() for m in CHANNEL_RE.finditer(data))
    return list(tokens), list(channels)


def write_report(path, tokens, channels):
    """Write the scan results to a text file."""
    lines = [f"BOT TOKENS ({len(tokens)})", "-" * 40]
    lines += tokens or ["None found"]
    lines += ["", f"CHANNEL IDS ({len(channels)})", "-" * 40]
    lines += channels or ["None found"]
    with open(path, "w", encoding="utf-8") as file:
        file.write("\n".join(lines) + "\n")


@app.on_message(filters.private & filters.user(OWNER_ID) & filters.command("start"))
async def start_handler(_, message):
    await message.reply_text(
        "Send me a JSON file exported from your database.\n\n"
        "I will scan it and return all bot tokens and channel IDs in a text file."
    )


@app.on_message(filters.private & filters.user(OWNER_ID) & filters.document)
async def document_handler(_, message):
    document = message.document
    if not (document.file_name or "").lower().endswith(".json"):
        await message.reply_text("Unsupported file type. Please send a .json file.")
        return
    if not document.file_size:
        await message.reply_text("This file is empty.")
        return
    if document.file_size > MAX_FILE_MB * 1024 * 1024:
        await message.reply_text(f"File is too large. The limit is {MAX_FILE_MB} MB.")
        return

    status = await message.reply_text("File received. Waiting to start...", quote=True)
    last_update = 0.0

    async def progress(current, total):
        nonlocal last_update
        if time.monotonic() - last_update < 5:
            return
        last_update = time.monotonic()
        try:
            await status.edit_text(f"Downloading: {current * 100 // total}%")
        except Exception:
            pass  # A failed progress update must not stop the download.

    try:
        # Process one file at a time; temporary files are removed automatically.
        async with scan_lock:
            with tempfile.TemporaryDirectory() as folder:
                source = os.path.join(folder, "input.json")
                report = os.path.join(folder, "scan_result.txt")

                saved = await message.download(file_name=source, progress=progress)
                if not saved:
                    raise RuntimeError("Download failed")

                await status.edit_text("Scanning the file...")
                tokens, channels = await asyncio.to_thread(scan_file, saved)
                write_report(report, tokens, channels)

                await message.reply_document(
                    report,
                    caption=(
                        "Scan complete\n\n"
                        f"Bot tokens: {len(tokens)}\n"
                        f"Channel IDs: {len(channels)}"
                    ),
                    quote=True,
                )
        await status.delete()
    except Exception:
        log.exception("Scan failed")
        await status.edit_text("The scan failed. Please send the file again.")


if __name__ == "__main__":
    log.info("Bot is starting")
    app.run()
