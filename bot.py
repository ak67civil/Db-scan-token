"""Telegram bot: scans a JSON export for bot tokens and channel IDs, checks
whether bot tokens are live, and builds channel invite links from a token
and a list of channel IDs."""

import asyncio
import logging
import mmap
import os
import re
import tempfile
import time

import aiohttp
from pyrogram import Client, filters
from pyrogram.types import InlineKeyboardMarkup, InlineKeyboardButton

logging.basicConfig(level=logging.INFO)
logging.getLogger("pyrogram").setLevel(logging.WARNING)
log = logging.getLogger("scanner")

API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
BOT_TOKEN = os.environ["BOT_TOKEN"]
OWNER_ID = int(os.environ["OWNER_ID"])

MAX_FILE_MB = 100          # Upload limit for a file sent to the bot.
INLINE_MAX = 10            # Up to this many result lines are shown as a message.
REQUEST_DELAY = 0.1        # Pause between API calls, to respect limits.
API_BASE = "https://api.telegram.org"

TOKEN_RE = re.compile(rb"(?<!\d)\d{6,12}:[A-Za-z0-9_-]{35}(?![A-Za-z0-9_-])")
CHANNEL_RE = re.compile(rb"(?<!\d)-100\d{10}(?!\d)")

app = Client(
    "scanner",
    api_id=API_ID,
    api_hash=API_HASH,
    bot_token=BOT_TOKEN,
    in_memory=True,
)

job_lock = asyncio.Lock()  # Only one heavy job runs at a time.
pending = {}               # Per-user state for the interactive flows.


# ----------------------------- Extraction ---------------------------------

def extract_tokens(data):
    """Return unique bot tokens in order of appearance."""
    return list(dict.fromkeys(m.group().decode() for m in TOKEN_RE.finditer(data)))


def extract_channels(data):
    """Return unique channel IDs in order of appearance."""
    return list(dict.fromkeys(m.group().decode() for m in CHANNEL_RE.finditer(data)))


def write_report(path, tokens, channels):
    """Write the JSON-scan results to a text file."""
    lines = [f"BOT TOKENS ({len(tokens)})", "-" * 40]
    lines += tokens or ["None found"]
    lines += ["", f"CHANNEL IDS ({len(channels)})", "-" * 40]
    lines += channels or ["None found"]
    with open(path, "w", encoding="utf-8") as file:
        file.write("\n".join(lines) + "\n")


def scan_file(path):
    """Scan a JSON file and return its bot tokens and channel IDs."""
    with open(path, "rb") as file:
        with mmap.mmap(file.fileno(), 0, access=mmap.ACCESS_READ) as data:
            return extract_tokens(data), extract_channels(data)


async def read_document(message):
    """Download a sent document and return its raw bytes."""
    with tempfile.TemporaryDirectory() as folder:
        path = os.path.join(folder, "input")
        saved = await message.download(file_name=path)
        if not saved:
            raise RuntimeError("Download failed")
        with open(saved, "rb") as file:
            return file.read()


# ------------------------------ API helper ---------------------------------

async def api_call(session, token, method, params=None):
    """Call one Telegram Bot API method. Returns (ok, result_or_error)."""
    url = f"{API_BASE}/bot{token}/{method}"
    for _ in range(2):  # One retry, used only for rate limiting.
        try:
            async with session.post(url, json=params or {}) as response:
                payload = await response.json()
        except Exception as error:
            return False, str(error)
        if payload.get("ok"):
            return True, payload["result"]
        if payload.get("error_code") == 429:
            retry_after = payload.get("parameters", {}).get("retry_after", 1)
            await asyncio.sleep(retry_after + 0.5)
            continue
        return False, payload.get("description", "unknown error")
    return False, "rate limited"


async def deliver(message, title, lines, filename):
    """Send results inline when short, otherwise as a text file."""
    if not lines:
        return
    if len(lines) <= INLINE_MAX:
        await message.reply_text(title + "\n" + "\n".join(lines))
        return
    with tempfile.TemporaryDirectory() as folder:
        path = os.path.join(folder, filename)
        with open(path, "w", encoding="utf-8") as file:
            file.write("\n".join(lines) + "\n")
        await message.reply_document(path, caption=title)


# --------------------------- Token checking --------------------------------

async def check_tokens(status, tokens):
    """Validate each bot token. Returns (working, dead)."""
    async with aiohttp.ClientSession() as session:
        working, dead = [], []
        total = len(tokens)
        last_update = 0.0

        for index, token in enumerate(tokens, start=1):
            ok, result = await api_call(session, token, "getMe")
            if ok and isinstance(result, dict):
                username = result.get("username")
                label = f"@{username}" if username else str(result.get("id"))
                working.append((token, label))
            else:
                dead.append(token)

            if total > 1 and time.monotonic() - last_update > 4:
                last_update = time.monotonic()
                try:
                    await status.edit_text(
                        f"Checking tokens: {index}/{total}\n"
                        f"Working: {len(working)}  Dead: {len(dead)}"
                    )
                except Exception:
                    pass  # A failed progress update must not stop the job.

            await asyncio.sleep(REQUEST_DELAY)

        return working, dead


async def run_check_token(message, tokens):
    """Run the full token-check job for one or more tokens."""
    status = await message.reply_text("Checking the token(s)...", quote=True)
    try:
        async with job_lock:
            working, dead = await check_tokens(status, tokens)

        await status.edit_text(
            f"Done. Checked {len(tokens)} token(s).\n"
            f"Working: {len(working)}\n"
            f"Dead or invalid: {len(dead)}"
        )
        await deliver(
            message,
            f"WORKING TOKENS ({len(working)})",
            [f"{label} -> {token}" for token, label in working],
            "working_tokens.txt",
        )
        await deliver(
            message,
            f"DEAD OR INVALID TOKENS ({len(dead)})",
            dead,
            "dead_tokens.txt",
        )
    except Exception:
        log.exception("Token-check job failed")
        await status.edit_text("The check failed. Please try again.")


# --------------------------- Invite-link job -------------------------------

async def build_links(status, token, channels):
    """Create an invite link for each channel. Returns (username, working, failed)."""
    async with aiohttp.ClientSession() as session:
        ok, me = await api_call(session, token, "getMe")
        if not ok:
            return None, [], []

        working, failed = [], []
        total = len(channels)
        last_update = 0.0

        for index, channel_id in enumerate(channels, start=1):
            ok, result = await api_call(
                session, token, "createChatInviteLink", {"chat_id": int(channel_id)}
            )
            if ok and isinstance(result, dict) and result.get("invite_link"):
                working.append((channel_id, result["invite_link"]))
            else:
                failed.append(channel_id)

            if time.monotonic() - last_update > 4:
                last_update = time.monotonic()
                try:
                    await status.edit_text(
                        f"Processing channels: {index}/{total}\n"
                        f"Working: {len(working)}  Failed: {len(failed)}"
                    )
                except Exception:
                    pass  # A failed progress update must not stop the job.

            await asyncio.sleep(REQUEST_DELAY)

        return me.get("username"), working, failed


async def run_join_link(message, token, channels):
    """Run the full invite-link job for one token and channel list."""
    status = await message.reply_text("Validating the bot token...", quote=True)
    try:
        async with job_lock:
            username, working, failed = await build_links(status, token, channels)

        if username is None and not working and not failed:
            await status.edit_text(
                "The bot token is invalid or Telegram rejected it. Please check and try again."
            )
            return

        bot_name = f"@{username}" if username else "the bot"
        await status.edit_text(
            f"Done. Processed {len(working) + len(failed)} channels with {bot_name}.\n"
            f"Working: {len(working)}\n"
            f"Failed (bot not admin or no rights): {len(failed)}"
        )

        await deliver(
            message,
            f"WORKING INVITE LINKS ({len(working)})",
            [f"{cid} -> {link}" for cid, link in working],
            "invite_links.txt",
        )
        await deliver(
            message,
            f"FAILED CHANNEL IDS ({len(failed)})",
            failed,
            "failed_ids.txt",
        )
    except Exception:
        log.exception("Join-link job failed")
        await status.edit_text("The job failed. Please try again.")


# ------------------------------ Handlers -----------------------------------

@app.on_message(filters.private & filters.user(OWNER_ID) & filters.command("start"))
async def start_handler(_, message):
    pending.pop(message.from_user.id, None)
    await message.reply_text(
        "Available actions:\n\n"
        "1. Send a .json file to extract all bot tokens and channel IDs.\n"
        "2. /check_token - check whether bot tokens are live.\n"
        "3. /join_link - build channel invite links from a token and channel IDs."
    )


@app.on_message(filters.private & filters.user(OWNER_ID) & filters.command("check_token"))
async def check_token_handler(_, message):
    pending[message.from_user.id] = {"await": "check_tokens"}
    await message.reply_text(
        "Send the bot token(s) to check: one per line as text, or a .txt file."
    )


@app.on_message(filters.private & filters.user(OWNER_ID) & filters.command("join_link"))
async def join_link_handler(_, message):
    pending.pop(message.from_user.id, None)
    keyboard = InlineKeyboardMarkup(
        [
            [InlineKeyboardButton("Token + IDs in one file", callback_data="jl:combined")],
            [InlineKeyboardButton("Only channel IDs (I will send the token)", callback_data="jl:separate")],
        ]
    )
    await message.reply_text("Choose how you want to provide the data:", reply_markup=keyboard)


@app.on_callback_query(filters.user(OWNER_ID))
async def callback_handler(_, query):
    user_id = query.from_user.id
    if query.data == "jl:combined":
        pending[user_id] = {"await": "combined_file"}
        await query.message.edit_text(
            "Send a .txt file with the bot token on the first line and the channel IDs below it."
        )
    elif query.data == "jl:separate":
        pending[user_id] = {"await": "token"}
        await query.message.edit_text("Send the bot token as a text message.")
    await query.answer()


@app.on_message(filters.private & filters.user(OWNER_ID) & filters.document)
async def document_handler(_, message):
    user_id = message.from_user.id
    state = pending.get(user_id)
    document = message.document

    if document.file_size and document.file_size > MAX_FILE_MB * 1024 * 1024:
        await message.reply_text(f"File is too large. The limit is {MAX_FILE_MB} MB.")
        return

    # Token-check flow: a file of tokens is expected.
    if state and state["await"] == "check_tokens":
        data = await read_document(message)
        tokens = extract_tokens(data)
        pending.pop(user_id, None)
        if not tokens:
            await message.reply_text("No bot tokens found in the file.")
            return
        await run_check_token(message, tokens)
        return

    # Join-link flow: a file is expected as combined input or as the channel-ID list.
    if state and state["await"] in ("combined_file", "ids"):
        data = await read_document(message)
        channels = extract_channels(data)

        if state["await"] == "combined_file":
            tokens = extract_tokens(data)
            if not tokens:
                await message.reply_text("No bot token found in the file. Please send it again.")
                return
            token = tokens[0]
        else:
            token = state["token"]

        pending.pop(user_id, None)
        if not channels:
            await message.reply_text("No channel IDs found in the file.")
            return
        await run_join_link(message, token, channels)
        return

    # Default flow: scan a JSON export.
    if not (document.file_name or "").lower().endswith(".json"):
        await message.reply_text("Send a .json file to scan, or use /check_token or /join_link.")
        return

    status = await message.reply_text("File received. Scanning...", quote=True)
    try:
        async with job_lock:
            with tempfile.TemporaryDirectory() as folder:
                source = os.path.join(folder, "input.json")
                report = os.path.join(folder, "scan_result.txt")
                saved = await message.download(file_name=source)
                if not saved:
                    raise RuntimeError("Download failed")
                tokens, channels = await asyncio.to_thread(scan_file, saved)
                write_report(report, tokens, channels)
                await message.reply_document(
                    report,
                    caption=f"Scan complete\n\nBot tokens: {len(tokens)}\nChannel IDs: {len(channels)}",
                    quote=True,
                )
        await status.delete()
    except Exception:
        log.exception("Scan failed")
        await status.edit_text("The scan failed. Please send the file again.")


@app.on_message(filters.private & filters.user(OWNER_ID) & filters.text)
async def text_handler(_, message):
    if message.text.startswith("/"):
        return  # Commands are handled elsewhere.

    user_id = message.from_user.id
    state = pending.get(user_id)
    if not state:
        return

    if state["await"] == "check_tokens":
        tokens = extract_tokens(message.text.encode())
        pending.pop(user_id, None)
        if not tokens:
            await message.reply_text("No valid bot tokens found. Please send them again.")
            return
        await run_check_token(message, tokens)
    elif state["await"] == "token":
        tokens = extract_tokens(message.text.encode())
        if not tokens:
            await message.reply_text("That does not look like a valid bot token. Please send it again.")
            return
        pending[user_id] = {"await": "ids", "token": tokens[0]}
        await message.reply_text(
            "Token received. Now send the channel IDs as a .txt file, or a single ID as text."
        )
    elif state["await"] == "ids":
        channels = extract_channels(message.text.encode())
        if not channels:
            await message.reply_text("No valid channel IDs found. Please send them again.")
            return
        token = state["token"]
        pending.pop(user_id, None)
        await run_join_link(message, token, channels)


if __name__ == "__main__":
    log.info("Bot is starting")
    app.run()
