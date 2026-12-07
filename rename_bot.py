import asyncio
import os
import re
import shutil
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

import psutil
from bson.binary import Binary
from pymongo import MongoClient, ReturnDocument

# Python 3.12+: an event loop must exist before Pyrogram is imported.
loop = asyncio.new_event_loop()
asyncio.set_event_loop(loop)

from pyrogram import Client, filters


# ---------------- HEALTH SERVER ----------------
class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"OK")

    def log_message(self, format, *args):
        pass


def start_health_server():
    port = int(os.environ.get("PORT", 8080))
    server = HTTPServer(("0.0.0.0", port), HealthHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()


start_health_server()
BOT_START_TIME = time.time()


# ---------------- CONFIG (ENV ONLY - no secrets in code) ----------------
def required(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Environment variable '{name}' is not set.")
    return value


API_ID = int(required("API_ID"))
API_HASH = required("API_HASH")
RENAME_BOT_TOKEN = required("RENAME_BOT_TOKEN")
DB_CHANNEL_ID = int(required("DB_CHANNEL_ID"))
MONGO_URI = required("MONGO_URI")  # use the SAME Mongo URI + DB_NAME on the supervisor and every worker
DB_NAME = os.environ.get("DB_NAME", "FcsonicBotDB")

WORKER_NAME = os.environ.get("WORKER_NAME", "")  # optional label shown in the supervisor
RAM_LIMIT_MB = float(os.environ.get("RAM_LIMIT_MB", "512"))  # your platform's RAM limit (for /stats)
HEARTBEAT_SEC = 15
POLL_SEC = 3

DOWNLOAD_DIR = "rename_temp"
DEFAULT_THUMB_PATH = os.path.join(DOWNLOAD_DIR, "default_thumb.jpg")
PREFIX = "[FC] "

DOWNLOAD_TIMEOUT_SEC = 1800  # 30 mins per attempt
MAX_DOWNLOAD_ATTEMPTS = 2
MAX_BOT_API_BYTES = 2 * 1024 * 1024 * 1024  # 2 GB
# ----------------------------------------

os.makedirs(DOWNLOAD_DIR, exist_ok=True)

mongo_client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=20000)
db = mongo_client[DB_NAME]
files_col = db["files"]
clean_words_col = db["clean_words"]
jobs_col = db["rename_jobs"]
workers_col = db["rename_workers"]
settings_col = db["rename_settings"]

try:
    jobs_col.create_index([("status", 1), ("created", 1)])
    workers_col.create_index("last_seen")
except Exception as e:
    print("Index error:", e, flush=True)

rename_bot = Client(
    "RenameUploadBot",
    api_id=API_ID,
    api_hash=API_HASH,
    bot_token=RENAME_BOT_TOKEN,
    workdir=".",
    workers=2,
    sleep_threshold=180,
    max_concurrent_transmissions=1,
    ipv6=False,
)

user_states = {}
upload_queue: asyncio.Queue = asyncio.Queue()  # jobs sent directly to this bot in private chat
cancel_current_job = False
active_task: asyncio.Task | None = None
clean_words_cache: list[str] = []

WORKER = {"id": None, "username": None}
current_db_job = {"id": None}
THUMB_SYNCED = {"at": 0.0}

# Tracks active file progress for /stats without spamming message edits
current_job_info = {
    "active": False,
    "file_name": None,
    "stage": "Idle",
    "percent": 0.0,
}


def update_job_progress(file_name: str | None, stage: str, percent: float, active: bool = True):
    current_job_info["active"] = active
    current_job_info["file_name"] = file_name
    current_job_info["stage"] = stage
    current_job_info["percent"] = max(0.0, min(100.0, round(percent, 1)))


def reset_job_progress():
    current_job_info["active"] = False
    current_job_info["file_name"] = None
    current_job_info["stage"] = "Idle"
    current_job_info["percent"] = 0.0


def make_transfer_progress_cb(file_name: str, stage_label: str, base_pct: float, span_pct: float):
    def _cb(current: int, total: int):
        if total and total > 0:
            ratio = current / total
            pct = base_pct + (ratio * span_pct)
            update_job_progress(file_name, stage_label, pct, active=True)
    return _cb


# ---------------- CLEAN WORDS (shared through Mongo) ----------------
def load_clean_words() -> list[str]:
    global clean_words_cache
    docs = clean_words_col.find({}, {"word": 1, "_id": 0})
    words = []
    for d in docs:
        w = (d.get("word") or "").strip()
        if w and w not in words:
            words.append(w)
    clean_words_cache = words
    return clean_words_cache


def add_clean_word_db(word: str) -> bool:
    cleaned_w = word.strip()
    if not cleaned_w:
        return False
    clean_words_col.update_one(
        {"word_lower": cleaned_w.lower()},
        {"$set": {"word": cleaned_w, "word_lower": cleaned_w.lower()}},
        upsert=True,
    )
    load_clean_words()
    return True


def del_clean_word_db(word: str) -> bool:
    cleaned_w = word.strip()
    if not cleaned_w:
        return False
    res = clean_words_col.delete_one({"word_lower": cleaned_w.lower()})
    load_clean_words()
    return res.deleted_count > 0


load_clean_words()


# ---------------- THUMBNAIL (shared through Mongo) ----------------
def store_thumb_in_db(path: str) -> float:
    with open(path, "rb") as f:
        data = f.read()
    updated = time.time()
    settings_col.update_one(
        {"_id": "thumb"},
        {"$set": {"data": Binary(data), "updated": updated}},
        upsert=True,
    )
    return updated


def sync_thumb_from_db():
    doc = settings_col.find_one({"_id": "thumb"})
    if not doc or not doc.get("data"):
        return
    updated = float(doc.get("updated", 0))
    if updated > THUMB_SYNCED["at"] or not os.path.exists(DEFAULT_THUMB_PATH):
        with open(DEFAULT_THUMB_PATH, "wb") as f:
            f.write(bytes(doc["data"]))
        THUMB_SYNCED["at"] = updated


def refresh_shared_settings():
    """Runs before every job so all workers use the same clean words + thumbnail."""
    try:
        load_clean_words()
    except Exception as e:
        print(f"[SETTINGS] clean words refresh failed: {e}", flush=True)
    try:
        sync_thumb_from_db()
    except Exception as e:
        print(f"[SETTINGS] thumb refresh failed: {e}", flush=True)


# ---------------- NAME HELPERS ----------------
def apply_clean_words_and_prefix(orig_name: str, fallback_ext: str = ".mkv") -> str:
    raw = re.sub(r'[\\/:*?"<>|]+', "", (orig_name or "")).strip()
    if not raw:
        return f"{PREFIX}movie{fallback_ext}"

    stem, ext = os.path.splitext(raw)
    if not ext:
        ext = fallback_ext

    stem = re.sub(r"^\[FC\]\s*", "", stem, flags=re.IGNORECASE).strip()

    for word in clean_words_cache:
        if word:
            pattern = re.compile(re.escape(word), flags=re.IGNORECASE)
            stem = pattern.sub(" ", stem)

    stem = re.sub(r"\s{2,}", " ", stem).strip(" .-_")
    if not stem:
        stem = "movie"

    return f"{PREFIX}{stem}{ext}"


def cleanup_files(*paths):
    for p in paths:
        if p and os.path.abspath(p) != os.path.abspath(DEFAULT_THUMB_PATH) and os.path.exists(p):
            try:
                os.remove(p)
            except Exception:
                pass


def format_uptime(seconds: float) -> str:
    mins = int(seconds // 60)
    hrs, mins = divmod(mins, 60)
    return f"{hrs}h {mins}m"


# ---------------- WORKER <-> SUPERVISOR (through Mongo) ----------------
def heartbeat_sync(state: str):
    """Reports this worker's state; extends the job lease; returns the DB job's status."""
    now = time.time()
    job_id = current_db_job["id"]
    try:
        ram_mb = psutil.Process(os.getpid()).memory_info().rss / (1024 * 1024)
    except Exception:
        ram_mb = 0.0
    workers_col.update_one(
        {"_id": WORKER["id"]},
        {
            "$set": {
                "username": WORKER["username"],
                "name": WORKER_NAME,
                "state": state,
                "job_id": job_id,
                "file_name": current_job_info["file_name"],
                "stage": current_job_info["stage"],
                "percent": current_job_info["percent"],
                "ram_mb": round(ram_mb, 1),
                "ram_limit_mb": RAM_LIMIT_MB,
                "started": BOT_START_TIME,
                "last_seen": now,
            },
            "$setOnInsert": {"done": 0},
        },
        upsert=True,
    )
    if not job_id:
        return None
    jobs_col.update_one(
        {"_id": job_id, "status": "processing", "worker": WORKER["id"]},
        {"$set": {"lease_at": now, "percent": current_job_info["percent"], "stage": current_job_info["stage"]}},
    )
    doc = jobs_col.find_one({"_id": job_id}, {"status": 1})
    return doc.get("status") if doc else None


async def heartbeat_loop():
    while True:
        try:
            busy = bool(current_db_job["id"]) or current_job_info["active"]
            status = await asyncio.to_thread(heartbeat_sync, "busy" if busy else "idle")
            if status == "cancelled" and active_task and not active_task.done():
                active_task.cancel()
        except Exception as e:
            print(f"[HEARTBEAT ERROR] {type(e).__name__}: {e}", flush=True)
        await asyncio.sleep(HEARTBEAT_SEC)


def claim_job_sync():
    now = time.time()
    return jobs_col.find_one_and_update(
        {"status": "queued"},
        {
            "$set": {
                "status": "processing",
                "worker": WORKER["id"],
                "worker_username": WORKER["username"],
                "claimed_at": now,
                "lease_at": now,
                "stage": "Claimed",
                "percent": 0.0,
            },
            "$inc": {"attempts": 1},
        },
        sort=[("created", 1)],
        return_document=ReturnDocument.AFTER,
    )


def finish_db_job_sync(job_id: str, status: str, extra: dict | None = None):
    update = {"status": status, "finished_at": time.time(), "notified": status == "cancelled"}
    if extra:
        update.update(extra)
    res = jobs_col.update_one(
        {"_id": job_id, "status": "processing", "worker": WORKER["id"]},
        {"$set": update},
    )
    if res.modified_count and status == "done":
        workers_col.update_one({"_id": WORKER["id"]}, {"$inc": {"done": 1}})


async def finish_db_job(job_id, status: str, extra: dict | None = None):
    if not job_id:
        return
    try:
        await asyncio.to_thread(finish_db_job_sync, job_id, status, extra)
    except Exception as e:
        print(f"[JOB UPDATE ERROR] {type(e).__name__}: {e}", flush=True)


# ---------------- COMMANDS ----------------
@rename_bot.on_message(filters.private & filters.command("start"))
async def start_cmd(client, message):
    user_states.pop(message.from_user.id, None)
    thumb_ok = os.path.exists(DEFAULT_THUMB_PATH)
    await message.reply_text(
        "🎬 **Movie Rename & Upload Bot (worker)**\n\n"
        f"🏷️ **Prefix:** `{PREFIX.strip()}`\n"
        f"🧹 **Clean/Ban Words:** `{len(clean_words_cache)}` active\n"
        f"🖼️ **Permanent Thumb:** {'✅ Active' if thumb_ok else '❌ Not set (`/setthumb`)'}\n"
        f"📦 **Pending Queue:** `{upload_queue.qsize()}` files\n\n"
        "This bot also takes files automatically from the supervisor queue.\n\n"
        "• `/addclean <word>` — ഒഴിവാക്കേണ്ട word ചേർക്കാൻ\n"
        "• `/delclean <word>` — Word നീക്കം ചെയ്യാൻ\n"
        "• `/cleanlist` — Clean words ലിസ്റ്റ് കാണാൻ\n"
        "• `/setthumb` — Permanent thumbnail set ചെയ്യാൻ\n"
        "• `/status` — Queue & thumb status\n"
        "• `/stats` — Active file `%`, RAM, CPU, Disk stats\n"
        "• `/stop` — നിലവിലെ പ്രോസസ്സ് നിർത്താൻ\n"
        "• `/clearqueue` — Pending queue ക്ലിയർ ചെയ്യാൻ"
    )


@rename_bot.on_message(filters.private & filters.command("addclean"))
async def addclean_cmd(client, message):
    parts = message.text.split(maxsplit=1)
    if len(parts) < 2 or not parts[1].strip():
        await message.reply_text("ℹ️ ഉപയോഗം: `/addclean @MovieShopLinks` അല്ലെങ്കിൽ `/addclean CAMRip`")
        return
    word = parts[1].strip()
    await asyncio.to_thread(add_clean_word_db, word)
    await message.reply_text(
        f"✅ **Clean word added:** `{word}` (Total: `{len(clean_words_cache)}`)\n"
        "All workers use this list."
    )


@rename_bot.on_message(filters.private & filters.command("delclean"))
async def delclean_cmd(client, message):
    parts = message.text.split(maxsplit=1)
    if len(parts) < 2 or not parts[1].strip():
        await message.reply_text("ℹ️ ഉപയോഗം: `/delclean <word>`")
        return
    word = parts[1].strip()
    removed = await asyncio.to_thread(del_clean_word_db, word)
    if removed:
        await message.reply_text(f"🗑️ **Removed:** `{word}` (Total: `{len(clean_words_cache)}`)")
    else:
        await message.reply_text(f"⚠️ `{word}` ലിസ്റ്റിൽ കണ്ടെത്താൻ കഴിഞ്ഞില്ല.")


@rename_bot.on_message(filters.private & filters.command("cleanlist"))
async def cleanlist_cmd(client, message):
    await asyncio.to_thread(load_clean_words)
    if not clean_words_cache:
        await message.reply_text("🧹 നിലവിൽ clean/ban words ഒന്നും set ചെയ്തിട്ടില്ല.")
        return
    formatted = "\n".join(f"• `{w}`" for w in clean_words_cache)
    await message.reply_text(f"🧹 **Active Clean/Ban Words ({len(clean_words_cache)}):**\n\n{formatted}")


@rename_bot.on_message(filters.private & filters.command("status"))
async def status_cmd(client, message):
    thumb_ok = os.path.exists(DEFAULT_THUMB_PATH)
    await message.reply_text(
        "📊 **Bot Status**\n"
        f"• Worker: `@{WORKER['username']}`\n"
        f"• Pending Queue (private): `{upload_queue.qsize()}` files\n"
        f"• Clean Words: `{len(clean_words_cache)}`\n"
        f"• Permanent Thumb: {'✅ Active' if thumb_ok else '❌ Not set'}\n"
        f"• Uptime: `{format_uptime(time.time() - BOT_START_TIME)}`"
    )


@rename_bot.on_message(filters.private & filters.command("stats"))
async def stats_cmd(client, message):
    proc = psutil.Process(os.getpid())
    ram_mb = proc.memory_info().rss / (1024 * 1024)
    ram_limit_pct = (ram_mb / RAM_LIMIT_MB) * 100
    cpu_pct = psutil.cpu_percent(interval=0.2)
    disk_free_mb = shutil.disk_usage(DOWNLOAD_DIR).free / (1024 * 1024)

    if current_job_info["active"] and current_job_info["file_name"]:
        job_section = (
            f"🎬 **Active File:** `{current_job_info['file_name']}`\n"
            f"⚙️ **Stage:** `{current_job_info['stage']}`\n"
            f"📈 **Progress:** `{current_job_info['percent']:.1f}%`\n\n"
        )
    else:
        job_section = "🎬 **Active File:** `None (Idle)`\n📈 **Progress:** `0.0%`\n\n"

    await message.reply_text(
        "🖥️ **Bot & Process Stats**\n\n"
        f"{job_section}"
        f"- Bot RAM Usage: `{ram_mb:.1f} MB / {RAM_LIMIT_MB:.0f} MB ({ram_limit_pct:.1f}%)`\n"
        f"- CPU Usage: `{cpu_pct:.1f}%`\n"
        f"- Temp Disk Free: `{disk_free_mb:.1f} MB`\n"
        f"- Queue Pending: `{upload_queue.qsize()} files`"
    )


@rename_bot.on_message(filters.private & filters.command("stop"))
async def stop_cmd(client, message):
    global cancel_current_job, active_task
    cancel_current_job = True

    cleared = 0
    while not upload_queue.empty():
        try:
            upload_queue.get_nowait()
            upload_queue.task_done()
            cleared += 1
        except asyncio.QueueEmpty:
            break

    if active_task and not active_task.done():
        active_task.cancel()

    reset_job_progress()
    await message.reply_text(
        f"🛑 **Stopped!** Active task cancel ചെയ്തു, pending queue-ലെ `{cleared}` files ഒഴിവാക്കി."
    )


@rename_bot.on_message(filters.private & filters.command("clearqueue"))
async def clearqueue_cmd(client, message):
    cleared = 0
    while not upload_queue.empty():
        try:
            upload_queue.get_nowait()
            upload_queue.task_done()
            cleared += 1
        except asyncio.QueueEmpty:
            break

    await message.reply_text(f"🧹 **Queue Cleared:** `{cleared}` pending files നീക്കം ചെയ്തു.")


@rename_bot.on_message(filters.private & filters.command("setthumb"))
async def set_thumb_cmd(client, message):
    user_states[message.from_user.id] = {"mode": "await_set_thumb"}
    await message.reply_text("🖼️ Puthiya permanent thumbnail **photo** അയക്കുക.")


@rename_bot.on_message(filters.private & filters.photo)
async def receive_photo(client, message):
    user_id = message.from_user.id
    state = user_states.get(user_id)
    if not state or state.get("mode") != "await_set_thumb":
        await message.reply_text("ℹ️ Permanent thumbnail മാറ്റാൻ `/setthumb` വിളിച്ച ശേഷം photo അയക്കുക.")
        return

    status_msg = await message.reply_text("🖼️ Thumbnail save ചെയ്യുന്നു...")
    temp_new_thumb = os.path.join(DOWNLOAD_DIR, f"new_thumb_{user_id}_{message.id}.jpg")
    try:
        downloaded_thumb = await message.download(file_name=temp_new_thumb)
        if not downloaded_thumb or not os.path.exists(downloaded_thumb):
            await status_msg.edit_text("❌ Thumbnail download ചെയ്യാൻ കഴിഞ്ഞില്ല.")
            return

        if os.path.exists(DEFAULT_THUMB_PATH):
            try:
                os.remove(DEFAULT_THUMB_PATH)
            except Exception:
                pass

        os.replace(downloaded_thumb, DEFAULT_THUMB_PATH)
        THUMB_SYNCED["at"] = await asyncio.to_thread(store_thumb_in_db, DEFAULT_THUMB_PATH)
        user_states.pop(user_id, None)
        await status_msg.edit_text("✅ **Permanent thumbnail save ആയി!** (എല്ലാ workers-നും ബാധകം)")
    except Exception as e:
        cleanup_files(temp_new_thumb)
        await status_msg.edit_text(f"❌ Thumbnail save error: `{e}`")


@rename_bot.on_message(filters.private & (filters.document | filters.video))
async def enqueue_media(client, message):
    media = message.document or message.video
    orig_name = getattr(media, "file_name", None) or "movie.mkv"
    file_size = getattr(media, "file_size", 0) or 0
    fallback_ext = ".mp4" if message.video else ".mkv"
    final_name = apply_clean_words_and_prefix(orig_name, fallback_ext)

    size_note = ""
    if file_size > MAX_BOT_API_BYTES:
        size_note = "\n⚠️ *File 2 GB-ൽ കൂടുതലാണ്—standard Bot API size error വരാം.*"

    await upload_queue.put({
        "source_msg": message,
        "reply_chat_id": message.chat.id,
        "final_name": final_name,
    })

    pos = upload_queue.qsize()
    await message.reply_text(f"📥 **Queue-ൽ add ആയി (`#{pos}`):** `{final_name}`{size_note}")


# ---------------- DOWNLOAD / PROCESS ----------------
async def download_with_guard(source_msg, renamed_path: str, say, new_name: str) -> str | None:
    last_err = None
    dl_cb = make_transfer_progress_cb(new_name, "Downloading (Rename & Fetch)", base_pct=10.0, span_pct=40.0)

    for attempt in range(1, MAX_DOWNLOAD_ATTEMPTS + 1):
        if cancel_current_job:
            return None

        cleanup_files(renamed_path)
        update_job_progress(new_name, f"Downloading (Attempt {attempt}/{MAX_DOWNLOAD_ATTEMPTS})", 10.0, active=True)

        try:
            if attempt > 1:
                await say(f"⬇️ **Retry ({attempt}/{MAX_DOWNLOAD_ATTEMPTS}):** `{new_name}`")
                await asyncio.sleep(3)

            downloaded = await asyncio.wait_for(
                source_msg.download(file_name=renamed_path, progress=dl_cb),
                timeout=DOWNLOAD_TIMEOUT_SEC,
            )
            if downloaded and os.path.exists(downloaded):
                update_job_progress(new_name, "Downloaded & Renamed", 50.0, active=True)
                return downloaded
        except asyncio.TimeoutError:
            last_err = TimeoutError(f"Download timed out after {DOWNLOAD_TIMEOUT_SEC}s")
        except asyncio.CancelledError:
            raise
        except Exception as err:
            last_err = err
            if "ConnectionResetError" in repr(err) or "Session stopped" in str(err):
                await asyncio.sleep(2)

    if last_err:
        raise last_err
    return None


async def download_by_file_id_with_guard(
    client: Client,
    file_id: str,
    renamed_path: str,
    new_name: str,
) -> str | None:
    last_err = None
    dl_cb = make_transfer_progress_cb(new_name, "Downloading (Rename & Fetch)", base_pct=10.0, span_pct=40.0)

    for attempt in range(1, MAX_DOWNLOAD_ATTEMPTS + 1):
        if cancel_current_job:
            return None

        cleanup_files(renamed_path)
        update_job_progress(new_name, f"Downloading (Attempt {attempt}/{MAX_DOWNLOAD_ATTEMPTS})", 10.0, active=True)

        try:
            if attempt > 1:
                await asyncio.sleep(3)

            downloaded = await asyncio.wait_for(
                client.download_media(file_id, file_name=renamed_path, progress=dl_cb),
                timeout=DOWNLOAD_TIMEOUT_SEC,
            )
            if downloaded and os.path.exists(downloaded):
                update_job_progress(new_name, "Downloaded & Renamed", 50.0, active=True)
                return downloaded
        except asyncio.TimeoutError:
            last_err = TimeoutError(f"Download timed out after {DOWNLOAD_TIMEOUT_SEC}s")
        except asyncio.CancelledError:
            raise
        except Exception as err:
            last_err = err
            if "ConnectionResetError" in repr(err) or "Session stopped" in str(err):
                await asyncio.sleep(2)

    if last_err:
        raise last_err
    return None


async def fetch_source_message(client: Client, chat_id: int, msg_id: int):
    """Fetch the supervisor-copied source from the shared channel."""
    try:
        msg = await client.get_messages(chat_id, msg_id)
    except Exception as e:
        raise RuntimeError(
            f"Cannot access source channel {chat_id}. Add this worker bot as an admin/member with history access. ({type(e).__name__}: {e})"
        ) from e

    has_media = bool(msg and (msg.document or msg.video or msg.audio or msg.animation))
    if not msg or getattr(msg, "empty", False) or not has_media:
        raise RuntimeError(
            f"Source message not found in shared channel {chat_id}, message {msg_id}."
        )
    return msg


async def process_single_job(client: Client, job: dict):
    global cancel_current_job
    cancel_current_job = False

    db_job = job.get("db_job")
    job_id = db_job["_id"] if db_job else None
    new_name = job["final_name"]
    chat_id = job.get("reply_chat_id")
    source_msg = job.get("source_msg")
    current_db_job["id"] = job_id
    thumb_path = DEFAULT_THUMB_PATH if os.path.exists(DEFAULT_THUMB_PATH) else None

    status_msg = None
    renamed_path = None

    async def say(text: str):
        if status_msg:
            try:
                await status_msg.edit_text(text)
            except Exception:
                pass

    try:
        update_job_progress(new_name, "Renamed & Preparing Download", 5.0, active=True)

        if db_job:
            renamed_path = os.path.join(DOWNLOAD_DIR, f"g{db_job.get('source_msg_id', db_job['msg_id'])}_{new_name}")
            source_chat_id = db_job.get("source_channel_id", db_job["chat_id"])
            source_message_id = db_job.get("source_msg_id", db_job["msg_id"])
            source_msg = await fetch_source_message(client, source_chat_id, source_message_id)
            downloaded = await download_with_guard(source_msg, renamed_path, say, new_name)
        else:
            status_msg = await client.send_message(chat_id, f"⬇️ **Download ചെയ്യുന്നു:** `{new_name}`")
            renamed_path = os.path.join(DOWNLOAD_DIR, f"{source_msg.id}_{new_name}")
            downloaded = await download_with_guard(source_msg, renamed_path, say, new_name)

        if cancel_current_job:
            await say(f"🛑 Cancelled: `{new_name}`")
            await finish_db_job(job_id, "cancelled")
            return

        if not downloaded or not os.path.exists(downloaded):
            await say(f"❌ Download failed: `{new_name}`")
            await finish_db_job(job_id, "failed", {"error": "Download failed"})
            return

        update_job_progress(new_name, "Uploading to DB Channel", 50.0, active=True)
        await say(f"⬆️ **DB Channel-ലേക്ക് upload ചെയ്യുന്നു:** `{new_name}`")

        ul_cb = make_transfer_progress_cb(new_name, "Uploading to DB Channel", base_pct=50.0, span_pct=45.0)
        sent_msg = await client.send_document(
            chat_id=DB_CHANNEL_ID,
            document=downloaded,
            file_name=new_name,
            thumb=thumb_path,
            caption=new_name,
            progress=ul_cb,
        )

        update_job_progress(new_name, "Indexing in MongoDB", 96.0, active=True)
        doc = sent_msg.document
        if doc:
            title_clean = os.path.splitext(new_name)[0]
            await asyncio.to_thread(
                lambda: files_col.update_one(
                    {"file_unique_id": doc.file_unique_id},
                    {
                        "$set": {
                            "file_id": doc.file_id,
                            "file_unique_id": doc.file_unique_id,
                            "title": title_clean,
                            "file_name": new_name,
                            "file_size": doc.file_size or 0,
                            "db_channel_id": DB_CHANNEL_ID,
                            "db_message_id": sent_msg.id,
                        }
                    },
                    upsert=True,
                )
            )

        update_job_progress(new_name, "Completed", 100.0, active=True)
        await say(
            f"✅ **Done:** `{new_name}`\n"
            f"🖼️ **Thumb:** {'Permanent thumb applied' if thumb_path else 'None'}\n"
            f"🗄️ **DB Indexed**"
        )
        await finish_db_job(job_id, "done", {"final_name": new_name, "db_message_id": sent_msg.id})
    except asyncio.CancelledError:
        await say(f"🛑 Cancelled: `{new_name}`")
        await finish_db_job(job_id, "cancelled")
    except Exception as e:
        err_text = f"{type(e).__name__}: {e}"
        print(f"[JOB ERROR] {new_name}: {err_text}", flush=True)
        await say(f"❌ **Error (`{new_name}`):** `{err_text}`")
        await finish_db_job(job_id, "failed", {"error": err_text[:300]})
    finally:
        cleanup_files(renamed_path)
        cancel_current_job = False
        current_db_job["id"] = None
        reset_job_progress()


async def worker_loop(client: Client):
    global active_task
    while True:
        job = None
        local = False
        try:
            if not upload_queue.empty():
                job = upload_queue.get_nowait()
                local = True
            else:
                db_job = await asyncio.to_thread(claim_job_sync)
                if db_job:
                    await asyncio.to_thread(refresh_shared_settings)
                    ext = ".mp4" if db_job.get("kind") == "video" else ".mkv"
                    job = {
                        "db_job": db_job,
                        "reply_chat_id": db_job.get("chat_id"),
                        "final_name": apply_clean_words_and_prefix(db_job.get("file_name") or "movie", ext),
                    }
        except Exception as e:
            print(f"[QUEUE ERROR] {type(e).__name__}: {e}", flush=True)
            await asyncio.sleep(5)
            continue

        if not job:
            await asyncio.sleep(POLL_SEC)
            continue

        try:
            if local:
                await asyncio.to_thread(refresh_shared_settings)
            active_task = asyncio.create_task(process_single_job(client, job))
            await active_task
        except Exception as e:
            print(f"[WORKER LOOP ERROR] {type(e).__name__}: {e}", flush=True)
        finally:
            active_task = None
            if local:
                upload_queue.task_done()


async def main():
    await rename_bot.start()
    me = await rename_bot.get_me()
    WORKER["id"] = me.id
    WORKER["username"] = me.username
    await asyncio.to_thread(sync_thumb_from_db)
    await asyncio.to_thread(heartbeat_sync, "idle")

    worker_task = asyncio.create_task(worker_loop(rename_bot))
    heartbeat_task = asyncio.create_task(heartbeat_loop())
    print(f"🚀 Rename worker @{me.username} running...", flush=True)
    try:
        await asyncio.Event().wait()
    finally:
        worker_task.cancel()
        heartbeat_task.cancel()
        try:
            await asyncio.to_thread(heartbeat_sync, "offline")
        except Exception:
            pass


if __name__ == "__main__":
    loop.run_until_complete(main())
