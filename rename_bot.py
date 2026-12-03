import asyncio
import os
import re
import shutil
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

import psutil
from pymongo import MongoClient
from pyrogram import Client, filters


# ---------------- RENDER HEALTH SERVER ----------------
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

# ---------------- CONFIG ----------------
API_ID = int(os.environ.get("API_ID", "33010025"))
API_HASH = os.environ.get("API_HASH", "913a04cfbc16b90e1065a9eaf172437e")
RENAME_BOT_TOKEN = os.environ.get("RENAME_BOT_TOKEN", "8695344988:AAHYatzho04zEargQlEaTE8M1TIvymA_xZI")

DB_CHANNEL_ID = int(os.environ.get("DB_CHANNEL_ID", "-1002211915531"))

MONGO_URI = os.environ.get(
    "MONGO_URI",
    "mongodb+srv://Netflixpro:387919123@bot0.kufzhla.mongodb.net/?retryWrites=true&w=majority&appName=bot0",
)
DB_NAME = os.environ.get("DB_NAME", "FcsonicBotDB")

RENDER_RAM_LIMIT_MB = 512.0
DOWNLOAD_DIR = "rename_temp"
DEFAULT_THUMB_PATH = os.path.join(DOWNLOAD_DIR, "default_thumb.jpg")
PREFIX = "[FC] "

DOWNLOAD_TIMEOUT_SEC = 1800  # 30 mins per attempt
MAX_DOWNLOAD_ATTEMPTS = 2
MAX_BOT_API_BYTES = 2 * 1024 * 1024 * 1024  # 2 GB
# ----------------------------------------

os.makedirs(DOWNLOAD_DIR, exist_ok=True)

mongo_client = MongoClient(MONGO_URI)
db = mongo_client[DB_NAME]
files_col = db["files"]
clean_words_col = db["clean_words"]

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
upload_queue: asyncio.Queue = asyncio.Queue()
cancel_current_job = False
active_task: asyncio.Task | None = None
clean_words_cache: list[str] = []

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


@rename_bot.on_message(filters.private & filters.command("start"))
async def start_cmd(client, message):
    user_states.pop(message.from_user.id, None)
    thumb_ok = os.path.exists(DEFAULT_THUMB_PATH)
    await message.reply_text(
        "🎬 **Movie Rename & Upload Bot**\n\n"
        f"🏷️ **Prefix:** `{PREFIX.strip()}`\n"
        f"🧹 **Clean/Ban Words:** `{len(clean_words_cache)}` active\n"
        f"🖼️ **Permanent Thumb:** {'✅ Active' if thumb_ok else '❌ Not set (`/setthumb`)'}\n"
        f"📦 **Pending Queue:** `{upload_queue.qsize()}` files\n\n"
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
    add_clean_word_db(word)
    await message.reply_text(f"✅ **Clean word added:** `{word}` (Total: `{len(clean_words_cache)}`)")


@rename_bot.on_message(filters.private & filters.command("delclean"))
async def delclean_cmd(client, message):
    parts = message.text.split(maxsplit=1)
    if len(parts) < 2 or not parts[1].strip():
        await message.reply_text("ℹ️ ഉപയോഗം: `/delclean <word>`")
        return
    word = parts[1].strip()
    removed = del_clean_word_db(word)
    if removed:
        await message.reply_text(f"🗑️ **Removed:** `{word}` (Total: `{len(clean_words_cache)}`)")
    else:
        await message.reply_text(f"⚠️ `{word}` ലിസ്റ്റിൽ കണ്ടെത്താൻ കഴിഞ്ഞില്ല.")


@rename_bot.on_message(filters.private & filters.command("cleanlist"))
async def cleanlist_cmd(client, message):
    load_clean_words()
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
        f"• Pending Queue: `{upload_queue.qsize()}` files\n"
        f"• Clean Words: `{len(clean_words_cache)}`\n"
        f"• Permanent Thumb: {'✅ Active' if thumb_ok else '❌ Not set'}\n"
        f"• Uptime: `{format_uptime(time.time() - BOT_START_TIME)}`"
    )


@rename_bot.on_message(filters.private & filters.command("stats"))
async def stats_cmd(client, message):
    proc = psutil.Process(os.getpid())
    ram_mb = proc.memory_info().rss / (1024 * 1024)
    ram_limit_pct = (ram_mb / RENDER_RAM_LIMIT_MB) * 100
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
        f"- Bot RAM Usage: `{ram_mb:.1f} MB / {RENDER_RAM_LIMIT_MB:.0f} MB ({ram_limit_pct:.1f}%)`\n"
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
            job = upload_queue.get_nowait()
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
        user_states.pop(user_id, None)
        await status_msg.edit_text("✅ **Permanent thumbnail save ആയി!**")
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


async def download_with_guard(source_msg, renamed_path: str, status_msg, new_name: str) -> str | None:
    last_err = None
    dl_cb = make_transfer_progress_cb(new_name, "Downloading (Rename & Fetch)", base_pct=10.0, span_pct=40.0)

    for attempt in range(1, MAX_DOWNLOAD_ATTEMPTS + 1):
        if cancel_current_job:
            return None

        cleanup_files(renamed_path)
        update_job_progress(new_name, f"Downloading (Attempt {attempt}/{MAX_DOWNLOAD_ATTEMPTS})", 10.0, active=True)

        try:
            if attempt > 1:
                await status_msg.edit_text(f"⬇️ **Retry ({attempt}/{MAX_DOWNLOAD_ATTEMPTS}):** `{new_name}`")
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


async def process_single_job(client: Client, job: dict):
    global cancel_current_job
    cancel_current_job = False

    source_msg = job["source_msg"]
    chat_id = job["reply_chat_id"]
    new_name = job["final_name"]
    renamed_path = os.path.join(DOWNLOAD_DIR, f"{source_msg.id}_{new_name}")
    thumb_path = DEFAULT_THUMB_PATH if os.path.exists(DEFAULT_THUMB_PATH) else None

    status_msg = None
    try:
        update_job_progress(new_name, "Renamed & Preparing Download", 5.0, active=True)
        status_msg = await client.send_message(chat_id, f"⬇️ **Download ചെയ്യുന്നു:** `{new_name}`")

        downloaded = await download_with_guard(source_msg, renamed_path, status_msg, new_name)
        if cancel_current_job:
            if status_msg:
                await status_msg.edit_text(f"🛑 Cancelled: `{new_name}`")
            return

        if not downloaded or not os.path.exists(downloaded):
            if status_msg:
                await status_msg.edit_text(f"❌ Download failed: `{new_name}`")
            return

        update_job_progress(new_name, "Uploading to DB Channel", 50.0, active=True)
        await status_msg.edit_text(f"⬆️ **DB Channel-ലേക്ക് upload ചെയ്യുന്നു:** `{new_name}`")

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
            files_col.update_one(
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

        update_job_progress(new_name, "Completed", 100.0, active=True)
        await status_msg.edit_text(
            f"✅ **Done:** `{new_name}`\n"
            f"🖼️ **Thumb:** {'Permanent thumb applied' if thumb_path else 'None'}\n"
            f"🗄️ **DB Indexed**"
        )
    except asyncio.CancelledError:
        if status_msg:
            try:
                await status_msg.edit_text(f"🛑 Cancelled: `{new_name}`")
            except Exception:
                pass
    except Exception as e:
        if status_msg:
            try:
                await status_msg.edit_text(f"❌ **Error (`{new_name}`):** `{type(e).__name__}: {e}`")
            except Exception:
                pass
    finally:
        cleanup_files(renamed_path)
        cancel_current_job = False
        reset_job_progress()


async def worker_loop(client: Client):
    global active_task
    while True:
        job = await upload_queue.get()
        try:
            active_task = asyncio.create_task(process_single_job(client, job))
            await active_task
        finally:
            active_task = None
            upload_queue.task_done()


async def main():
    await rename_bot.start()
    worker_task = asyncio.create_task(worker_loop(rename_bot))
    print("🚀 Rename & Upload Bot running...")
    try:
        await asyncio.Event().wait()
    finally:
        worker_task.cancel()


if __name__ == "__main__":
    asyncio.run(main())
