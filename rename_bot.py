import asyncio
import base64
import os
import re
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

from pyrogram import Client, filters
from pymongo import MongoClient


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

# ---------------- CONFIG ----------------
API_ID = 33010025
API_HASH = "913a04cfbc16b90e1065a9eaf172437e"
RENAME_BOT_TOKEN = "8695344988:AAHYatzho04zEargQlEaTE8M1TIvymA_xZI"

DB_CHANNEL_ID = -1002211915531

MONGO_URI = "mongodb+srv://Netflixpro:387919123@bot0.kufzhla.mongodb.net/?retryWrites=true&w=majority&appName=bot0"
DB_NAME = "FcsonicBotDB"

DOWNLOAD_DIR = "rename_temp"
PREFIX = "[FC] "
# ----------------------------------------

os.makedirs(DOWNLOAD_DIR, exist_ok=True)

mongo_client = MongoClient(MONGO_URI)
db = mongo_client[DB_NAME]
files_col = db["files"]
thumb_col = db["permanent_thumb"]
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

# user_id -> {"mode": "await_set_thumb"}
user_states = {}

# Sequential queue for bulk/multiple forwarded files
upload_queue: asyncio.Queue = asyncio.Queue()


def has_permanent_thumb() -> bool:
    doc = thumb_col.find_one({"_id": "default_thumb"}, {"_id": 1, "data": 1})
    return bool(doc and doc.get("data"))


def save_permanent_thumb_to_db(jpg_bytes: bytes):
    encoded = base64.b64encode(jpg_bytes).decode("utf-8")
    thumb_col.update_one(
        {"_id": "default_thumb"},
        {"$set": {"data": encoded}},
        upsert=True,
    )


def get_temp_thumb_file() -> str | None:
    doc = thumb_col.find_one({"_id": "default_thumb"})
    if not doc or not doc.get("data"):
        return None
    raw = base64.b64decode(doc["data"].encode("utf-8"))
    fd, tmp_path = tempfile.mkstemp(suffix=".jpg", dir=DOWNLOAD_DIR)
    with os.fdopen(fd, "wb") as f:
        f.write(raw)
    return tmp_path


def get_clean_words() -> list[str]:
    docs = list(clean_words_col.find({}, {"_id": 0, "word": 1}))
    return [d["word"] for d in docs if d.get("word")]


def clean_unwanted_words(name: str) -> str:
    words = get_clean_words()
    result = name
    for w in words:
        result = re.sub(re.escape(w), "", result, flags=re.IGNORECASE)
    result = re.sub(r"\s{2,}", " ", result)
    result = re.sub(r"\s+([._-])", r"\1", result)
    return result.strip(" .-_")


def prepend_prefix_keep_name(orig_name: str, fallback_ext: str = ".mkv") -> str:
    cleaned_words = clean_unwanted_words(orig_name or "")
    cleaned = re.sub(r'[\\/:*?"<>|]+', "", cleaned_words).strip()
    if not cleaned:
        cleaned = f"movie{fallback_ext}"

    _, ext = os.path.splitext(cleaned)
    if not ext:
        cleaned = f"{cleaned}{fallback_ext}"

    if not re.match(r"^\[FC\]\s*", cleaned, flags=re.IGNORECASE):
        cleaned = f"{PREFIX}{cleaned}"

    return cleaned


def cleanup_files(*paths):
    for p in paths:
        if p and os.path.exists(p):
            try:
                os.remove(p)
            except Exception:
                pass


def make_progress_callback(loop: asyncio.AbstractEventLoop, status_msg, label: str, file_name: str):
    state = {"last_pct": -10, "last_time": 0.0}

    def _progress(current: int, total: int):
        if not total or total <= 0:
            return
        pct = int((current * 100) / total)
        now = time.monotonic()

        if pct < 100 and (pct - state["last_pct"] < 5) and (now - state["last_time"] < 2.5):
            return

        state["last_pct"] = pct
        state["last_time"] = now

        filled = min(10, max(0, pct // 10))
        bar = "▓" * filled + "░" * (10 - filled)
        text = (
            f"{label}: **`{pct}%`**\n"
            f"`[{bar}]`\n"
            f"📄 `{file_name}`"
        )

        try:
            asyncio.run_coroutine_threadsafe(status_msg.edit_text(text), loop)
        except Exception:
            pass

    return _progress


@rename_bot.on_message(filters.private & filters.command("start"))
async def start_cmd(client, message):
    user_states.pop(message.from_user.id, None)
    thumb_ok = has_permanent_thumb()
    q_size = upload_queue.qsize()
    clean_count = len(get_clean_words())
    await message.reply_text(
        "🎬 **Movie Rename & Upload Bot**\n\n"
        f"🏷️ **Prefix:** `{PREFIX.strip()}`\n"
        f"🧹 **Ban/Clean Words:** `{clean_count}` active\n"
        f"🖼️ **Permanent Thumb:** {'✅ Saved in DB (permanent)' if thumb_ok else '❌ Set cheyyuka (`/setthumb`)'}\n"
        f"📦 **Pending Queue:** `{q_size}` files\n\n"
        "• Oru file-o kure files-o forward/send cheyyuka—live `[%]` progress-oote rename cheythu DB Channel-il upload cheyyum!\n"
        "• Permanent image set/change cheyyaan: `/setthumb`\n"
        "• Ban/unwanted word add/remove cheyyaan: `/addclean <word>`, `/delclean <word>`, `/cleanlist`\n"
        "• Queue status nokkaan: `/status`"
    )


@rename_bot.on_message(filters.private & filters.command("status"))
async def status_cmd(client, message):
    thumb_ok = has_permanent_thumb()
    await message.reply_text(
        f"📊 **Bot Status**\n"
        f"• Pending Queue: `{upload_queue.qsize()}` files\n"
        f"• Permanent Thumb: {'✅ Active (DB)' if thumb_ok else '❌ Not set'}\n"
        f"• Clean Words: `{len(get_clean_words())}`"
    )


@rename_bot.on_message(filters.private & filters.command("setthumb"))
async def set_thumb_cmd(client, message):
    user_states[message.from_user.id] = {"mode": "await_set_thumb"}
    await message.reply_text(
        "🖼️ Puthiya permanent thumbnail **photo** ayakkuka.\n"
        "*(MongoDB-il permanent aayi save aakum—Render restart/redeploy cheythaalum maayilla.)*"
    )


@rename_bot.on_message(filters.private & filters.command("addclean"))
async def add_clean_cmd(client, message):
    if len(message.command) < 2:
        await message.reply_text("Usage: `/addclean word_or_tag`")
        return
    word = message.text.split(None, 1)[1].strip()
    if not word:
        await message.reply_text("Usage: `/addclean word_or_tag`")
        return
    clean_words_col.update_one({"word": word}, {"$set": {"word": word}}, upsert=True)
    await message.reply_text(f"✅ Ban/clean list-il ചേർത്തു: `{word}`")


@rename_bot.on_message(filters.private & filters.command("delclean"))
async def del_clean_cmd(client, message):
    if len(message.command) < 2:
        await message.reply_text("Usage: `/delclean word_or_tag`")
        return
    word = message.text.split(None, 1)[1].strip()
    res = clean_words_col.delete_one({"word": word})
    if res.deleted_count:
        await message.reply_text(f"🗑️ Ban/clean list-ൽ നിന്ന് നീക്കി: `{word}`")
    else:
        await message.reply_text(f"⚠️ List-ൽ `{word}` കണ്ടില്ല.")


@rename_bot.on_message(filters.private & filters.command("cleanlist"))
async def clean_list_cmd(client, message):
    words = get_clean_words()
    if not words:
        await message.reply_text("📭 Clean words list خالی ആണ്. `/addclean <word>` ഉപയോഗിച്ച് ചേർക്കാം.")
        return
    formatted = "\n".join(f"• `{w}`" for w in words)
    await message.reply_text(f"🧹 **Ban / Clean Words List:**\n{formatted}")


@rename_bot.on_message(filters.private & filters.photo)
async def receive_photo(client, message):
    user_id = message.from_user.id
    state = user_states.get(user_id)

    if not state or state.get("mode") != "await_set_thumb":
        await message.reply_text("ℹ️ Permanent image maattaan `/setthumb` adichittu photo ayakkuka.")
        return

    status_msg = await message.reply_text("🖼️ Permanent thumbnail MongoDB-il save cheyyunnu...")
    temp_new_thumb = os.path.join(DOWNLOAD_DIR, f"new_thumb_{user_id}_{message.id}.jpg")
    try:
        downloaded_thumb = await message.download(file_name=temp_new_thumb)
        if not downloaded_thumb or not os.path.exists(downloaded_thumb):
            await status_msg.edit_text("❌ Thumbnail download cheyyaan pattiyilla.")
            return

        with open(downloaded_thumb, "rb") as f:
            save_permanent_thumb_to_db(f.read())

        user_states.pop(user_id, None)
        await status_msg.edit_text(
            "✅ **Permanent thumbnail MongoDB-il save aayi!**\n"
            "Ini Render restart/redeploy cheythaalum ithu maayilla."
        )
    except Exception as e:
        await status_msg.edit_text(f"❌ Thumbnail save cheyyaan error vannu: `{e}`")
    finally:
        cleanup_files(temp_new_thumb)


@rename_bot.on_message(filters.private & (filters.document | filters.video))
async def enqueue_media(client, message):
    media = message.document or message.video
    orig_name = getattr(media, "file_name", None) or "movie.mkv"
    file_size = getattr(media, "file_size", 0) or 0
    fallback_ext = ".mp4" if message.video else ".mkv"
    final_name = prepend_prefix_keep_name(orig_name, fallback_ext)

    size_note = ""
    if file_size > 2 * 1024 * 1024 * 1024:
        size_note = "\n⚠️ *File 2GB-ilum kooduthal aanu—standard Bot API-il size limit error varaan sadhyatha undu.*"

    await upload_queue.put({
        "source_msg": message,
        "reply_chat_id": message.chat.id,
        "final_name": final_name,
    })

    pos = upload_queue.qsize()
    await message.reply_text(
        f"📥 **Queue-il add aayi (`#{pos}`):** `{final_name}`{size_note}"
    )


async def worker_loop(client: Client):
    loop = asyncio.get_running_loop()
    while True:
        job = await upload_queue.get()
        source_msg = job["source_msg"]
        chat_id = job["reply_chat_id"]
        new_name = job["final_name"]
        renamed_path = os.path.join(DOWNLOAD_DIR, f"{source_msg.id}_{new_name}")
        thumb_path = get_temp_thumb_file()

        status_msg = None
        try:
            status_msg = await client.send_message(
                chat_id,
                f"⬇️ **Download cheyyunnu: `0%`**\n`[░░░░░░░░░░]`\n📄 `{new_name}`"
            )

            dl_progress = make_progress_callback(loop, status_msg, "⬇️ **Download cheyyunnu**", new_name)

            downloaded = None
            for attempt in range(1, 5):
                try:
                    if attempt > 1:
                        await status_msg.edit_text(
                            f"⬇️ **Retry ({attempt}/4):** `{new_name}`"
                        )
                        await asyncio.sleep(3)
                    downloaded = await source_msg.download(
                        file_name=renamed_path,
                        progress=dl_progress,
                    )
                    if downloaded and os.path.exists(downloaded):
                        break
                except Exception as dl_err:
                    if attempt == 4:
                        raise dl_err

            if not downloaded or not os.path.exists(downloaded):
                await status_msg.edit_text(f"❌ Download failed: `{new_name}`")
                continue

            await status_msg.edit_text(
                f"⬆️ **DB Channel-il upload cheyyunnu: `0%`**\n`[░░░░░░░░░░]`\n📄 `{new_name}`"
            )
            ul_progress = make_progress_callback(loop, status_msg, "⬆️ **Upload cheyyunnu**", new_name)

            sent_msg = await client.send_document(
                chat_id=DB_CHANNEL_ID,
                document=downloaded,
                file_name=new_name,
                thumb=thumb_path,
                caption=new_name,
                progress=ul_progress,
            )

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

            await status_msg.edit_text(
                f"✅ **Done (`100%`):** `{new_name}`\n"
                f"🖼️ **Thumb:** {'Permanent thumb applied' if thumb_path else 'None'}\n"
                f"🗄️ **DB Indexed**"
            )
        except Exception as e:
            if status_msg:
                try:
                    await status_msg.edit_text(f"❌ **Error (`{new_name}`):** `{e}`")
                except Exception:
                    pass
        finally:
            cleanup_files(renamed_path, thumb_path)
            upload_queue.task_done()


async def main():
    await rename_bot.start()
    worker_task = asyncio.create_task(worker_loop(rename_bot))
    print("🚀 Rename & Upload Bot running (Queue + DB Permanent Thumb + Ban Words + Live % active)...")
    try:
        await asyncio.Event().wait()
    finally:
        worker_task.cancel()


if __name__ == "__main__":
    asyncio.run(main())
