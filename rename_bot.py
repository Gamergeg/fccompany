import asyncio
import os
import re
import time
from pyrogram import Client, filters
from pymongo import MongoClient
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer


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
DEFAULT_THUMB_PATH = os.path.join(DOWNLOAD_DIR, "default_thumb.jpg")
PREFIX = "[FC] "
# ----------------------------------------

os.makedirs(DOWNLOAD_DIR, exist_ok=True)

mongo_client = MongoClient(MONGO_URI)
db = mongo_client[DB_NAME]
files_col = db["files"]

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


def prepend_prefix_keep_name(orig_name: str, fallback_ext: str = ".mkv") -> str:
    cleaned = re.sub(r'[\\/:*?"<>|]+', "", (orig_name or "")).strip()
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
        if p and os.path.abspath(p) != os.path.abspath(DEFAULT_THUMB_PATH) and os.path.exists(p):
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
    thumb_ok = os.path.exists(DEFAULT_THUMB_PATH)
    q_size = upload_queue.qsize()
    await message.reply_text(
        "🎬 **Movie Rename & Upload Bot**\n\n"
        f"🏷️ **Prefix:** `{PREFIX.strip()}` (original name maattilla)\n"
        f"🖼️ **Permanent Thumb:** {'✅ Saved (maattunnathu vare ithu thanne)' if thumb_ok else '❌ Set cheyyuka (`/setthumb`)'}\n"
        f"📦 **Pending Queue:** `{q_size}` files\n\n"
        "• Oru file-o kure files-o forward/send cheyyuka—live `[%]` progress-oote rename cheythu DB Channel-il upload cheyyum!\n"
        "• Permanent image set/change cheyyaan: `/setthumb`\n"
        "• Queue status nokkaan: `/status`"
    )


@rename_bot.on_message(filters.private & filters.command("status"))
async def status_cmd(client, message):
    thumb_ok = os.path.exists(DEFAULT_THUMB_PATH)
    await message.reply_text(
        f"📊 **Bot Status**\n"
        f"• Pending Queue: `{upload_queue.qsize()}` files\n"
        f"• Permanent Thumb: {'✅ Active' if thumb_ok else '❌ Not set'}"
    )


@rename_bot.on_message(filters.private & filters.command("setthumb"))
async def set_thumb_cmd(client, message):
    user_states[message.from_user.id] = {"mode": "await_set_thumb"}
    await message.reply_text(
        "🖼️ Puthiya permanent thumbnail **photo** ayakkuka.\n"
        "*(Oru vattam save aakkiyaal pinne `/setthumb` vilichu maattunnathu vare ithu thanne nilkkum.)*"
    )


@rename_bot.on_message(filters.private & filters.photo)
async def receive_photo(client, message):
    user_id = message.from_user.id
    state = user_states.get(user_id)

    if not state or state.get("mode") != "await_set_thumb":
        await message.reply_text("ℹ️ Permanent image maattaan `/setthumb` adichittu photo ayakkuka.")
        return

    status_msg = await message.reply_text("🖼️ Permanent thumbnail save cheyyunnu...")
    temp_new_thumb = os.path.join(DOWNLOAD_DIR, f"new_thumb_{user_id}_{message.id}.jpg")
    try:
        downloaded_thumb = await message.download(file_name=temp_new_thumb)
        if not downloaded_thumb or not os.path.exists(downloaded_thumb):
            await status_msg.edit_text("❌ Thumbnail download cheyyaan pattiyilla.")
            return

        if os.path.exists(DEFAULT_THUMB_PATH):
            try:
                os.remove(DEFAULT_THUMB_PATH)
            except Exception:
                pass

        os.replace(downloaded_thumb, DEFAULT_THUMB_PATH)
        user_states.pop(user_id, None)
        await status_msg.edit_text(
            "✅ **Permanent thumbnail save aayi!**\n"
            "Ini ningal `/setthumb` vilichu change cheyyunnathu vare ella files-inum ee same image thanne verum."
        )
    except Exception as e:
        cleanup_files(temp_new_thumb)
        await status_msg.edit_text(f"❌ Thumbnail save cheyyaan error vannu: `{e}`")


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
        thumb_path = DEFAULT_THUMB_PATH if os.path.exists(DEFAULT_THUMB_PATH) else None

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
            cleanup_files(renamed_path)
            upload_queue.task_done()


async def main():
    await rename_bot.start()
    worker_task = asyncio.create_task(worker_loop(rename_bot))
    print("🚀 Rename & Upload Bot running (Queue + Permanent Thumb + Live % active)...")
    try:
        await asyncio.Event().wait()
    finally:
        worker_task.cancel()


if __name__ == "__main__":
    asyncio.run(main())
