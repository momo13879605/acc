#!/usr/bin/env python3
"""
Userbot برای انتقال محتوای تاپیک (Topic) از چت خصوصی به مقصد دیگر
بدون استفاده از فوروارد - مناسب برای سرورهای ضعیف و جلوگیری از بن شدن.
"""

import asyncio
import logging
import os
import random
import time
from datetime import datetime
from pathlib import Path
from typing import Union, Optional

from pyrogram import Client, filters
from pyrogram.errors import (
    FloodWait, RPCError, BadRequest, Forbidden,
    UserNotParticipant, ChatAdminRequired
)
from pyrogram.types import Message

# --------------------- تنظیمات (اینجا تغییر دهید) ---------------------
API_ID = 25691092                         # عدد صحیح از my.telegram.org
API_HASH = "9b92a8f741c1704f110cf5bf328026c5"        # رشته api_hash
ADMIN_ID = 5914346958                  # آیدی عددی شما (ادمین اصلی)

# مسیر ذخیره session فایل
SESSION_DIR = Path("sessions")
SESSION_DIR.mkdir(exist_ok=True)

# پوشه موقت برای دانلود فایل‌ها
TEMP_DIR = Path("temp_downloads")
TEMP_DIR.mkdir(exist_ok=True)

# تنظیمات تأخیر
DELAY_MIN = 3                          # حداقل تأخیر بین پیام‌ها (ثانیه)
DELAY_MAX = 6                          # حداکثر تأخیر
FLOOD_SLEEP_THRESHOLD = 30             # کلاینت floodهای کمتر از این را خودکار مدیریت می‌کند
BATCH_SIZE = 100                       # تعداد پیام در هر درخواست get_chat_history
MAX_RETRIES = 3                        # حداکثر تلاش مجدد در صورت خطا

# تنظیمات لاگ
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logger = logging.getLogger(__name__)

# --------------------- کلاینت اصلی ---------------------
app = Client(
    name="scraper_userbot",
    api_id=API_ID,
    api_hash=API_HASH,
    sleep_threshold=FLOOD_SLEEP_THRESHOLD,
    workdir=str(SESSION_DIR),
    no_updates=False,                 # دریافت آپدیت‌ها برای هندلرها
    takeout=False,                     # حالت عادی (نه export)
    workers=1                          # تک‌رشته برای کاهش فشار
)

# --------------------- توابع کمکی ---------------------
async def progress_callback(current: int, total: int, action: str, file_name: str):
    """نمایش درصد پیشرفت دانلود/آپلود در لاگ"""
    now = time.time()
    if not hasattr(progress_callback, "_last_time"):
        progress_callback._last_time = 0
    if now - progress_callback._last_time > 3 or current == total:
        percent = (current / total) * 100 if total else 0
        logger.info(f"{action} {file_name}: {percent:.1f}% ({current}/{total})")
        progress_callback._last_time = now


def get_media_info(msg: Message) -> Optional[tuple]:
    """
    تشخیص نوع رسانه و بازگرداندن:
    (نوع رسانه, تابع ارسال, پسوند پیش‌فرض, قابلیت کپشن)
    """
    if msg.document:
        return ("document", "send_document", msg.document.file_name or f"file_{msg.id}", True)
    if msg.video:
        return ("video", "send_video", f"video_{msg.id}.mp4", True)
    if msg.audio:
        return ("audio", "send_audio", msg.audio.file_name or f"audio_{msg.id}.mp3", True)
    if msg.photo:
        # عکس جدیدترین سایز انتخاب می‌شود (خود کتابخانه دانلود می‌کند)
        return ("photo", "send_photo", f"photo_{msg.id}.jpg", True)
    if msg.animation:
        return ("animation", "send_animation", msg.animation.file_name or f"animation_{msg.id}.mp4", True)
    if msg.sticker:
        return ("sticker", "send_sticker", f"sticker_{msg.id}.webp", False)
    if msg.voice:
        return ("voice", "send_voice", f"voice_{msg.id}.ogg", False)
    if msg.video_note:
        return ("video_note", "send_video_note", f"video_note_{msg.id}.mp4", False)
    return None


async def download_with_retry(msg: Message, file_path: Path) -> bool:
    """دانلود فایل با تلاش مجدد در صورت شکست"""
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            await msg.download(file_name=str(file_path))
            return True
        except FloodWait as e:
            logger.warning(f"FloodWait هنگام دانلود: {e.value} ثانیه. صبر می‌کنیم...")
            await asyncio.sleep(e.value)
        except Exception as e:
            logger.error(f"تلاش {attempt}/{MAX_RETRIES} برای دانلود ناموفق: {e}")
            if attempt == MAX_RETRIES:
                return False
            await asyncio.sleep(5 * attempt)  # تأخیر تصاعدی
    return False


async def upload_with_retry(client: Client, destination: Union[str, int],
                            file_path: Path, caption: Optional[str],
                            media_type: str) -> bool:
    """آپلود فایل با تلاش مجدد"""
    send_func = getattr(client, media_type)  # مثلاً client.send_document
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            await send_func(
                chat_id=destination,
                document=str(file_path),   # برای اکثر توابع یکی است
                caption=caption,
                progress=progress_callback,
                progress_args=(f"آپلود {file_path.name}",)
            )
            return True
        except FloodWait as e:
            logger.warning(f"FloodWait هنگام آپلود: {e.value} ثانیه")
            await asyncio.sleep(e.value)
        except Exception as e:
            logger.error(f"تلاش {attempt}/{MAX_RETRIES} برای آپلود ناموفق: {e}")
            if attempt == MAX_RETRIES:
                return False
            await asyncio.sleep(5 * attempt)
    return False


async def safe_send_text(client: Client, destination: Union[str, int], text: str) -> bool:
    """ارسال متن ساده با مدیریت خطا"""
    try:
        await client.send_message(
            chat_id=destination,
            text=text,
            disable_web_page_preview=True
        )
        return True
    except FloodWait as e:
        logger.warning(f"FloodWait در ارسال متن: {e.value} ثانیه")
        await asyncio.sleep(e.value)
        # دوباره تلاش می‌کنیم (فقط یک بار)
        try:
            await client.send_message(
                chat_id=destination,
                text=text,
                disable_web_page_preview=True
            )
            return True
        except Exception as e2:
            logger.error(f"ارسال متن بعد از FloodWait هم ناموفق بود: {e2}")
            return False
    except Exception as e:
        logger.error(f"خطا در ارسال متن: {e}")
        return False

# --------------------- متن راهنما ---------------------
HELP_TEXT = """
**🤖 ربات انتقال محتوای تاپیک**

🔹 **دستورات موجود (فقط ادمین):**

`/help` — نمایش این راهنما
`/scrape <chat_id> <topic_id> [dest_id]` — انتقال کل محتوای تاپیک

🔸 **پارامترها:**
• `chat_id` — آیدی عددی گروه/کانال مبدأ (مثلاً `-1001234567890`)
• `topic_id` — شماره تاپیک (عدد صحیح)
• `dest_id` (اختیاری) — مقصد: آیدی عددی گروه یا `me` برای سیو مسیج

📌 **مثال:**
`/scrape -100111222333 5`   → ارسال به سیو مسیج
`/scrape -100111222333 5 -100444555666`   → ارسال به گروه دیگر

⚠️ نکته: فایل‌ها دانلود و سپس آپلود می‌شوند؛ فوروارد انجام نمی‌شود.
"""

# --------------------- دستور /help ---------------------
@app.on_message(filters.command("help") & filters.user(ADMIN_ID))
async def help_command(client: Client, message: Message):
    await message.reply(HELP_TEXT, quote=True)
    logger.info("دستور /help اجرا شد.")

# --------------------- دستور /scrape ---------------------
@app.on_message(filters.command("scrape") & filters.user(ADMIN_ID))
async def scrape_command(client: Client, message: Message):
    args = message.text.split()
    if len(args) < 3:
        await message.reply("❌ تعداد پارامترها نادرست. راهنما: `/help`", quote=True)
        return

    try:
        source_chat = int(args[1])
        topic_id = int(args[2])
        dest_chat = int(args[3]) if len(args) >= 4 else "me"
    except ValueError:
        await message.reply("❌ آیدی‌ها باید عددی باشند.", quote=True)
        return

    # ارسال پیام اولیه
    status_msg = await message.reply(
        f"⏳ در حال بررسی چت `{source_chat}` تاپیک `{topic_id}`...",
        quote=True
    )

    # دریافت همه پیام‌های تاپیک
    logger.info(f"شروع دریافت تاریخچه از {source_chat} تاپیک {topic_id}")
    all_messages = []
    offset_id = 0
    empty_runs = 0

    try:
        while True:
            try:
                messages = await client.get_chat_history(
                    chat_id=source_chat,
                    topic_id=topic_id,
                    offset_id=offset_id,
                    limit=BATCH_SIZE
                )
            except ChatAdminRequired:
                await status_msg.edit_text("❌ ربات در چت مبدأ مدیر نیست یا دسترسی ندارد.")
                return
            except UserNotParticipant:
                await status_msg.edit_text("❌ اکانت در چت مبدأ عضو نیست.")
                return
            except Exception as e:
                logger.error(f"خطا در get_chat_history: {e}")
                await status_msg.edit_text(f"❌ خطا در دریافت پیام‌ها: {e}")
                return

            if not messages:
                break

            all_messages.extend(messages)
            offset_id = messages[-1].id

            # برای جلوگیری از لوپ بی‌نهایت در صورت خطای سرور
            if len(messages) < BATCH_SIZE:
                empty_runs += 1
                if empty_runs > 3:
                    break
            else:
                empty_runs = 0

            # تأخیر کوچک برای جلوگیری از Flood
            await asyncio.sleep(0.5)

    except FloodWait as e:
        logger.warning(f"FloodWait در دریافت تاریخچه: {e.value} ثانیه")
        await asyncio.sleep(e.value)
        # دوباره تلاش کلی؟ می‌توانیم از نو ادامه دهیم ولی برای سادگی خطا می‌دهیم
        await status_msg.edit_text(f"❌ دریافت تاریخچه متوقف شد (FloodWait {e.value}s). لطفاً بعداً تلاش کنید.")
        return

    # معکوس کردن برای ارسال قدیمی‌ترین اول
    all_messages.reverse()
    total = len(all_messages)
    logger.info(f"تعداد کل پیام‌ها: {total}")

    if total == 0:
        await status_msg.edit_text("⚠️ هیچ پیامی در این تاپیک یافت نشد.")
        return

    # آپدیت پیام وضعیت
    await status_msg.edit_text(f"📦 {total} پیام دریافت شد. انتقال آغاز می‌شود...\n"
                               f"مقصد: {dest_chat if dest_chat != 'me' else 'Saved Messages'}")

    # حلقه اصلی انتقال
    success_count = 0
    failed_count = 0
    skipped_count = 0

    for idx, msg in enumerate(all_messages, 1):
        # تأخیر تصادفی بین پیام‌ها
        delay = random.uniform(DELAY_MIN, DELAY_MAX)
        await asyncio.sleep(delay)

        # ---- مورد ۱: فقط متن (بدون رسانه) ----
        if msg.text and not msg.media:
            caption = msg.text.markdown if msg.text else None
            if caption:
                success = await safe_send_text(client, dest_chat, caption)
                if success:
                    success_count += 1
                    logger.info(f"[{idx}/{total}] متن ارسال شد.")
                else:
                    failed_count += 1
            else:
                skipped_count += 1
            continue

        # ---- مورد ۲: دارای رسانه (عکس، فایل، ویدیو...) ----
        media_info = get_media_info(msg)
        if not media_info:
            # پیام سیستمی یا بدون محتوای قابل انتقال
            skipped_count += 1
            continue

        media_type, send_method_name, default_filename, has_caption = media_info

        # کپشن را فقط در صورتی که نوع رسانه پشتیبانی کند اضافه می‌کنیم
        caption = None
        if has_caption and msg.caption:
            caption = msg.caption.markdown if msg.caption.markdown else msg.caption

        file_path = TEMP_DIR / default_filename

        # دانلود فایل
        logger.info(f"[{idx}/{total}] دانلود {media_type}...")
        downloaded = await download_with_retry(msg, file_path)
        if not downloaded:
            logger.error(f"[{idx}/{total}] دانلود ناموفق بود. رد شد.")
            failed_count += 1
            # پاکسازی فایل نیمه‌کاره
            if file_path.exists():
                os.remove(file_path)
            continue

        file_size = file_path.stat().st_size
        logger.info(f"[{idx}/{total}] دانلود شد ({file_size / 1024 / 1024:.1f} مگابایت). در حال آپلود...")

        # آپلود فایل
        uploaded = await upload_with_retry(
            client, dest_chat, file_path, caption, send_method_name
        )

        # حذف فایل موقت (حتماً حتی در صورت خطا)
        try:
            os.remove(file_path)
        except Exception as e:
            logger.error(f"حذف فایل موقت با خطا مواجه شد: {e}")

        if uploaded:
            success_count += 1
            logger.info(f"[{idx}/{total}] ✅ ارسال موفق.")
        else:
            failed_count += 1
            logger.warning(f"[{idx}/{total}] ❌ ارسال ناموفق.")

    # گزارش نهایی
    final_report = (
        f"**انتقال به پایان رسید ✅**\n\n"
        f"📊 آمار:\n"
        f"• موفق: {success_count}\n"
        f"• ناموفق: {failed_count}\n"
        f"• نادیده گرفته شده: {skipped_count}\n"
        f"• کل پیام‌ها: {total}"
    )
    await status_msg.edit_text(final_report)
    logger.info("عملیات انتقال کامل شد.")

# --------------------- شروع برنامه ---------------------
if __name__ == "__main__":
    print("🚀 Userbot آماده راه‌اندازی...")
    print("نکته: در اولین اجرا باید با شماره تلفن یا QR لاگین کنید.")
    app.run()