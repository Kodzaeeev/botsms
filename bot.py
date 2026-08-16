import asyncio
import logging
import os
import random
import re
import sys
from datetime import datetime

from aiogram import Bot, Dispatcher, F, types
from aiogram.filters import CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup

from telethon import TelegramClient
from telethon.errors import (
    RPCError,
    UserDeactivatedBanError,
    PeerIdInvalidError,
    FloodWaitError,
    SessionPasswordNeededError,
    PhoneCodeInvalidError,
    PhoneCodeExpiredError,
    UserIsBlockedError,
    UserPrivacyRestrictedError,
    InputUserDeactivatedError,
    UserNotMutualContactError,
    UserIdInvalidError
)
import aiosqlite
# -------------------------------------------------------------------
API_ID = 38486669
API_HASH = "da049ab863b64a4c905be48069874321"

BOT_TOKEN = "8958561086:AAHq3zhJqlcgy_Stl6N7gVGnokn108Vhp2g"
DB_PATH = "bot_data.db"
SESSIONS_DIR = "userbot_sessions"
os.makedirs(SESSIONS_DIR, exist_ok=True)

# Настройки безопасности Telegram (для не-контактов)
MAX_DAILY_MESSAGES = None  # Без ограничений по количеству сообщений
MIN_DELAY_SEC = 25        # Минимальная пауза между сообщениями (сек)
MAX_DELAY_SEC = 60        # Максимальная пауза между сообщениями (сек)
MAX_BATCH_MESSAGES = 1000 # Максимум получателей за один запуск
AVERAGE_DELAY_SEC = (MIN_DELAY_SEC + MAX_DELAY_SEC) / 2

MAILING_RUNNING_USERS = set()
userbot_clients = {}
# -------------------------------------------------------------------
# 🧠 SPINTAX & ТЕКСТОВЫЙ ПАРСЕР
# -------------------------------------------------------------------
def spin_text(text: str) -> str:
    """Распаковывает Spintax вида {Привет|Здравствуйте|Добрый день}"""
    pattern = r"\{([^{}]+)\}"
    while re.search(pattern, text):
        def replace_match(match):
            options = match.group(1).split("|")
            return random.choice(options)
        text = re.sub(pattern, replace_match, text, count=1)
    return text

def format_personalized_text(raw_text: str, first_name: str, username: str) -> str:
    """Персонализирует текст и применяет Spintax"""
    text = spin_text(raw_text)
    name_str = first_name if first_name else "друзья"
    user_str = f"@{username}" if username else ""
    
    text = text.replace("{name}", name_str)
    text = text.replace("{username}", user_str)
    return text

def get_forwarded_user(message: types.Message):
    """Возвращает автора пересылки для старого и нового форматов Bot API."""
    if message.forward_from:
        return message.forward_from

    origin = message.forward_origin
    return getattr(origin, "sender_user", None) if origin else None

def get_recipient_target(user_id: int, username: str):
    """
    Для произвольного числового ID Telegram требует access_hash.
    По username Telethon сам получает нужные данные пользователя.
    """
    return f"@{username.lstrip('@')}" if username else user_id

def format_duration(seconds: float) -> str:
    """Показывает примерную длительность в удобном для пользователя виде."""
    total_seconds = max(0, int(round(seconds)))
    days, remainder = divmod(total_seconds, 24 * 60 * 60)
    hours, remainder = divmod(remainder, 60 * 60)
    minutes, secs = divmod(remainder, 60)

    parts = []
    if days:
        parts.append(f"{days} д")
    if hours:
        parts.append(f"{hours} ч")
    if minutes:
        parts.append(f"{minutes} мин")
    if secs and len(parts) < 2:
        parts.append(f"{secs} сек")

    return " ".join(parts[:2]) if parts else "меньше минуты"

def estimate_mailing_seconds(recipient_count: int) -> float:
    """Оценка по текущему безопасному интервалу между сообщениями."""
    return recipient_count * AVERAGE_DELAY_SEC

# -------------------------------------------------------------------
# 📦 БАЗА ДАННЫХ (SQLite)
# -------------------------------------------------------------------
async def init_db():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS recipients (
                owner_id INTEGER NOT NULL,
                user_id INTEGER NOT NULL,
                first_name TEXT,
                username TEXT,
                status TEXT DEFAULT 'pending',
                added_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (owner_id, user_id)
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS settings (
                owner_id INTEGER NOT NULL,
                key TEXT NOT NULL,
                value TEXT,
                PRIMARY KEY (owner_id, key)
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS send_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                owner_id INTEGER NOT NULL,
                user_id INTEGER,
                sent_at DATE DEFAULT (DATE('now'))
            )
        """)

        # Старые однопользовательские таблицы не позволяют одному получателю
        # находиться в базах разных пользователей, поэтому пересоздаём их один раз.
        async with db.execute("PRAGMA table_info(recipients)") as cursor:
            recipient_columns = await cursor.fetchall()
        recipient_pk = {row[1] for row in recipient_columns if row[5]}
        if recipient_pk != {"owner_id", "user_id"}:
            await db.execute("""
                CREATE TABLE recipients_new (
                    owner_id INTEGER NOT NULL,
                    user_id INTEGER NOT NULL,
                    first_name TEXT,
                    username TEXT,
                    status TEXT DEFAULT 'pending',
                    added_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    PRIMARY KEY (owner_id, user_id)
                )
            """)
            old_columns = {row[1] for row in recipient_columns}
            owner_value = "owner_id" if "owner_id" in old_columns else "0"
            await db.execute(f"""
                INSERT INTO recipients_new
                    (owner_id, user_id, first_name, username, status, added_at)
                SELECT {owner_value}, user_id, first_name, username, status, added_at
                FROM recipients
            """)
            await db.execute("DROP TABLE recipients")
            await db.execute("ALTER TABLE recipients_new RENAME TO recipients")

        async with db.execute("PRAGMA table_info(settings)") as cursor:
            settings_columns = await cursor.fetchall()
        settings_pk = {row[1] for row in settings_columns if row[5]}
        if settings_pk != {"owner_id", "key"}:
            await db.execute("""
                CREATE TABLE settings_new (
                    owner_id INTEGER NOT NULL,
                    key TEXT NOT NULL,
                    value TEXT,
                    PRIMARY KEY (owner_id, key)
                )
            """)
            old_columns = {row[1] for row in settings_columns}
            owner_value = "owner_id" if "owner_id" in old_columns else "0"
            await db.execute(f"""
                INSERT INTO settings_new (owner_id, key, value)
                SELECT {owner_value}, key, value FROM settings
            """)
            await db.execute("DROP TABLE settings")
            await db.execute("ALTER TABLE settings_new RENAME TO settings")

        async with db.execute("PRAGMA table_info(send_log)") as cursor:
            send_log_columns = {row[1] for row in await cursor.fetchall()}
        if "owner_id" not in send_log_columns:
            await db.execute(
                "ALTER TABLE send_log ADD COLUMN owner_id INTEGER NOT NULL DEFAULT 0"
            )
        await db.commit()

def get_userbot_client(owner_id: int) -> TelegramClient:
    """Возвращает отдельную Telethon-сессию для каждого пользователя панели."""
    if owner_id not in userbot_clients:
        os.makedirs(SESSIONS_DIR, exist_ok=True)
        session_path = os.path.join(SESSIONS_DIR, f"user_{owner_id}")
        userbot_clients[owner_id] = TelegramClient(session_path, API_ID, API_HASH)
    return userbot_clients[owner_id]

async def add_recipient(owner_id: int, user_id: int, first_name: str, username: str):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """
            INSERT INTO recipients (owner_id, user_id, first_name, username)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(owner_id, user_id) DO UPDATE SET
                first_name = excluded.first_name,
                username = excluded.username
            """,
            (owner_id, user_id, first_name, username)
        )
        await db.commit()

async def get_pending_recipients(owner_id: int):
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute(
            "SELECT user_id, first_name, username FROM recipients "
            "WHERE owner_id = ? AND status = 'pending'",
            (owner_id,)
        ) as cursor:
            return await cursor.fetchall()

async def update_recipient_status(owner_id: int, user_id: int, status: str):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "UPDATE recipients SET status = ? WHERE owner_id = ? AND user_id = ?",
            (status, owner_id, user_id)
        )
        if status == 'sent':
            await db.execute(
                "INSERT INTO send_log (owner_id, user_id) VALUES (?, ?)",
                (owner_id, user_id)
            )
        await db.commit()

async def get_daily_sent_count(owner_id: int) -> int:
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute(
            "SELECT COUNT(*) FROM send_log WHERE owner_id = ? AND sent_at = DATE('now')",
            (owner_id,)
        ) as cursor:
            row = await cursor.fetchone()
            return row[0] if row else 0

async def clear_recipients(owner_id: int):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("DELETE FROM recipients WHERE owner_id = ?", (owner_id,))
        await db.commit()

async def set_message_text(owner_id: int, text: str):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT INTO settings (owner_id, key, value) VALUES (?, 'text', ?) "
            "ON CONFLICT(owner_id, key) DO UPDATE SET value = excluded.value",
            (owner_id, text)
        )
        await db.commit()

async def get_message_text(owner_id: int):
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute(
            "SELECT value FROM settings WHERE owner_id = ? AND key = 'text'",
            (owner_id,)
        ) as cursor:
            row = await cursor.fetchone()
            return row[0] if row else "Текст не задан."

async def get_db_stats(owner_id: int):
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute(
            "SELECT COUNT(*) FROM recipients WHERE owner_id = ?", (owner_id,)
        ) as c:
            total = (await c.fetchone())[0]
        async with db.execute(
            "SELECT COUNT(*) FROM recipients WHERE owner_id = ? AND status = 'pending'",
            (owner_id,)
        ) as c:
            pending = (await c.fetchone())[0]
        async with db.execute(
            "SELECT COUNT(*) FROM recipients WHERE owner_id = ? AND status = 'sent'",
            (owner_id,)
        ) as c:
            sent = (await c.fetchone())[0]
        async with db.execute(
            "SELECT COUNT(*) FROM recipients WHERE owner_id = ? AND status = 'failed'",
            (owner_id,)
        ) as c:
            failed = (await c.fetchone())[0]
        return total, pending, sent, failed

# -------------------------------------------------------------------
# 🎨 КЛАВИАТУРЫ
# -------------------------------------------------------------------
async def main_keyboard(owner_id: int):
    is_auth = False
    userbot_client = get_userbot_client(owner_id)
    try:
        if userbot_client.is_connected():
            is_auth = await userbot_client.is_user_authorized()
    except Exception:
        pass

    auth_status_text = "✅ Аккаунт подключен" if is_auth else "📱 Подключить аккаунт"
    
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=auth_status_text, callback_data="menu_auth")],
        [InlineKeyboardButton(text="📥 База получателей", callback_data="menu_recipients"),
         InlineKeyboardButton(text="📝 Текст рассылки", callback_data="menu_text")],
        [InlineKeyboardButton(text="📊 Статистика", callback_data="menu_stats"),
         InlineKeyboardButton(text="🚀 ЗАПУСТИТЬ РАССЫЛКУ", callback_data="menu_start_mailing")]
    ])

def stop_keyboard():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🛑 ОСТАНОВИТЬ РАССЫЛКУ", callback_data="menu_stop_mailing")]
    ])

def back_keyboard():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔙 В главное меню", callback_data="menu_main")]
    ])

def recipients_keyboard():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🗑 Очистить всю базу", callback_data="clear_recipients")],
        [InlineKeyboardButton(text="🔙 В главное меню", callback_data="menu_main")]
    ])

# -------------------------------------------------------------------
# 🤖 AIOGRAM СЕРВИС И СОСТОЯНИЯ (FSM)
# -------------------------------------------------------------------
class Form(StatesGroup):
    waiting_for_text = State()

class AuthForm(StatesGroup):
    waiting_for_phone = State()
    waiting_for_code = State()
    waiting_for_password = State()

bot = Bot(token=BOT_TOKEN)
dp = Dispatcher(storage=MemoryStorage())

def is_admin(user_id: int) -> bool:
    """Все пользователи получают доступ к своему изолированному кабинету."""
    return True

@dp.message(CommandStart())
async def cmd_start(message: types.Message):
    if not is_admin(message.from_user.id):
        await message.answer("")
        return

    kb = await main_keyboard(message.from_user.id)
    await message.answer(
        "👋 **Панель управления рассылкой**\n\n"
        "• Пересылайте сюда сообщения людей — их ID будут сохранены в базу.\n"
        "• Поддерживается Spintax `{Привет|Здравствуйте}` и теги `{name}`, `{username}`.",
        reply_markup=kb,
        parse_mode="Markdown"
    )

@dp.callback_query(F.data == "menu_main")
async def cb_main(call: types.CallbackQuery, state: FSMContext):
    if not is_admin(call.from_user.id):
        return

    await state.clear()
    kb = await main_keyboard(call.from_user.id)
    await call.message.edit_text(
        "📱 **Главное меню панели управления**",
        reply_markup=kb,
        parse_mode="Markdown"
    )

# -------------------------------------------------------------------
# 🔐 АВТОРИЗАЦИЯ АККАУНТА ЧЕРЕЗ БОТА
# -------------------------------------------------------------------
@dp.callback_query(F.data == "menu_auth")
async def cb_auth(call: types.CallbackQuery, state: FSMContext):
    if not is_admin(call.from_user.id):
        return

    userbot_client = get_userbot_client(call.from_user.id)
    if not userbot_client.is_connected():
        await userbot_client.connect()

    if await userbot_client.is_user_authorized():
        me = await userbot_client.get_me()
        await call.message.edit_text(
            f"✅ **Аккаунт уже подключен!**\n\n"
            f"👤 **Имя:** {me.first_name}\n"
            f"🆔 **ID:** `{me.id}`\n"
            f"🏷 **Юзернейм:** @{me.username if me.username else 'нет'}",
            reply_markup=back_keyboard(),
            parse_mode="Markdown"
        )
    else:
        await state.set_state(AuthForm.waiting_for_phone)
        await call.message.edit_text(
            "📱 **Подключение личного аккаунта**\n\n"
            "Пришлите номер телефона в международном формате.\n"
            "Пример: `+79991234567`",
            reply_markup=back_keyboard(),
            parse_mode="Markdown"
        )

@dp.message(AuthForm.waiting_for_phone)
async def process_phone(message: types.Message, state: FSMContext):
    if not is_admin(message.from_user.id):
        return

    phone = message.text.strip().replace(" ", "")
    await state.update_data(phone=phone)
    userbot_client = get_userbot_client(message.from_user.id)
    
    try:
        if not userbot_client.is_connected():
            await userbot_client.connect()
            
        send_code_result = await userbot_client.send_code_request(phone)
        await state.update_data(phone_code_hash=send_code_result.phone_code_hash)
        
        await state.set_state(AuthForm.waiting_for_code)
        await message.answer(
            "📩 **Код отправлен!**\n\n"
            "Telegram направил вам код подтверждения.\n"
            "Пришлите полученный код в чат:",
            reply_markup=back_keyboard(),
            parse_mode="Markdown"
        )
    except Exception as e:
        await message.answer(f"❌ **Ошибка отправки кода:** `{e}`\n\nПопробуйте заново.", reply_markup=back_keyboard(), parse_mode="Markdown")
        await state.clear()

@dp.message(AuthForm.waiting_for_code)
async def process_code(message: types.Message, state: FSMContext):
    if not is_admin(message.from_user.id):
        return

    code = message.text.strip()
    data = await state.get_data()
    phone = data.get("phone")
    phone_code_hash = data.get("phone_code_hash")
    userbot_client = get_userbot_client(message.from_user.id)

    try:
        await userbot_client.sign_in(phone=phone, code=code, phone_code_hash=phone_code_hash)
        await state.clear()
        kb = await main_keyboard(message.from_user.id)
        await message.answer("🎉 **Аккаунт успешно авторизован!** Теперь можно запускать рассылки.", reply_markup=kb, parse_mode="Markdown")

    except SessionPasswordNeededError:
        await state.set_state(AuthForm.waiting_for_password)
        await message.answer(
            "🔐 **Требуется пароль 2FA!**\n\n"
            "На вашем аккаунте включена двухфакторная аутентификация.\n"
            "Введите ваш облачный пароль:",
            reply_markup=back_keyboard(),
            parse_mode="Markdown"
        )
    except (PhoneCodeInvalidError, PhoneCodeExpiredError):
        await message.answer("❌ **Неверный или просроченный код!** Попробуйте привязать аккаунт заново.", reply_markup=back_keyboard(), parse_mode="Markdown")
        await state.clear()
    except Exception as e:
        await message.answer(f"❌ **Ошибка входа:** `{e}`", reply_markup=back_keyboard(), parse_mode="Markdown")
        await state.clear()

@dp.message(AuthForm.waiting_for_password)
async def process_password(message: types.Message, state: FSMContext):
    if not is_admin(message.from_user.id):
        return

    password = message.text.strip()
    userbot_client = get_userbot_client(message.from_user.id)

    try:
        await userbot_client.sign_in(password=password)
        await state.clear()
        kb = await main_keyboard(message.from_user.id)
        await message.answer("🎉 **Аккаунт успешно авторизован!** Теперь можно запускать рассылки.", reply_markup=kb, parse_mode="Markdown")
    except Exception as e:
        await message.answer(f"❌ **Неверный пароль:** `{e}`\n\nПопробуйте ещё раз:", reply_markup=back_keyboard(), parse_mode="Markdown")

# -------------------------------------------------------------------
# ⚙️ ОСТАЛЬНЫЕ РАЗДЕЛЫ МЕНЮ
# -------------------------------------------------------------------
@dp.callback_query(F.data == "menu_recipients")
async def cb_recipients(call: types.CallbackQuery):
    if not is_admin(call.from_user.id):
        return

    total, pending, sent, failed = await get_db_stats(call.from_user.id)
    await call.message.edit_text(
        f"📥 **База получателей**\n\n"
        f"▪ Всего в базе: `{total}`\n"
        f"▪ В очереди: `{pending}`\n"
        f"▪ Уже отправлено: `{sent}`\n"
        f"▪ Ошибки (не отправлено): `{failed}`\n\n"
        f"💡 *Пересылайте сообщения людей в этот чат, чтобы пополнить очередь.*",
        reply_markup=recipients_keyboard(),
        parse_mode="Markdown"
    )

@dp.callback_query(F.data == "clear_recipients")
async def cb_clear_recipients(call: types.CallbackQuery):
    if not is_admin(call.from_user.id):
        return

    await clear_recipients(call.from_user.id)
    await call.answer("🗑 База очищена!", show_alert=True)
    await cb_recipients(call)

@dp.callback_query(F.data == "menu_text")
async def cb_text(call: types.CallbackQuery, state: FSMContext):
    if not is_admin(call.from_user.id):
        return

    current_text = await get_message_text(call.from_user.id)
    await state.set_state(Form.waiting_for_text)
    await call.message.edit_text(
        f"📝 **Текущий шаблон рассылки:**\n\n"
        f"```text\n{current_text}\n```\n\n"
        f"💡 **Поддерживаются шпаргалки:**\n"
        f"• `{{Привет|Здравствуйте|Добрый день}}` — выбор фразы.\n"
        f"• `{{name}}` — имя получателя.\n"
        f"• `{{username}}` — юзернейм получателя.\n\n"
        f"✍️ **Пришлите новый текст следующим сообщением:**",
        reply_markup=back_keyboard(),
        parse_mode="Markdown"
    )

@dp.message(Form.waiting_for_text)
async def process_new_text(message: types.Message, state: FSMContext):
    if not is_admin(message.from_user.id):
        return

    await set_message_text(message.from_user.id, message.text)
    await state.clear()
    
    preview = format_personalized_text(message.text, message.from_user.first_name or "", message.from_user.username or "")
    kb = await main_keyboard(message.from_user.id)
    await message.answer(
        f"✅ **Текст сохранен!**\n\n"
        f"👁 **Пример сгенерированного сообщения:**\n"
        f"_{preview}_",
        reply_markup=kb,
        parse_mode="Markdown"
    )

@dp.callback_query(F.data == "menu_stats")
async def cb_stats(call: types.CallbackQuery):
    if not is_admin(call.from_user.id):
        return

    total, pending, sent, failed = await get_db_stats(call.from_user.id)
    daily_sent = await get_daily_sent_count(call.from_user.id)
    await call.message.edit_text(
        f"📊 **Статистика и безопасность**\n\n"
        f"👥 Всего пользователей: `{total}`\n"
        f"⏳ Ожидают рассылки: `{pending}`\n"
        f"✅ Доставлено всего: `{sent}`\n"
        f"❌ Не доставлено: `{failed}`\n\n"
        f"🚀 **Сегодня отправлено:** `{daily_sent}` (без лимитов)",
        reply_markup=back_keyboard(),
        parse_mode="Markdown"
    )

@dp.message(F.forward_from | F.forward_origin)
async def handle_forwarded(message: types.Message):
    if not is_admin(message.from_user.id):
        return

    user = get_forwarded_user(message)
    if not user:
        await message.reply(
            "⚠️ У этого аккаунта **скрыта ссылка при пересылке** (настройки приватности). Telegram не передает его ID.",
            parse_mode="Markdown"
        )
        return

    first_name = user.first_name or ""
    username = user.username or ""
    await add_recipient(message.from_user.id, user.id, first_name, username)
    await message.reply(
            f"✅ **Добавлен в очередь:** {first_name} (@{username if username else 'без юзернейма'})",
        parse_mode="Markdown"
    )

@dp.message(F.forward_date & ~F.forward_origin)
async def handle_hidden_forward(message: types.Message):
    if not is_admin(message.from_user.id):
        return

    await message.reply(
        "⚠️ У этого аккаунта **скрыта ссылка при пересылке** (настройки приватности). Telegram не передает его ID.",
        parse_mode="Markdown"
    )

# -------------------------------------------------------------------
# 🚀 РАССЫЛКА С ЖИВЫМ ОБНОВЛЕНИЕМ СТАТУСА
# -------------------------------------------------------------------
@dp.callback_query(F.data == "menu_stop_mailing")
async def cb_stop_mailing(call: types.CallbackQuery):
    if not is_admin(call.from_user.id):
        return

    MAILING_RUNNING_USERS.discard(call.from_user.id)
    await call.answer("🛑 Остановка рассылки...", show_alert=True)

@dp.callback_query(F.data == "menu_start_mailing")
async def cb_start_mailing(call: types.CallbackQuery):
    if not is_admin(call.from_user.id):
        return

    owner_id = call.from_user.id
    userbot_client = get_userbot_client(owner_id)
    
    if not userbot_client.is_connected():
        await userbot_client.connect()

    if not await userbot_client.is_user_authorized():
        await call.answer("❌ Сначала подключите аккаунт в меню!", show_alert=True)
        return

    if owner_id in MAILING_RUNNING_USERS:
        await call.answer("⚠️ Рассылка уже выполняется!", show_alert=True)
        return

    pending_list = await get_pending_recipients(owner_id)
    raw_text = await get_message_text(owner_id)
    if not pending_list:
        await call.answer("❌ В очереди нет пользователей для отправки!", show_alert=True)
        return
    if raw_text == "Текст не задан.":
        await call.answer("❌ Укажите текст рассылки!", show_alert=True)
        return

    batch = pending_list[:MAX_BATCH_MESSAGES]
    total_in_batch = len(batch)
    remaining_in_queue = max(len(pending_list) - total_in_batch, 0)
    queue_note = (
        f"\n📥 После этого запуска останется в очереди: `{remaining_in_queue}`"
        if remaining_in_queue else ""
    )
    estimated_seconds = estimate_mailing_seconds(total_in_batch)

    MAILING_RUNNING_USERS.add(owner_id)
    status_msg = await call.message.edit_text(
        f"🚀 **Рассылка запущена...**\n\n"
        f"📨 В этом запуске: `{total_in_batch}` из максимум `{MAX_BATCH_MESSAGES}`\n"
        f"⏱ Ориентировочное время: `{format_duration(estimated_seconds)}`\n"
        f"🔄 Интервал: `{MIN_DELAY_SEC}–{MAX_DELAY_SEC} сек.`"
        f"{queue_note}",
        reply_markup=stop_keyboard(),
        parse_mode="Markdown"
    )
    await call.answer(f"Запущено: {total_in_batch} получателей")

    success_counter = 0
    fail_counter = 0
    total_in_queue = total_in_batch
    started_at = datetime.now()

    for index, (user_id, first_name, username) in enumerate(batch, start=1):
        kb = await main_keyboard(owner_id)
        if owner_id not in MAILING_RUNNING_USERS:
            await bot.send_message(
                owner_id,
                "🛑 **Рассылка остановлена пользователем!**",
                reply_markup=kb,
                parse_mode="Markdown"
            )
            return

        # Обновляем статусное сообщение
        try:
            elapsed_seconds = (datetime.now() - started_at).total_seconds()
            remaining_count = max(total_in_queue - index + 1, 0)
            remaining_seconds = estimate_mailing_seconds(remaining_count)
            await status_msg.edit_text(
                f"🚀 **Рассылка выполняется...** ({index}/{total_in_queue})\n\n"
                f"👤 **Текущий получатель:** {first_name} (`{user_id}`)\n"
                f"✅ Успешно: `{success_counter}` | ❌ Неисправимых ошибок: `{fail_counter}`\n"
                f"⏱ Прошло: `{format_duration(elapsed_seconds)}`\n"
                f"⏳ Осталось примерно: `{format_duration(remaining_seconds)}`",
                reply_markup=stop_keyboard(),
                parse_mode="Markdown"
            )
        except Exception:
            pass

        final_text = format_personalized_text(raw_text, first_name, username)

        try:
            await userbot_client.send_message(
                get_recipient_target(user_id, username),
                final_text
            )
            await update_recipient_status(owner_id, user_id, 'sent')
            success_counter += 1
            logging.info(f"[Успешно] Отправлено пользователю {user_id}")

            if index < total_in_queue:
                delay = random.randint(MIN_DELAY_SEC, MAX_DELAY_SEC)
                await asyncio.sleep(delay)

        except FloodWaitError as e:
            logging.warning(f"FloodWait: Telegram просит подождать {e.seconds} секунд")
            await update_recipient_status(owner_id, user_id, 'pending')
            await bot.send_message(
                owner_id,
                f"⚠️ Telegram ограничил отправку. Авто-пауза на {e.seconds} сек...",
                parse_mode="Markdown"
            )
            await asyncio.sleep(e.seconds + 5)

        except (UserDeactivatedBanError, PeerIdInvalidError, UserIsBlockedError, UserPrivacyRestrictedError, InputUserDeactivatedError, UserNotMutualContactError, UserIdInvalidError) as e:
            await update_recipient_status(owner_id, user_id, 'failed')
            fail_counter += 1
            logging.error(f"[Неисправимая ошибка] Пользователь {user_id} недоступен/заблокирован: {e}")

        except RPCError as e:
            await update_recipient_status(owner_id, user_id, 'pending')
            logging.error(f"[Временная ошибка Telegram API] {user_id}: {e}. Оставляем в очереди для повтора.")
            await asyncio.sleep(10)

        except Exception as e:
            await update_recipient_status(owner_id, user_id, 'pending')
            logging.error(f"[Временная/неизвестная ошибка] {user_id}: {e}. Оставляем в очереди для повтора.")
            await asyncio.sleep(5)

    MAILING_RUNNING_USERS.discard(owner_id)
    kb = await main_keyboard(owner_id)
    await bot.send_message(
        owner_id,
        f"✅ **Запуск завершён**\n"
        f"✅ Успешно отправлено: `{success_counter}`\n"
        f"❌ Не удалось отправить: `{fail_counter}`\n"
        f"⏱ Фактическое время: `{format_duration((datetime.now() - started_at).total_seconds())}`",
        reply_markup=kb,
        parse_mode="Markdown"
    )

# -------------------------------------------------------------------
# 🏁 ТОЧКА ВХОДА
# -------------------------------------------------------------------
async def main():
    logging.basicConfig(level=logging.INFO, stream=sys.stdout)
    await init_db()

    print("🚀 Запуск интерфейса управления Aiogram...")
    try:
        await dp.start_polling(bot)
    finally:
        for userbot_client in userbot_clients.values():
            if userbot_client.is_connected():
                await userbot_client.disconnect()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        print("Бот остановлен.")