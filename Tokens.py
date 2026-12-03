import asyncio
import html
import logging
from datetime import datetime, timedelta, timezone
from time import monotonic

import aiosqlite
from aiogram import Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.filters import Command, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import (
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    LabeledPrice,
    Message,
    PreCheckoutQuery,
)

from config import (
    ADMIN_IDS,
    ADMIN_PASSWORD,
    ADMIN_SESSION_MINUTES,
    BOT_TOKEN,
    DB_PATH,
    DISCLAIMER_TEXT,
    NOMINALS,
    RESERVE_MINUTES,
    SUPPORT_USERNAME,
)

logging.basicConfig(level=logging.INFO)
router = Router()


class AdminAuthStates(StatesGroup):
    waiting_for_password = State()


class AdminUploadStates(StatesGroup):
    waiting_for_codes = State()


# Активные админ-сессии в памяти процесса: {user_id: expires_at_monotonic}
ADMIN_SESSIONS: dict[int, float] = {}


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def to_iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def is_admin(user_id: int | None) -> bool:
    return user_id is not None and user_id in ADMIN_IDS


def has_active_admin_session(user_id: int | None) -> bool:
    if not is_admin(user_id):
        return False
    expires_at = ADMIN_SESSIONS.get(user_id)
    if expires_at is None:
        return False
    if monotonic() >= expires_at:
        ADMIN_SESSIONS.pop(user_id, None)
        return False
    return True


def grant_admin_session(user_id: int) -> None:
    ADMIN_SESSIONS[user_id] = monotonic() + ADMIN_SESSION_MINUTES * 60


async def ensure_admin_callback(callback: CallbackQuery) -> bool:
    user_id = callback.from_user.id if callback.from_user else None
    if not has_active_admin_session(user_id):
        await callback.answer(
            "Сессия истекла или доступ закрыт. Введите /admin и пароль заново.",
            show_alert=True,
        )
        return False
    return True


# ==================== БАЗА ДАННЫХ И БРОНИРОВАНИЕ ====================

async def init_db() -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS promocodes (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                nominal TEXT NOT NULL,
                code TEXT NOT NULL UNIQUE,
                status TEXT NOT NULL DEFAULT 'free', -- free | reserved | sold
                reserved_by INTEGER,
                reserved_until TEXT,
                buyer_id INTEGER,
                buyer_username TEXT,
                paid_stars INTEGER DEFAULT 0,
                sold_at TEXT
            )
        """)
        await db.execute(
            "CREATE INDEX IF NOT EXISTS idx_promo_nominal_status ON promocodes (nominal, status)"
        )
        await db.commit()


async def release_expired_reservations() -> int:
    """Возвращает в статус 'free' токены с истекшей бронью."""
    now_str = to_iso(utc_now())
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("BEGIN IMMEDIATE")
        cursor = await db.execute(
            """
            UPDATE promocodes
            SET status = 'free', reserved_by = NULL, reserved_until = NULL
            WHERE status = 'reserved' AND reserved_until IS NOT NULL AND reserved_until <= ?
            """,
            (now_str,),
        )
        released = cursor.rowcount
        await db.commit()
        return released


async def get_available_counts() -> dict[str, int]:
    """Количество реально доступных (не проданных и не забронированных) токенов по номиналам."""
    await release_expired_reservations()
    counts = {k: 0 for k in NOMINALS}
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute(
            "SELECT nominal, COUNT(*) FROM promocodes WHERE status = 'free' GROUP BY nominal"
        ) as cursor:
            async for nominal, cnt in cursor:
                if nominal in counts:
                    counts[nominal] = cnt
    return counts


async def reserve_promocode(nominal: str, user_id: int) -> tuple[bool, str]:
    """
    Атомарно бронирует 1 токен указанного номинала на RESERVE_MINUTES минут.
    Если у пользователя уже есть активная бронь этого номинала — продлевает её.
    """
    await release_expired_reservations()
    now = utc_now()
    now_str = to_iso(now)
    until_str = to_iso(now + timedelta(minutes=RESERVE_MINUTES))

    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("BEGIN IMMEDIATE")

        async with db.execute(
            """
            SELECT id, code FROM promocodes
            WHERE nominal = ? AND status = 'reserved' AND reserved_by = ? AND reserved_until > ?
            ORDER BY id ASC LIMIT 1
            """,
            (nominal, user_id, now_str),
        ) as cursor:
            existing = await cursor.fetchone()

        if existing:
            promo_id, code = existing
            await db.execute(
                "UPDATE promocodes SET reserved_until = ? WHERE id = ?",
                (until_str, promo_id),
            )
            await db.commit()
            return True, code

        async with db.execute(
            """
            SELECT id, code FROM promocodes
            WHERE nominal = ? AND status = 'free'
            ORDER BY id ASC LIMIT 1
            """,
            (nominal,),
        ) as cursor:
            free_row = await cursor.fetchone()

        if not free_row:
            await db.rollback()
            return False, "out_of_stock"

        promo_id, code = free_row
        await db.execute(
            """
            UPDATE promocodes
            SET status = 'reserved', reserved_by = ?, reserved_until = ?
            WHERE id = ? AND status = 'free'
            """,
            (user_id, until_str, promo_id),
        )
        await db.commit()
        return True, code


async def finalize_sale(
    nominal: str,
    user_id: int,
    username: str | None,
    paid_stars: int,
) -> tuple[str | None, str]:
    """
    Переводит забронированный (или при необходимости свободный) токен в статус 'sold'.
    """
    now = utc_now()
    now_str = to_iso(now)

    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("BEGIN IMMEDIATE")

        async with db.execute(
            """
            SELECT id, code FROM promocodes
            WHERE nominal = ? AND status = 'reserved' AND reserved_by = ?
            ORDER BY id ASC LIMIT 1
            """,
            (nominal, user_id),
        ) as cursor:
            row = await cursor.fetchone()

        if not row:
            async with db.execute(
                """
                SELECT id, code FROM promocodes
                WHERE nominal = ? AND status = 'free'
                ORDER BY id ASC LIMIT 1
                """,
                (nominal,),
            ) as cursor:
                row = await cursor.fetchone()

        if not row:
            await db.rollback()
            return None, "no_code_left"

        promo_id, code = row
        await db.execute(
            """
            UPDATE promocodes
            SET status = 'sold',
                reserved_by = NULL,
                reserved_until = NULL,
                buyer_id = ?,
                buyer_username = ?,
                paid_stars = ?,
                sold_at = ?
            WHERE id = ?
            """,
            (user_id, username or "", paid_stars, now_str, promo_id),
        )
        await db.commit()
        return code, "ok"


async def add_promocodes(nominal: str, raw_codes: list[str]) -> tuple[int, int]:
    """Добавляет список токенов в БД. Возвращает (добавлено, пропущено_дублей_или_пустых)."""
    cleaned = []
    seen_in_batch = set()
    skipped = 0

    for line in raw_codes:
        code = line.strip()
        if not code:
            continue
        if code in seen_in_batch:
            skipped += 1
            continue
        seen_in_batch.add(code)
        cleaned.append(code)

    added = 0
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("BEGIN IMMEDIATE")
        for code in cleaned:
            cursor = await db.execute(
                "INSERT OR IGNORE INTO promocodes (nominal, code, status) VALUES (?, ?, 'free')",
                (nominal, code),
            )
            if cursor.rowcount > 0:
                added += 1
            else:
                skipped += 1
        await db.commit()

    return added, skipped


async def get_admin_stock_report() -> str:
    await release_expired_reservations()
    stats = {k: {"free": 0, "reserved": 0, "sold": 0} for k in NOMINALS}
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute(
            "SELECT nominal, status, COUNT(*) FROM promocodes GROUP BY nominal, status"
        ) as cursor:
            async for nominal, status, cnt in cursor:
                if nominal in stats and status in stats[nominal]:
                    stats[nominal][status] = cnt

    lines = ["📦 <b>Остатки токенов по номиналам:</b>\n"]
    total_free = 0
    total_reserved = 0
    total_sold = 0

    for key, info in NOMINALS.items():
        s = stats[key]
        total_free += s["free"]
        total_reserved += s["reserved"]
        total_sold += s["sold"]
        lines.append(
            f"• <b>{info['label']}</b> ({key}): "
            f"свободно <b>{s['free']}</b> | бронь <b>{s['reserved']}</b> | продано <b>{s['sold']}</b>"
        )

    lines.append(
        f"\n<b>Итого:</b> свободно <b>{total_free}</b>, "
        f"в брони <b>{total_reserved}</b>, продано <b>{total_sold}</b>"
    )
    return "\n".join(lines)


async def get_sales_stats_report() -> str:
    total_sales = 0
    total_stars = 0
    by_nominal: dict[str, tuple[int, int]] = {k: (0, 0) for k in NOMINALS}

    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute(
            """
            SELECT nominal, COUNT(*), COALESCE(SUM(paid_stars), 0)
            FROM promocodes
            WHERE status = 'sold'
            GROUP BY nominal
            """
        ) as cursor:
            async for nominal, cnt, stars_sum in cursor:
                cnt_int = int(cnt)
                stars_int = int(stars_sum)
                total_sales += cnt_int
                total_stars += stars_int
                if nominal in by_nominal:
                    by_nominal[nominal] = (cnt_int, stars_int)

    lines = [
        "📊 <b>Статистика продаж:</b>\n",
        f"• Всего продано токенов: <b>{total_sales}</b>",
        f"• Общая выручка: <b>{total_stars} ⭐</b>\n",
        "<b>По номиналам:</b>",
    ]
    for key, info in NOMINALS.items():
        cnt, stars_sum = by_nominal[key]
        lines.append(f"• <b>{info['label']}</b>: <b>{cnt}</b> шт. — <b>{stars_sum} ⭐</b>")

    return "\n".join(lines)


# ==================== КЛАВИАТУРЫ И ТЕКСТЫ ====================

def main_menu_text() -> str:
    return (
        "👋 <b>Магазин токенов для darkapi.shop</b>\n\n"
        f"Выберите номинал токена. Оплата в <b>Telegram Stars ⭐</b>, "
        f"бронь на оплату действует <b>{RESERVE_MINUTES} мин</b>.\n\n"
        f"{DISCLAIMER_TEXT}\n\n"
        f"💬 Поддержка: {html.escape(SUPPORT_USERNAME)}"
    )


def catalog_keyboard(counts: dict[str, int]) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    for key, info in NOMINALS.items():
        avail = counts.get(key, 0)
        if avail > 0:
            btn_text = f"🔑 {info['label']} — {info['price_stars']} ⭐ (в наличии: {avail})"
            cb_data = f"select_nominal:{key}"
        else:
            btn_text = f"🚫 {info['label']} — {info['price_stars']} ⭐ (нет в наличии)"
            cb_data = "sold_out"
        rows.append([InlineKeyboardButton(text=btn_text, callback_data=cb_data)])

    rows.append([InlineKeyboardButton(text="🔄 Обновить наличие", callback_data="refresh_catalog")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def confirm_purchase_keyboard(nominal: str) -> InlineKeyboardMarkup:
    price = NOMINALS[nominal]["price_stars"]
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text=f"⭐ Оплатить {price} Stars", callback_data=f"pay_stars:{nominal}")],
            [InlineKeyboardButton(text="⬅️ Назад к выбору номинала", callback_data="refresh_catalog")],
        ]
    )


def admin_menu_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="➕ Загрузить токены", callback_data="admin_upload_menu")],
            [InlineKeyboardButton(text="📦 Остатки по номиналам", callback_data="admin_stock")],
            [InlineKeyboardButton(text="📊 Статистика продаж", callback_data="admin_stats")],
        ]
    )


def admin_nominals_keyboard() -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    row: list[InlineKeyboardButton] = []
    for key, info in NOMINALS.items():
        row.append(InlineKeyboardButton(text=f"{info['label']} ({key})", callback_data=f"admin_add_nom:{key}"))
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    rows.append([InlineKeyboardButton(text="⬅️ В админ-меню", callback_data="admin_back")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


# ==================== ХЕНДЛЕРЫ ПОКУПАТЕЛЯ ====================

@router.message(CommandStart())
async def cmd_start(message: Message) -> None:
    counts = await get_available_counts()
    await message.answer(
        main_menu_text(),
        reply_markup=catalog_keyboard(counts),
    )


@router.callback_query(F.data == "refresh_catalog")
async def cb_refresh_catalog(callback: CallbackQuery) -> None:
    counts = await get_available_counts()
    await callback.message.edit_text(
        main_menu_text(),
        reply_markup=catalog_keyboard(counts),
    )
    await callback.answer("Каталог обновлён")


@router.callback_query(F.data == "sold_out")
async def cb_sold_out(callback: CallbackQuery) -> None:
    await callback.answer("Токены этого номинала сейчас закончились.", show_alert=True)


@router.callback_query(F.data.startswith("select_nominal:"))
async def cb_select_nominal(callback: CallbackQuery) -> None:
    nominal = callback.data.split(":", 1)[1]
    if nominal not in NOMINALS:
        await callback.answer("Неизвестный номинал", show_alert=True)
        return

    info = NOMINALS[nominal]
    counts = await get_available_counts()
    if counts.get(nominal, 0) <= 0:
        await callback.answer("К сожалению, этот номинал только что закончился.", show_alert=True)
        await callback.message.edit_reply_markup(reply_markup=catalog_keyboard(counts))
        return

    text = (
        f"🔑 <b>Токен darkapi.shop — {info['label']}</b>\n"
        f"Стоимость: <b>{info['price_stars']} ⭐</b>\n"
        f"Время на оплату после нажатия кнопки оплаты: <b>{RESERVE_MINUTES} мин</b>\n\n"
        f"{DISCLAIMER_TEXT}"
    )
    await callback.message.edit_text(text, reply_markup=confirm_purchase_keyboard(nominal))
    await callback.answer()


@router.callback_query(F.data.startswith("pay_stars:"))
async def cb_pay_stars(callback: CallbackQuery, bot: Bot) -> None:
    nominal = callback.data.split(":", 1)[1]
    if nominal not in NOMINALS:
        await callback.answer("Неизвестный номинал", show_alert=True)
        return

    user = callback.from_user
    reserved_ok, _ = await reserve_promocode(nominal, user.id)
    if not reserved_ok:
        counts = await get_available_counts()
        await callback.message.edit_text(
            "😔 Свободные токены этого номинала закончились или уже забронированы.",
            reply_markup=catalog_keyboard(counts),
        )
        await callback.answer("Нет свободных токенов", show_alert=True)
        return

    info = NOMINALS[nominal]
    await callback.answer()

    await bot.send_invoice(
        chat_id=callback.message.chat.id,
        title=f"Токен darkapi.shop ({info['label']})",
        description=(
            f"Номинал {info['label']}. Возврату не подлежит. "
            f"Активация на darkapi.shop. Только 1 токен на 1 устройство."
        ),
        payload=f"promo:{nominal}:{user.id}",
        provider_token="",
        currency="XTR",
        prices=[LabeledPrice(label=f"Токен {info['label']}", amount=info["price_stars"])],
    )


@router.pre_checkout_query()
async def on_pre_checkout(pre_checkout_query: PreCheckoutQuery) -> None:
    payload = pre_checkout_query.invoice_payload or ""
    parts = payload.split(":")
    if len(parts) != 3 or parts[0] != "promo":
        await pre_checkout_query.answer(ok=False, error_message="Некорректный счёт.")
        return

    nominal = parts[1]
    if nominal not in NOMINALS:
        await pre_checkout_query.answer(ok=False, error_message="Номинал не найден.")
        return

    reserved_ok, _ = await reserve_promocode(nominal, pre_checkout_query.from_user.id)
    if not reserved_ok:
        await pre_checkout_query.answer(
            ok=False,
            error_message="Токены этого номинала закончились. Средства не списаны.",
        )
        return

    await pre_checkout_query.answer(ok=True)


@router.message(F.successful_payment)
async def on_successful_payment(message: Message, bot: Bot) -> None:
    sp = message.successful_payment
    payload = sp.invoice_payload or ""
    parts = payload.split(":")
    nominal = parts[1] if len(parts) >= 2 else ""

    if nominal not in NOMINALS:
        await message.answer(
            "✅ Оплата получена, но не удалось определить номинал. Напишите администратору."
        )
        return

    user = message.from_user
    code, _ = await finalize_sale(
        nominal=nominal,
        user_id=user.id,
        username=user.username,
        paid_stars=sp.total_amount,
    )

    info = NOMINALS[nominal]
    if not code:
        await message.answer(
            "⚠️ Оплата прошла, но свободный токен не найден. "
            "Свяжитесь с администратором — мы решим вопрос вручную."
        )
        for admin_id in ADMIN_IDS:
            try:
                await bot.send_message(
                    admin_id,
                    f"🚨 <b>Критично: оплата прошла, но токена нет!</b>\n"
                    f"Покупатель: @{html.escape(user.username or 'без_username')} (ID: <code>{user.id}</code>)\n"
                    f"Номинал: <b>{info['label']}</b> ({nominal}), оплачено: <b>{sp.total_amount} ⭐</b>",
                )
            except Exception:
                pass
        return

    safe_code = html.escape(code)
    await message.answer(
        f"🎉 <b>Оплата прошла успешно!</b>\n\n"
        f"• Номинал: <b>{info['label']}</b>\n"
        f"• Ваш токен: <code>{safe_code}</code>\n"
        f"• ID платежа: <code>{html.escape(sp.telegram_payment_charge_id)}</code>\n\n"
        f"{DISCLAIMER_TEXT}"
    )

    counts = await get_available_counts()
    await message.answer("Хотите выбрать ещё один номинал?", reply_markup=catalog_keyboard(counts))

    user_tag = f"@{html.escape(user.username)}" if user.username else "без username"
    for admin_id in ADMIN_IDS:
        try:
            await bot.send_message(
                admin_id,
                f"💰 <b>Новая продажа!</b>\n"
                f"• Номинал: <b>{info['label']}</b> ({nominal})\n"
                f"• Сумма: <b>{sp.total_amount} ⭐</b>\n"
                f"• Покупатель: {user_tag} (ID: <code>{user.id}</code>)\n"
                f"• Выданный токен: <code>{safe_code}</code>",
            )
        except Exception:
            pass


# ==================== АВТОРИЗАЦИЯ И АДМИН-ПАНЕЛЬ ====================

@router.message(Command("admin"))
async def cmd_admin(message: Message, state: FSMContext) -> None:
    user_id = message.from_user.id if message.from_user else None
    if not is_admin(user_id):
        return

    await state.clear()
    if has_active_admin_session(user_id):
        await message.answer(
            "🛠 <b>Админ-панель магазина токенов darkapi.shop</b>",
            reply_markup=admin_menu_keyboard(),
        )
        return

    await state.set_state(AdminAuthStates.waiting_for_password)
    await message.answer(
        "🔐 Введите пароль администратора для доступа к панели:\n"
        "<i>(Для отмены отправьте /cancel)</i>"
    )


@router.message(Command("cancel"), AdminAuthStates.waiting_for_password)
async def cancel_admin_auth(message: Message, state: FSMContext) -> None:
    await state.clear()
    await message.answer("Вход в админ-панель отменён.")


@router.message(AdminAuthStates.waiting_for_password)
async def process_admin_password(message: Message, state: FSMContext) -> None:
    user_id = message.from_user.id if message.from_user else None
    if not is_admin(user_id):
        await state.clear()
        return

    entered = (message.text or "").strip()
    try:
        await message.delete()
    except Exception:
        pass

    if entered != ADMIN_PASSWORD:
        await message.answer("❌ Неверный пароль. Попробуйте ещё раз или введите /cancel.")
        return

    await state.clear()
    grant_admin_session(user_id)
    await message.answer(
        "✅ Доступ разрешён.\n\n🛠 <b>Админ-панель магазина токенов darkapi.shop</b>",
        reply_markup=admin_menu_keyboard(),
    )


@router.callback_query(F.data == "admin_back")
async def cb_admin_back(callback: CallbackQuery, state: FSMContext) -> None:
    if not await ensure_admin_callback(callback):
        return
    await state.clear()
    await callback.message.edit_text(
        "🛠 <b>Админ-панель магазина токенов darkapi.shop</b>",
        reply_markup=admin_menu_keyboard(),
    )
    await callback.answer()


@router.callback_query(F.data == "admin_stock")
async def cb_admin_stock(callback: CallbackQuery) -> None:
    if not await ensure_admin_callback(callback):
        return
    report = await get_admin_stock_report()
    await callback.message.edit_text(report, reply_markup=admin_menu_keyboard())
    await callback.answer()


@router.callback_query(F.data == "admin_stats")
async def cb_admin_stats(callback: CallbackQuery) -> None:
    if not await ensure_admin_callback(callback):
        return
    report = await get_sales_stats_report()
    await callback.message.edit_text(report, reply_markup=admin_menu_keyboard())
    await callback.answer()


@router.callback_query(F.data == "admin_upload_menu")
async def cb_admin_upload_menu(callback: CallbackQuery, state: FSMContext) -> None:
    if not await ensure_admin_callback(callback):
        return
    await state.clear()
    await callback.message.edit_text(
        "📥 <b>Загрузка токенов</b>\n\nВыберите номинал, для которого хотите загрузить токены:",
        reply_markup=admin_nominals_keyboard(),
    )
    await callback.answer()


@router.callback_query(F.data.startswith("admin_add_nom:"))
async def cb_admin_add_nom(callback: CallbackQuery, state: FSMContext) -> None:
    if not await ensure_admin_callback(callback):
        return

    nominal = callback.data.split(":", 1)[1]
    if nominal not in NOMINALS:
        await callback.answer("Неизвестный номинал", show_alert=True)
        return

    await state.set_state(AdminUploadStates.waiting_for_codes)
    await state.update_data(target_nominal=nominal)

    info = NOMINALS[nominal]
    await callback.message.edit_text(
        f"✍️ Отправьте токены для номинала <b>{info['label']}</b> (<code>{nominal}</code>).\n\n"
        f"Можно прислать:\n"
        f"• <b>.txt файл</b> (по одному токену на строку)\n"
        f"• или <b>текстовое сообщение</b> (каждый токен с новой строки)\n\n"
        f"Для отмены введите /admin"
    )
    await callback.answer()


@router.message(AdminUploadStates.waiting_for_codes)
async def process_admin_codes(message: Message, state: FSMContext, bot: Bot) -> None:
    user_id = message.from_user.id if message.from_user else None
    if not has_active_admin_session(user_id):
        await state.clear()
        await message.answer("Сессия админа истекла. Введите /admin заново.")
        return

    data = await state.get_data()
    nominal = data.get("target_nominal")
    if nominal not in NOMINALS:
        await state.clear()
        await message.answer("Сессия загрузки сброшена. Откройте /admin заново.")
        return

    raw_lines: list[str] = []

    if message.document:
        file_name = (message.document.file_name or "").lower()
        if not file_name.endswith(".txt"):
            await message.answer("Пожалуйста, отправьте файл в формате <b>.txt</b> или просто текст.")
            return
        file_info = await bot.get_file(message.document.file_id)
        file_bytes = await bot.download_file(file_info.file_path)
        content = file_bytes.read().decode("utf-8", errors="ignore")
        raw_lines = content.splitlines()
    elif message.text:
        raw_lines = message.text.splitlines()
    else:
        await message.answer("Отправьте <b>.txt файл</b> или текстовый список токенов (каждый с новой строки).")
        return

    added, skipped = await add_promocodes(nominal, raw_lines)
    await state.clear()

    info = NOMINALS[nominal]
    await message.answer(
        f"✅ Загрузка для номинала <b>{info['label']}</b> завершена:\n"
        f"• Добавлено новых токенов: <b>{added}</b>\n"
        f"• Пропущено (дубли или пустые строки): <b>{skipped}</b>",
        reply_markup=admin_menu_keyboard(),
    )


# ==================== ФОНОВАЯ ЗАДАЧА И ЗАПУСК ====================

async def reservation_cleaner_loop() -> None:
    while True:
        try:
            await release_expired_reservations()
        except Exception as exc:
            logging.exception("Ошибка при очистке просроченных броней: %s", exc)
        await asyncio.sleep(60)


async def main() -> None:
    if BOT_TOKEN == "ВСТАВЬ_СЮДА_ТОКЕН_ОТ_BOTFATHER":
        raise RuntimeError("Укажите BOT_TOKEN в config.py перед запуском бота.")

    await init_db()

    bot = Bot(
        token=BOT_TOKEN,
        default=DefaultBotProperties(parse_mode=ParseMode.HTML),
    )
    dp = Dispatcher()
    dp.include_router(router)

    cleaner_task = asyncio.create_task(reservation_cleaner_loop())
    try:
        await dp.start_polling(bot)
    finally:
        cleaner_task.cancel()
        await bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())