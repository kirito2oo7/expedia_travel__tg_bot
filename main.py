import asyncio
import html
import logging
import os
import re

import psycopg2
from psycopg2.extras import RealDictCursor
from dotenv import load_dotenv
from telegram import (
    BotCommand,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    KeyboardButton,
    ReplyKeyboardMarkup,
    ReplyKeyboardRemove,
    Update,
)
from telegram.constants import ParseMode
from telegram.error import TelegramError
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

load_dotenv()
logging.basicConfig(
    format="%(asctime)s %(name)s %(levelname)s %(message)s", level=logging.INFO
)
log = logging.getLogger("expedia_bot")

TOKEN = os.getenv("API_KOD3") or os.getenv("BOT_TOKEN", "")
ADMIN_IDS = {int(x) for x in os.getenv("ADMIN_IDS", "").replace(" ", "").split(",") if x}
DB_HOST = os.getenv("DB_HOST", "")
DB_PORT = int(os.getenv("DB_PORT", "5432"))
DB_NAME = os.getenv("DB_NAME", "")
DB_USER = os.getenv("DB_USER", "")
DB_PASSWORD = os.getenv("DB_PASSWORD", "")
DEFAULT_LIMIT = 50

# ----------------------------------------------------------------- texts
BTN = {
    "create": "➕ Ekspeditsiya yaratish",
    "open": "📂 Ekspeditsiyani ochish",
    "broadcast": "📢 Xabar yuborish",
    "stats": "📊 Statistika",
    "delete": "🗑 Ekspeditsiyani o'chirish",
    "toggle": "🔁 Qabulni yoqish/o'chirish",
}
ADMIN_TEXTS = set(BTN.values())
CANCEL = "❌ Bekor qilish"
SHARE_PHONE = "📱 Telefon raqamni yuborish"
STATUS_TXT = {"pending": "⏳ Kutilmoqda", "accepted": "✅ Qabul qilingan", "rejected": "❌ Rad etilgan"}
STATUS_ICON = {"pending": "⏳", "accepted": "✅", "rejected": "❌"}

HELP_TEXT = (
    "ℹ️ <b>Yordam</b>\n\n"
    "Bu bot ekspeditsiyalarga ro'yxatdan o'tkazadi. Har bir ekspeditsiyaga "
    "birinchi bo'lib to'liq ro'yxatdan o'tgan odamlar qabul qilinadi.\n\n"
    "<b>Kerakli ma'lumotlar:</b>\n"
    "1. Passportning old va orqa tomoni (2 ta rasm)\n"
    "2. 3×4 formatdagi elektron rasm (oq fonda, protokol uslubida)\n"
    "3. Ta'lim muassasasi, yo'nalishi va kursi (to'liq, qisqartirilmagan, lotin alifbosida)\n"
    "4. Telefon raqam\n\n"
    "/start — ro'yxatdan o'tishni boshlash\n"
    "/help — yordam"
)

# ----------------------------------------------------------------- database
SCHEMA = """
CREATE TABLE IF NOT EXISTS users(
    user_id BIGINT PRIMARY KEY,
    full_name TEXT,
    username TEXT,
    joined_at TIMESTAMP DEFAULT now()
);
CREATE TABLE IF NOT EXISTS expedias(
    id SERIAL PRIMARY KEY,
    name TEXT NOT NULL,
    max_participants INTEGER NOT NULL DEFAULT 50,
    is_open INTEGER NOT NULL DEFAULT 1,
    created_at TIMESTAMP DEFAULT now()
);
CREATE TABLE IF NOT EXISTS registrations(
    id SERIAL PRIMARY KEY,
    expedia_id INTEGER NOT NULL REFERENCES expedias(id) ON DELETE CASCADE,
    user_id BIGINT NOT NULL,
    full_name TEXT,
    username TEXT,
    front_id TEXT, front_kind TEXT,
    back_id TEXT, back_kind TEXT,
    photo_id TEXT, photo_kind TEXT,
    education TEXT,
    phone TEXT,
    created_at TIMESTAMP DEFAULT now(),
    UNIQUE(expedia_id, user_id)
);
ALTER TABLE registrations ADD COLUMN IF NOT EXISTS status TEXT NOT NULL DEFAULT 'pending';
"""


def db():
    return psycopg2.connect(
        host=DB_HOST, port=DB_PORT, dbname=DB_NAME,
        user=DB_USER, password=DB_PASSWORD,
        cursor_factory=RealDictCursor, connect_timeout=10,
    )


def init_db() -> None:
    con = db()
    try:
        with con, con.cursor() as cur:
            cur.execute(SCHEMA)
    finally:
        con.close()


def q_all(sql: str, args=()):
    con = db()
    try:
        with con, con.cursor() as cur:
            cur.execute(sql, args)
            return cur.fetchall() if cur.description else []
    finally:
        con.close()


def q_one(sql: str, args=()):
    rows = q_all(sql, args)
    return rows[0] if rows else None


def q_exec(sql: str, args=()):
    q_all(sql, args)


def save_user(u) -> None:
    q_exec(
        "INSERT INTO users(user_id, full_name, username) VALUES(%s,%s,%s) "
        "ON CONFLICT(user_id) DO UPDATE SET full_name=excluded.full_name, username=excluded.username",
        (u.id, u.full_name, u.username),
    )


def list_expedias(only_open: bool = False):
    where = "WHERE e.is_open=1" if only_open else ""
    return q_all(
        f"SELECT e.*, (SELECT COUNT(*) FROM registrations r WHERE r.expedia_id=e.id AND r.status<>'rejected') AS cnt "
        f"FROM expedias e {where} ORDER BY e.id DESC"
    )


def get_expedia(eid: int):
    return q_one(
        "SELECT e.*, (SELECT COUNT(*) FROM registrations r WHERE r.expedia_id=e.id AND r.status<>'rejected') AS cnt "
        "FROM expedias e WHERE e.id=%s",
        (eid,),
    )


def register(eid: int, user, d: dict):
    """Atomic registration. The expedia row is locked (FOR UPDATE) inside one
    transaction, so two people can never both take the last seat."""
    con = db()
    try:
        with con, con.cursor() as cur:
            cur.execute("SELECT * FROM expedias WHERE id=%s FOR UPDATE", (eid,))
            e = cur.fetchone()
            if not e:
                return "missing", 0
            if not e["is_open"]:
                return "closed", 0
            cur.execute(
                "SELECT 1 FROM registrations WHERE expedia_id=%s AND user_id=%s", (eid, user.id)
            )
            if cur.fetchone():
                return "duplicate", 0
            cur.execute("SELECT COUNT(*) AS c FROM registrations WHERE expedia_id=%s AND status<>'rejected'", (eid,))
            cnt = cur.fetchone()["c"]
            if cnt >= e["max_participants"]:
                cur.execute("UPDATE expedias SET is_open=0 WHERE id=%s", (eid,))
                return "full", cnt
            cur.execute(
                "INSERT INTO registrations(expedia_id,user_id,full_name,username,"
                "front_id,front_kind,back_id,back_kind,photo_id,photo_kind,education,phone) "
                "VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                (
                    eid, user.id, user.full_name, user.username,
                    d["front"][0], d["front"][1], d["back"][0], d["back"][1],
                    d["photo"][0], d["photo"][1], d["edu"], d["phone"],
                ),
            )
            if cnt + 1 >= e["max_participants"]:
                cur.execute("UPDATE expedias SET is_open=0 WHERE id=%s", (eid,))
            return "ok", cnt + 1
    finally:
        con.close()


def set_status(rid: int, new: str):
    """Accept (add) or reject (remove) a registration. Rejected people free their seat;
    re-adding is only possible while the expedia still has a free seat."""
    con = db()
    try:
        with con, con.cursor() as cur:
            cur.execute("SELECT expedia_id FROM registrations WHERE id=%s", (rid,))
            row = cur.fetchone()
            if not row:
                return "missing", None
            cur.execute("SELECT * FROM expedias WHERE id=%s FOR UPDATE", (row["expedia_id"],))
            e = cur.fetchone()
            cur.execute("SELECT * FROM registrations WHERE id=%s", (rid,))
            r = cur.fetchone()
            if r["status"] == new:
                return "same", r
            if r["status"] == "rejected":
                cur.execute(
                    "SELECT COUNT(*) AS c FROM registrations WHERE expedia_id=%s AND status<>'rejected'",
                    (e["id"],),
                )
                cnt = cur.fetchone()["c"]
                if cnt >= e["max_participants"]:
                    return "full", r
                if cnt + 1 >= e["max_participants"]:
                    cur.execute("UPDATE expedias SET is_open=0 WHERE id=%s", (e["id"],))
            cur.execute("UPDATE registrations SET status=%s WHERE id=%s", (new, rid))
            r["status"] = new
            return "ok", r
    finally:
        con.close()


# ----------------------------------------------------------------- helpers
def is_admin(uid: int) -> bool:
    return uid in ADMIN_IDS


def esc(s) -> str:
    return html.escape(str(s or ""))


def admin_kb() -> ReplyKeyboardMarkup:
    b = BTN
    return ReplyKeyboardMarkup(
        [
            [b["create"], b["open"]],
            [b["broadcast"], b["stats"]],
            [b["delete"], b["toggle"]],
        ],
        resize_keyboard=True,
    )


def main_kb(uid: int):
    return admin_kb() if is_admin(uid) else ReplyKeyboardRemove()


def cancel_kb(extra=None) -> ReplyKeyboardMarkup:
    rows = [[extra]] if extra else []
    rows.append([KeyboardButton(CANCEL)])
    return ReplyKeyboardMarkup(rows, resize_keyboard=True)


def get_image(msg):
    if msg.photo:
        return msg.photo[-1].file_id, "photo"
    if msg.document and (msg.document.mime_type or "").startswith("image/"):
        return msg.document.file_id, "document"
    return None


def normalize_phone(raw: str):
    s = raw.strip()
    digits = re.sub(r"\D", "", s)
    if not re.fullmatch(r"[+\d\s\-()]+", s) or not 9 <= len(digits) <= 15:
        return None
    if len(digits) == 9:  # 901234567 -> +998901234567
        digits = "998" + digits
    return "+" + digits


def exp_markup(prefix: str, only_open: bool = False):
    rows = []
    for e in list_expedias(only_open):
        mark = "🟢" if e["is_open"] else "🔴"
        rows.append(
            [
                InlineKeyboardButton(
                    f"{mark} {e['name']} ({e['cnt']}/{e['max_participants']})",
                    callback_data=f"{prefix}:{e['id']}",
                )
            ]
        )
    return InlineKeyboardMarkup(rows) if rows else None


def info_text(r, number=None) -> str:
    head = f"👤 <b>{esc(r['full_name'])}</b>"
    if r["username"]:
        head += f" (@{esc(r['username'])})"
    if number:
        head = f"#{number} " + head
    return (
        f"{head}\n"
        f"🆔 Telegram ID: <code>{r['user_id']}</code>\n"
        f"📌 Holat: {STATUS_TXT[r['status']]}\n"
        f"🎓 {esc(r['education'])}\n"
        f"📞 Telefon (nusxalash uchun bosing): <code>{esc(r['phone'])}</code>"
    )


def review_markup(r) -> InlineKeyboardMarkup:
    rid = r["id"]
    if r["status"] == "pending":
        row = [
            InlineKeyboardButton("✅ Qabul qilish", callback_data=f"adec:{rid}:a"),
            InlineKeyboardButton("❌ Rad etish", callback_data=f"adec:{rid}:r"),
        ]
    elif r["status"] == "accepted":
        row = [InlineKeyboardButton("❌ Ro'yxatdan chiqarish", callback_data=f"adec:{rid}:r")]
    else:
        row = [InlineKeyboardButton("➕ Qayta qo'shish", callback_data=f"adec:{rid}:a")]
    return InlineKeyboardMarkup([row])


async def send_file(bot, chat_id, fid, kind, caption):
    if kind == "photo":
        await bot.send_photo(chat_id, fid, caption=caption)
    else:
        await bot.send_document(chat_id, fid, caption=caption)


async def send_registration(bot, chat_id, r, number=None):
    await send_file(bot, chat_id, r["front_id"], r["front_kind"], "🪪 Passport — old tomoni")
    await send_file(bot, chat_id, r["back_id"], r["back_kind"], "🪪 Passport — orqa tomoni")
    await send_file(bot, chat_id, r["photo_id"], r["photo_kind"], "🖼 3×4 rasm")
    await bot.send_message(
        chat_id, info_text(r, number), parse_mode=ParseMode.HTML, reply_markup=review_markup(r)
    )


# ----------------------------------------------------------------- user commands
async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    u = update.effective_user
    save_user(u)
    context.user_data.clear()
    await update.message.reply_text(
        f"Assalomu alaykum, {esc(u.first_name)}! 👋\n"
        "Ekspeditsiyaga ro'yxatdan o'tish botiga xush kelibsiz.",
        parse_mode=ParseMode.HTML,
        reply_markup=main_kb(u.id),
    )
    kb = exp_markup("reg", only_open=True)
    if kb:
        await update.message.reply_text(
            "Ro'yxatdan o'tish uchun ekspeditsiyani tanlang:", reply_markup=kb
        )
    else:
        await update.message.reply_text(
            "Hozircha ochiq ekspeditsiya yo'q. Keyinroq qayta urinib ko'ring."
        )


async def help_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(HELP_TEXT, parse_mode=ParseMode.HTML)


# ----------------------------------------------------------------- registration flow
ASK = {
    "front": "1/5 🪪 Passportingizning <b>old tomoni</b> rasmini yuboring.",
    "back": "2/5 🪪 Passportingizning <b>orqa tomoni</b> rasmini yuboring.",
    "photo": (
        "3/5 🖼 <b>3×4</b> formatdagi elektron rasmingizni yuboring "
        "(oq fonda, protokol uslubida)."
    ),
    "edu": (
        "4/5 🎓 Ta'lim muassasangiz, yo'nalishingiz va kursingizni yozing "
        "(to'liq, qisqartirilmagan, <b>lotin alifbosida</b>).\n\n"
        "Masalan: <i>Toshkent davlat iqtisodiyot universiteti, Iqtisodiyot yo'nalishi, 2-kurs</i>"
    ),
    "phone": (
        "5/5 📞 Telefon raqamingizni yuboring: pastdagi tugmani bosing "
        "yoki raqamni yozing (masalan, +998901234567)."
    ),
}


async def reg_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    eid = int(q.data.split(":")[1])
    e = get_expedia(eid)
    if not e or not e["is_open"] or e["cnt"] >= e["max_participants"]:
        await q.edit_message_text("😔 Bu ekspeditsiyaga qabul yopilgan.")
        return
    prev = q_one(
        "SELECT status FROM registrations WHERE expedia_id=%s AND user_id=%s", (eid, q.from_user.id)
    )
    if prev:
        await q.edit_message_text(
            "❌ Arizangiz rad etilgan."
            if prev["status"] == "rejected"
            else "✅ Siz bu ekspeditsiyaga allaqachon ro'yxatdan o'tgansiz."
        )
        return
    context.user_data.clear()
    context.user_data.update({"flow": "front", "exp_id": eid, "data": {}})
    await q.edit_message_text(f"📌 Ekspeditsiya: <b>{esc(e['name'])}</b>", parse_mode=ParseMode.HTML)
    await context.bot.send_message(
        q.message.chat_id, ASK["front"], parse_mode=ParseMode.HTML, reply_markup=cancel_kb()
    )


async def reg_step(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.message
    step = context.user_data["flow"]
    data = context.user_data["data"]

    if step in ("front", "back", "photo"):
        img = get_image(msg)
        if not img:
            await msg.reply_text("❗ Iltimos, rasm yuboring (foto yoki rasm fayli).")
            return
        data[step] = img
        nxt = {"front": "back", "back": "photo", "photo": "edu"}[step]
        context.user_data["flow"] = nxt
        await msg.reply_text(ASK[nxt], parse_mode=ParseMode.HTML)

    elif step == "edu":
        text = (msg.text or "").strip()
        if len(text) < 10:
            await msg.reply_text("❗ Iltimos, to'liq yozing: muassasa, yo'nalish va kurs.")
            return
        if re.search(r"[\u0400-\u04FF]", text):
            await msg.reply_text("❗ Iltimos, faqat <b>lotin alifbosida</b> yozing.", parse_mode=ParseMode.HTML)
            return
        data["edu"] = text
        context.user_data["flow"] = "phone"
        await msg.reply_text(
            ASK["phone"],
            parse_mode=ParseMode.HTML,
            reply_markup=cancel_kb(KeyboardButton(SHARE_PHONE, request_contact=True)),
        )

    elif step == "phone":
        raw = msg.contact.phone_number if msg.contact else (msg.text or "")
        phone = normalize_phone(raw)
        if not phone:
            await msg.reply_text("❗ Telefon raqam noto'g'ri. Masalan: +998901234567")
            return
        data["phone"] = phone
        context.user_data["flow"] = "confirm"
        await msg.reply_text("Ma'lumotlaringiz qabul qilindi.", reply_markup=cancel_kb())
        await msg.reply_text(
            "📋 <b>Ma'lumotlarni tekshiring:</b>\n\n"
            f"🎓 {esc(data['edu'])}\n"
            f"📞 <code>{esc(phone)}</code>\n"
            "🪪 Passport (2 ta) va 🖼 3×4 rasm yuborildi.\n\n"
            "Hammasi to'g'rimi?",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup(
                [
                    [InlineKeyboardButton("✅ Tasdiqlash", callback_data="reg_ok")],
                    [InlineKeyboardButton("✏️ Qaytadan to'ldirish", callback_data="reg_redo")],
                ]
            ),
        )

    elif step == "confirm":
        await msg.reply_text("Iltimos, yuqoridagi tugmalardan birini tanlang.")


async def reg_confirm(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    ud = context.user_data
    if ud.get("flow") != "confirm":
        await q.edit_message_text("Sessiya tugagan. /start ni bosing.")
        return
    user = q.from_user

    if q.data == "reg_redo":
        ud["flow"], ud["data"] = "front", {}
        await q.edit_message_text("Qaytadan boshlaymiz.")
        await context.bot.send_message(
            q.message.chat_id, ASK["front"], parse_mode=ParseMode.HTML, reply_markup=cancel_kb()
        )
        return

    eid, data = ud["exp_id"], ud["data"]
    status, number = register(eid, user, data)
    ud.clear()
    kb = main_kb(user.id)

    if status == "ok":
        await q.edit_message_text(
            f"🎉 Tabriklaymiz! Siz ro'yxatdan o'tdingiz. Tartib raqamingiz: <b>{number}</b>",
            parse_mode=ParseMode.HTML,
        )
        await context.bot.send_message(q.message.chat_id, "Rahmat!", reply_markup=kb)
        r = q_one("SELECT * FROM registrations WHERE expedia_id=%s AND user_id=%s", (eid, user.id))
        e = get_expedia(eid)
        for aid in ADMIN_IDS:
            try:
                await context.bot.send_message(
                    aid,
                    f"🆕 <b>{esc(e['name'])}</b> — yangi ro'yxat ({e['cnt']}/{e['max_participants']})",
                    parse_mode=ParseMode.HTML,
                )
                await send_registration(context.bot, aid, r, number)
            except TelegramError as ex:
                log.warning("Admin %s ga yuborib bo'lmadi: %s", aid, ex)
    else:
        texts = {
            "full": "😔 Afsuski, joylar tugadi. Ekspeditsiyaga qabul yopildi.",
            "closed": "😔 Bu ekspeditsiyaga qabul yopilgan.",
            "duplicate": "✅ Siz allaqachon ro'yxatdan o'tgansiz.",
            "missing": "❗ Bu ekspeditsiya topilmadi.",
        }
        await q.edit_message_text(texts[status])
        await context.bot.send_message(q.message.chat_id, "/start — bosh menyu", reply_markup=kb)


# ----------------------------------------------------------------- admin actions
async def admin_action(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg, text = update.message, update.message.text
    ud = context.user_data

    if text == BTN["create"]:
        ud["flow"] = "adm_name"
        await msg.reply_text("Ekspeditsiya nomini yozing:", reply_markup=cancel_kb())

    elif text == BTN["broadcast"]:
        ud["flow"] = "adm_broadcast"
        await msg.reply_text(
            "Barcha foydalanuvchilarga yuboriladigan xabarni yozing:", reply_markup=cancel_kb()
        )

    elif text == BTN["stats"]:
        users = q_one("SELECT COUNT(*) c FROM users")["c"]
        regs = q_one("SELECT COUNT(*) c FROM registrations WHERE status<>'rejected'")["c"]
        lines = [
            "📊 <b>Statistika</b>\n",
            f"👥 Bot foydalanuvchilari: <b>{users}</b>",
            f"📝 Jami ro'yxatdan o'tganlar: <b>{regs}</b>",
            f"🧭 Ekspeditsiyalar: <b>{len(list_expedias())}</b>\n",
        ]
        for e in list_expedias():
            mark = "🟢" if e["is_open"] else "🔴"
            lines.append(f"{mark} {esc(e['name'])}: {e['cnt']}/{e['max_participants']}")
        await msg.reply_text("\n".join(lines), parse_mode=ParseMode.HTML)

    elif text in (BTN["open"], BTN["delete"], BTN["toggle"]):
        prefix = {BTN["open"]: "aopen", BTN["delete"]: "adel", BTN["toggle"]: "atog"}[text]
        kb = exp_markup(prefix)
        if not kb:
            await msg.reply_text("Hozircha ekspeditsiya yo'q.")
            return
        title = {
            "aopen": "Qaysi ekspeditsiyani ochamiz?",
            "adel": "Qaysi ekspeditsiyani o'chiramiz?",
            "atog": "Qaysi ekspeditsiya qabulini o'zgartiramiz?",
        }[prefix]
        await msg.reply_text(title, reply_markup=kb)


async def admin_flow(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg, ud = update.message, context.user_data
    flow = ud["flow"]
    text = (msg.text or "").strip()

    if flow == "adm_name":
        if not text:
            await msg.reply_text("Nomni matn bilan yozing.")
            return
        ud["new_name"] = text
        ud["flow"] = "adm_limit"
        await msg.reply_text(
            f"Maksimal ishtirokchilar soni? (standart: {DEFAULT_LIMIT})",
            reply_markup=cancel_kb(KeyboardButton(str(DEFAULT_LIMIT))),
        )

    elif flow == "adm_limit":
        if not text.isdigit() or not 1 <= int(text) <= 10000:
            await msg.reply_text("Iltimos, son kiriting.")
            return
        q_exec("INSERT INTO expedias(name, max_participants) VALUES(%s,%s)", (ud["new_name"], int(text)))
        await msg.reply_text(
            f"✅ Ekspeditsiya yaratildi: <b>{esc(ud['new_name'])}</b> (0/{text})",
            parse_mode=ParseMode.HTML,
            reply_markup=admin_kb(),
        )
        ud.clear()

    elif flow == "adm_broadcast":
        if not text:
            await msg.reply_text("Xabarni matn bilan yozing.")
            return
        ud.clear()
        users = q_all("SELECT user_id FROM users")
        await msg.reply_text(f"Yuborilmoqda... ({len(users)} ta)", reply_markup=admin_kb())
        ok = fail = 0
        for u in users:
            try:
                await context.bot.send_message(u["user_id"], text)
                ok += 1
            except TelegramError:
                fail += 1
            await asyncio.sleep(0.05)
        await msg.reply_text(f"📢 Yuborildi: {ok}\n❌ Yetib bormadi: {fail}")


async def admin_callbacks(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if not is_admin(q.from_user.id):
        return
    action, _, arg = q.data.partition(":")
    arg = int(arg) if arg.isdigit() else 0
    chat = q.message.chat_id

    if action == "aopen":
        e = get_expedia(arg)
        if not e:
            await q.edit_message_text("Ekspeditsiya topilmadi.")
            return
        regs = q_all("SELECT id, full_name, status FROM registrations WHERE expedia_id=%s ORDER BY id", (arg,))
        rows = [
            [InlineKeyboardButton(f"{STATUS_ICON[r['status']]} {i}. {r['full_name']}", callback_data=f"auser:{r['id']}")]
            for i, r in enumerate(regs, 1)
        ]
        if regs:
            rows.append([InlineKeyboardButton("📦 Barchasining ma'lumotini yuborish", callback_data=f"aall:{arg}")])
        state = "🟢 qabul ochiq" if e["is_open"] else "🔴 qabul yopiq"
        await q.edit_message_text(
            f"📂 <b>{esc(e['name'])}</b> — {e['cnt']}/{e['max_participants']} ({state})"
            + ("" if regs else "\n\nHali hech kim ro'yxatdan o'tmagan."),
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup(rows) if rows else None,
        )

    elif action == "auser":
        r = q_one("SELECT * FROM registrations WHERE id=%s", (arg,))
        if r:
            number = q_one(
                "SELECT COUNT(*) c FROM registrations WHERE expedia_id=%s AND id<=%s",
                (r["expedia_id"], r["id"]),
            )["c"]
            await send_registration(context.bot, chat, r, number)

    elif action == "aall":
        regs = q_all("SELECT * FROM registrations WHERE expedia_id=%s ORDER BY id", (arg,))
        await context.bot.send_message(chat, f"📦 {len(regs)} ta ishtirokchi ma'lumoti yuborilmoqda...")
        for i, r in enumerate(regs, 1):
            await send_registration(context.bot, chat, r, i)
            await asyncio.sleep(0.3)
        await context.bot.send_message(chat, "✅ Tayyor.")

    elif action == "adel":
        e = get_expedia(arg)
        if not e:
            await q.edit_message_text("Ekspeditsiya topilmadi.")
            return
        await q.edit_message_text(
            f"⚠️ <b>{esc(e['name'])}</b> o'chirilsinmi?\n"
            f"Unga ro'yxatdan o'tgan {e['cnt']} kishining barcha ma'lumotlari ham butunlay o'chadi.",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup(
                [
                    [InlineKeyboardButton("🗑 Ha, o'chirish", callback_data=f"adelok:{arg}")],
                    [InlineKeyboardButton("↩️ Yo'q, ortga", callback_data="acancel")],
                ]
            ),
        )

    elif action == "adelok":
        q_exec("DELETE FROM expedias WHERE id=%s", (arg,))
        await q.edit_message_text("🗑 Ekspeditsiya va uning ma'lumotlari o'chirildi.")

    elif action == "atog":
        e = get_expedia(arg)
        if not e:
            await q.edit_message_text("Ekspeditsiya topilmadi.")
            return
        if e["is_open"]:
            q_exec("UPDATE expedias SET is_open=0 WHERE id=%s", (arg,))
            await q.edit_message_text(f"🔴 «{e['name']}» uchun qabul yopildi.")
        elif e["cnt"] >= e["max_participants"]:
            await q.edit_message_text(
                f"❗ «{e['name']}» to'lgan ({e['cnt']}/{e['max_participants']}), qayta ochib bo'lmaydi."
            )
        else:
            q_exec("UPDATE expedias SET is_open=1 WHERE id=%s", (arg,))
            await q.edit_message_text(f"🟢 «{e['name']}» uchun qabul ochildi.")

    elif action == "acancel":
        await q.edit_message_text("Bekor qilindi.")


async def decide(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not is_admin(q.from_user.id):
        await q.answer()
        return
    _, rid, act = q.data.split(":")
    new = "accepted" if act == "a" else "rejected"
    status, r = set_status(int(rid), new)

    if status == "missing":
        await q.answer("Ariza topilmadi (ekspeditsiya o'chirilgan bo'lishi mumkin).", show_alert=True)
        return
    if status == "full":
        await q.answer("Ekspeditsiya to'lgan, qayta qo'shib bo'lmaydi.", show_alert=True)
        return

    number = q_one(
        "SELECT COUNT(*) c FROM registrations WHERE expedia_id=%s AND id<=%s",
        (r["expedia_id"], r["id"]),
    )["c"]
    try:
        await q.edit_message_text(
            info_text(r, number), parse_mode=ParseMode.HTML, reply_markup=review_markup(r)
        )
    except TelegramError:
        pass
    if status == "same":
        await q.answer("Holat allaqachon shunday.")
        return

    await q.answer("✅ Qabul qilindi" if new == "accepted" else "❌ Rad etildi")
    e = get_expedia(r["expedia_id"])
    name = esc(e["name"]) if e else ""
    text = (
        f"🎉 Arizangiz qabul qilindi! Ekspeditsiya: <b>{name}</b>"
        if new == "accepted"
        else f"😔 Afsuski, arizangiz rad etildi. Ekspeditsiya: <b>{name}</b>"
    )
    try:
        await context.bot.send_message(r["user_id"], text, parse_mode=ParseMode.HTML)
    except TelegramError as ex:
        log.warning("Foydalanuvchiga xabar yuborib bo'lmadi: %s", ex)


# ----------------------------------------------------------------- router
async def on_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.message
    uid = msg.from_user.id
    text = msg.text
    save_user(msg.from_user)

    if text == CANCEL:
        context.user_data.clear()
        await msg.reply_text("Bekor qilindi. /start — bosh menyu", reply_markup=main_kb(uid))
        return

    if is_admin(uid) and text in ADMIN_TEXTS:
        context.user_data.clear()
        await admin_action(update, context)
        return

    flow = context.user_data.get("flow")
    if not flow:
        await msg.reply_text("Boshlash uchun /start ni bosing.")
    elif flow.startswith("adm_") and is_admin(uid):
        await admin_flow(update, context)
    else:
        await reg_step(update, context)


async def post_init(app: Application):
    await app.bot.set_my_commands(
        [BotCommand("start", "Ro'yxatdan o'tishni boshlash"), BotCommand("help", "Yordam")]
    )


def main():
    if not TOKEN:
        raise SystemExit("API_KOD3 (bot token) topilmadi. .env faylini tekshiring.")
    init_db()
    app = Application.builder().token(TOKEN).post_init(post_init).build()
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("help", help_cmd))
    app.add_handler(CallbackQueryHandler(reg_start, pattern=r"^reg:\d+$"))
    app.add_handler(CallbackQueryHandler(decide, pattern=r"^adec:\d+:[ar]$"))
    app.add_handler(CallbackQueryHandler(reg_confirm, pattern=r"^reg_(ok|redo)$"))
    app.add_handler(
        CallbackQueryHandler(admin_callbacks, pattern=r"^(aopen|auser|aall|adel|adelok|atog|acancel)(:\d+)?$")
    )
    app.add_handler(
        MessageHandler(
            (filters.TEXT | filters.PHOTO | filters.Document.IMAGE | filters.CONTACT)
            & ~filters.COMMAND
            & filters.ChatType.PRIVATE,
            on_message,
        )
    )
    log.info("Bot ishga tushdi")
    app.run_polling()


if __name__ == "__main__":
    main()
