#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Telegram-мультизадачник — версия «всё в одном файле».

Как запустить:
  1) Установить зависимости:  pip install "python-telegram-bot[job-queue]" python-dotenv
  2) Задать токен бота в переменной окружения BOT_TOKEN (или в файле .env)
  3) Запустить:  python main.py

Всё хранится в одном файле базы tasks.db рядом с ботом.
"""
import logging
import os
import sqlite3
import threading
from calendar import monthrange
from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo, available_timezones

# .env необязателен — если библиотека есть, подхватим файл .env
try:
    from dotenv import load_dotenv
    load_dotenv()
except Exception:
    pass

from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    ConversationHandler,
    MessageHandler,
    filters,
)

# ===========================================================================
# КОНФИГУРАЦИЯ
# ===========================================================================
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
DB_PATH = os.getenv("DB_PATH", "tasks.db").strip()
DEFAULT_TZ = os.getenv("TZ", "Europe/Chisinau").strip()
DEFAULT_MORNING = os.getenv("MORNING_TIME", "08:00").strip()
DEFAULT_EVENING = os.getenv("EVENING_TIME", "21:00").strip()

logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s", level=logging.INFO
)
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("taskbot")

FREQ_LABELS = {
    "daily": "ежедневно",
    "monthly": "ежемесячно",
    "quarterly": "ежеквартально",
    "yearly": "ежегодно",
}

# ===========================================================================
# БАЗА ДАННЫХ (SQLite)
# ===========================================================================
_conn: sqlite3.Connection | None = None
_lock = threading.Lock()

SCHEMA = """
CREATE TABLE IF NOT EXISTS tasks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    title TEXT NOT NULL, description TEXT, created_at TEXT NOT NULL,
    deadline TEXT, closed_at TEXT, status TEXT NOT NULL DEFAULT 'open',
    result TEXT, recurring_id INTEGER, priority INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS recurring (
    id INTEGER PRIMARY KEY AUTOINCREMENT, title TEXT NOT NULL, description TEXT,
    frequency TEXT NOT NULL, day_of_month INTEGER NOT NULL DEFAULT 1,
    month INTEGER NOT NULL DEFAULT 1, active INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS plan (
    id INTEGER PRIMARY KEY AUTOINCREMENT, plan_date TEXT NOT NULL,
    task_id INTEGER NOT NULL, UNIQUE(plan_date, task_id));
CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT);
"""


def db_init(path):
    global _conn
    # Создаём папку для базы, если её нет (например /app/data на хостинге).
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent, exist_ok=True)
    _conn = sqlite3.connect(path, check_same_thread=False)
    _conn.row_factory = sqlite3.Row
    with _lock:
        _conn.executescript(SCHEMA)
        _conn.commit()


def _now():
    return datetime.now().isoformat(timespec="seconds")


def add_task(title, description=None, deadline=None, recurring_id=None, priority=0):
    if isinstance(deadline, datetime):
        deadline = deadline.isoformat(timespec="minutes")
    with _lock:
        cur = _conn.execute(
            "INSERT INTO tasks (title,description,created_at,deadline,recurring_id,priority)"
            " VALUES (?,?,?,?,?,?)",
            (title, description, _now(), deadline, recurring_id, priority),
        )
        _conn.commit()
        return cur.lastrowid


def get_task(tid):
    with _lock:
        r = _conn.execute("SELECT * FROM tasks WHERE id=?", (tid,)).fetchone()
    return dict(r) if r else None


def get_open_tasks():
    with _lock:
        rows = _conn.execute(
            "SELECT * FROM tasks WHERE status='open' "
            "ORDER BY (deadline IS NULL), deadline, priority DESC, created_at"
        ).fetchall()
    return [dict(r) for r in rows]


def get_tasks_closed_on(day):
    with _lock:
        rows = _conn.execute(
            "SELECT * FROM tasks WHERE status='done' AND closed_at LIKE ? ORDER BY closed_at",
            (day.isoformat() + "%",),
        ).fetchall()
    return [dict(r) for r in rows]


def close_task(tid, result):
    with _lock:
        _conn.execute(
            "UPDATE tasks SET status='done', closed_at=?, result=? WHERE id=?",
            (_now(), result, tid),
        )
        _conn.commit()


def reopen_task(tid):
    with _lock:
        _conn.execute(
            "UPDATE tasks SET status='open', closed_at=NULL, result=NULL WHERE id=?", (tid,)
        )
        _conn.commit()


def delete_task(tid):
    with _lock:
        _conn.execute("DELETE FROM tasks WHERE id=?", (tid,))
        _conn.execute("DELETE FROM plan WHERE task_id=?", (tid,))
        _conn.commit()


_ALLOWED = {"title", "description", "deadline", "priority"}


def update_task_field(tid, field, value):
    if field not in _ALLOWED:
        raise ValueError(field)
    if field == "deadline" and isinstance(value, datetime):
        value = value.isoformat(timespec="minutes")
    with _lock:
        _conn.execute(f"UPDATE tasks SET {field}=? WHERE id=?", (value, tid))
        _conn.commit()


def get_plan_task_ids(day):
    with _lock:
        rows = _conn.execute(
            "SELECT task_id FROM plan WHERE plan_date=?", (day.isoformat(),)
        ).fetchall()
    return [r["task_id"] for r in rows]


def get_plan_tasks(day):
    with _lock:
        rows = _conn.execute(
            "SELECT t.* FROM tasks t JOIN plan p ON p.task_id=t.id WHERE p.plan_date=? "
            "ORDER BY t.status, t.priority DESC, t.created_at",
            (day.isoformat(),),
        ).fetchall()
    return [dict(r) for r in rows]


def add_to_plan(day, tid):
    with _lock:
        _conn.execute(
            "INSERT OR IGNORE INTO plan (plan_date, task_id) VALUES (?,?)",
            (day.isoformat(), tid),
        )
        _conn.commit()


def remove_from_plan(day, tid):
    with _lock:
        _conn.execute(
            "DELETE FROM plan WHERE plan_date=? AND task_id=?", (day.isoformat(), tid)
        )
        _conn.commit()


def add_recurring(title, frequency, description=None, day_of_month=1, month=1):
    with _lock:
        cur = _conn.execute(
            "INSERT INTO recurring (title,description,frequency,day_of_month,month,created_at)"
            " VALUES (?,?,?,?,?,?)",
            (title, description, frequency, day_of_month, month, _now()),
        )
        _conn.commit()
        return cur.lastrowid


def list_recurring(active_only=False):
    q = "SELECT * FROM recurring"
    if active_only:
        q += " WHERE active=1"
    q += " ORDER BY frequency, id"
    with _lock:
        rows = _conn.execute(q).fetchall()
    return [dict(r) for r in rows]


def delete_recurring(rid):
    with _lock:
        _conn.execute("DELETE FROM recurring WHERE id=?", (rid,))
        _conn.commit()


def toggle_recurring(rid):
    with _lock:
        _conn.execute("UPDATE recurring SET active=1-active WHERE id=?", (rid,))
        _conn.commit()


def _is_due(rec, today):
    f = rec["frequency"]
    if f == "daily":
        return True
    dom = min(rec["day_of_month"], monthrange(today.year, today.month)[1])
    if f == "monthly":
        return today.day == dom
    if f == "quarterly":
        return today.month in (1, 4, 7, 10) and today.day == dom
    if f == "yearly":
        return today.month == rec["month"] and today.day == dom
    return False


def _period_deadline(f, today):
    if f == "daily":
        d = today
    elif f == "monthly":
        d = date(today.year, today.month, monthrange(today.year, today.month)[1])
    elif f == "quarterly":
        qm = ((today.month - 1) // 3) * 3 + 3
        d = date(today.year, qm, monthrange(today.year, qm)[1])
    else:
        d = date(today.year, 12, 31)
    return datetime(d.year, d.month, d.day, 23, 59)


def _created_today(rid, today):
    with _lock:
        r = _conn.execute(
            "SELECT 1 FROM tasks WHERE recurring_id=? AND created_at LIKE ? LIMIT 1",
            (rid, today.isoformat() + "%"),
        ).fetchone()
    return r is not None


def materialize_recurring(today=None):
    today = today or date.today()
    created = 0
    for rec in list_recurring(active_only=True):
        if _is_due(rec, today) and not _created_today(rec["id"], today):
            add_task(rec["title"], rec["description"],
                     _period_deadline(rec["frequency"], today), recurring_id=rec["id"])
            created += 1
    return created


def get_setting(key, default=None):
    with _lock:
        r = _conn.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
    return r["value"] if r else default


def set_setting(key, value):
    with _lock:
        _conn.execute(
            "INSERT INTO settings (key,value) VALUES (?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, str(value)),
        )
        _conn.commit()


# ===========================================================================
# УТИЛИТЫ (даты)
# ===========================================================================
SKIP_WORDS = {"-", "skip", "пропустить", "нет", "без", "без дедлайна", "n", "no"}
_DATE_FORMATS = ("%Y-%m-%d", "%d.%m.%Y", "%d.%m.%y", "%d.%m", "%d/%m/%Y", "%d/%m")


def parse_deadline(text):
    t = (text or "").strip().lower()
    if t in SKIP_WORDS:
        return None
    today = date.today()
    if t in ("сегодня", "today"):
        d = today
    elif t in ("завтра", "tomorrow"):
        d = today + timedelta(days=1)
    elif t in ("послезавтра",):
        d = today + timedelta(days=2)
    elif t.startswith("+") and t[1:].strip().isdigit():
        d = today + timedelta(days=int(t[1:].strip()))
    else:
        d = None
        for fmt in _DATE_FORMATS:
            try:
                p = datetime.strptime(t, fmt)
            except ValueError:
                continue
            if fmt in ("%d.%m", "%d/%m"):
                p = p.replace(year=today.year)
            d = p.date()
            break
        if d is None:
            raise ValueError("bad date")
    return datetime(d.year, d.month, d.day, 23, 59)


def fmt_deadline(iso):
    if not iso:
        return "—"
    try:
        return datetime.fromisoformat(iso).strftime("%d.%m.%Y")
    except ValueError:
        return iso


def fmt_dt(iso):
    if not iso:
        return "—"
    try:
        return datetime.fromisoformat(iso).strftime("%d.%m.%Y %H:%M")
    except ValueError:
        return iso


def is_overdue(iso):
    if not iso:
        return False
    try:
        return datetime.fromisoformat(iso) < datetime.now()
    except ValueError:
        return False


def short(text, limit=30):
    text = (text or "").replace("\n", " ").strip()
    return text if len(text) <= limit else text[: limit - 1] + "…"


# ===========================================================================
# СОСТОЯНИЯ ДИАЛОГОВ
# ===========================================================================
ADD_TITLE, ADD_DESC, ADD_DEADLINE = range(3)
CLOSE_RESULT = 10
EDIT_CHOOSE, EDIT_VALUE = 20, 21
REC_TITLE, REC_FREQ = 30, 31
SET_TIME = 40


# ===========================================================================
# ОБЩИЕ КОМАНДЫ
# ===========================================================================
HELP_TEXT = (
    "🤖 <b>Мультизадачник</b>\n\n"
    "<b>Задачи</b>\n/add — новая задача\n/tasks — открытые задачи\n\n"
    "<b>Планирование</b>\n/plan — план на день\n/review — итоги дня\n/stats — статистика\n\n"
    "<b>Регулярные</b>\n/recurring — ежедн./месяч./кварт./годовые\n\n"
    "<b>Настройки</b>\n/settings — время утра/вечера\n/tz Europe/Moscow — часовой пояс\n"
    "/help — справка\n\nПрервать ввод — /cancel.\n\n"
    "💡 Дедлайн: 15.07.2025, 15.07, «завтра», «+3» или «-» (без дедлайна)."
)


def main_menu():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("➕ Задача", callback_data="menu:add"),
         InlineKeyboardButton("📋 Открытые", callback_data="menu:tasks")],
        [InlineKeyboardButton("🌅 План дня", callback_data="menu:plan"),
         InlineKeyboardButton("🌙 Итоги дня", callback_data="menu:review")],
        [InlineKeyboardButton("🔁 Регулярные", callback_data="menu:recurring"),
         InlineKeyboardButton("⚙️ Настройки", callback_data="menu:settings")],
    ])


async def start(update, context):
    set_setting("owner_chat_id", update.effective_chat.id)
    await update.message.reply_text("Привет! Я твой мультизадачник.\n\n" + HELP_TEXT,
                                    parse_mode="HTML", reply_markup=main_menu())


async def help_cmd(update, context):
    await update.message.reply_text(HELP_TEXT, parse_mode="HTML", reply_markup=main_menu())


async def cancel(update, context):
    context.user_data.clear()
    if update.message:
        await update.message.reply_text("Отменено.", reply_markup=main_menu())
    return ConversationHandler.END


async def menu_router(update, context):
    q = update.callback_query
    await q.answer()
    action = q.data.split(":", 1)[1]
    hints = {
        "add": "Отправь /add, чтобы добавить задачу.",
        "tasks": "Открой список: /tasks.",
        "plan": "Планирование: /plan.",
        "review": "Итоги дня: /review.",
        "recurring": "Регулярные задачи: /recurring.",
        "settings": "Настройки: /settings.",
    }
    await q.message.reply_text(hints.get(action, "Неизвестно."))


# ===========================================================================
# ЗАДАЧИ
# ===========================================================================
async def add_start(update, context):
    context.user_data["add_ctx"] = "standalone"
    await update.message.reply_text("📝 Название задачи? (или /cancel)")
    return ADD_TITLE


async def add_start_from_plan(update, context):
    q = update.callback_query
    await q.answer()
    context.user_data["add_ctx"] = "plan"
    await q.message.reply_text("📝 Название новой задачи на сегодня? (или /cancel)")
    return ADD_TITLE


async def add_title(update, context):
    context.user_data["new_title"] = update.message.text.strip()
    await update.message.reply_text("Описание? («-» чтобы пропустить)")
    return ADD_DESC


async def add_desc(update, context):
    text = update.message.text.strip()
    context.user_data["new_desc"] = None if text in ("-", "нет") else text
    await update.message.reply_text(
        "Дедлайн? 15.07.2025, 15.07, «завтра», «+3», или «-» без дедлайна.")
    return ADD_DEADLINE


async def add_deadline(update, context):
    try:
        deadline = parse_deadline(update.message.text)
    except ValueError:
        await update.message.reply_text("Не понял дату. Ещё раз (20.07.2025) или «-».")
        return ADD_DEADLINE
    tid = add_task(context.user_data["new_title"], context.user_data.get("new_desc"), deadline)
    if context.user_data.get("add_ctx") == "plan":
        add_to_plan(date.today(), tid)
        await update.message.reply_text("✅ Добавлено в план на сегодня.")
        await send_planning_view(update.effective_chat.id, context)
    else:
        await update.message.reply_text(
            f"✅ Задача #{tid} создана.\nДедлайн: "
            f"{fmt_deadline(deadline.isoformat() if deadline else None)}")
    context.user_data.clear()
    return ConversationHandler.END


def _task_row_button(t):
    mark = "⚠️" if is_overdue(t["deadline"]) else "•"
    return [InlineKeyboardButton(f"{mark} #{t['id']} {short(t['title'])}",
                                 callback_data=f"task:view:{t['id']}")]


async def tasks_cmd(update, context):
    tasks = get_open_tasks()
    if not tasks:
        await update.message.reply_text("Открытых задач нет. 🎉")
        return
    kb = [_task_row_button(t) for t in tasks[:50]]
    await update.message.reply_text(f"📋 Открытые задачи ({len(tasks)}):",
                                    reply_markup=InlineKeyboardMarkup(kb))


def _task_detail_view(t):
    overdue = " ⚠️ просрочена" if is_overdue(t["deadline"]) else ""
    lines = [f"<b>#{t['id']} {t['title']}</b>",
             f"Статус: {'✅ выполнена' if t['status']=='done' else '🔸 открыта'}{overdue}",
             f"Поставлена: {fmt_dt(t['created_at'])}",
             f"Дедлайн: {fmt_deadline(t['deadline'])}"]
    if t.get("description"):
        lines.append(f"Описание: {t['description']}")
    if t["status"] == "done":
        lines.append(f"Закрыта: {fmt_dt(t['closed_at'])}")
        lines.append(f"Результат: {t.get('result') or '—'}")
    if t.get("recurring_id"):
        lines.append("🔁 из регулярной задачи")
    if t["status"] == "open":
        kb = [[InlineKeyboardButton("✅ Закрыть", callback_data=f"task:close:{t['id']}"),
               InlineKeyboardButton("✏️ Изменить", callback_data=f"task:edit:{t['id']}")],
              [InlineKeyboardButton("🗑 Удалить", callback_data=f"task:del:{t['id']}"),
               InlineKeyboardButton("⬅️ К списку", callback_data="task:list")]]
    else:
        kb = [[InlineKeyboardButton("↩️ Открыть заново", callback_data=f"task:reopen:{t['id']}"),
               InlineKeyboardButton("🗑 Удалить", callback_data=f"task:del:{t['id']}")]]
    return "\n".join(lines), InlineKeyboardMarkup(kb)


async def task_view(update, context):
    q = update.callback_query
    await q.answer()
    t = get_task(int(q.data.split(":")[2]))
    if not t:
        await q.edit_message_text("Задача не найдена.")
        return
    text, kb = _task_detail_view(t)
    await q.edit_message_text(text, parse_mode="HTML", reply_markup=kb)


async def task_list_cb(update, context):
    q = update.callback_query
    await q.answer()
    tasks = get_open_tasks()
    if not tasks:
        await q.edit_message_text("Открытых задач нет. 🎉")
        return
    kb = [_task_row_button(t) for t in tasks[:50]]
    await q.edit_message_text(f"📋 Открытые задачи ({len(tasks)}):",
                              reply_markup=InlineKeyboardMarkup(kb))


async def task_delete(update, context):
    q = update.callback_query
    tid = int(q.data.split(":")[2])
    delete_task(tid)
    await q.answer("Удалено")
    await q.edit_message_text(f"🗑 Задача #{tid} удалена.")


async def task_reopen(update, context):
    q = update.callback_query
    tid = int(q.data.split(":")[2])
    reopen_task(tid)
    await q.answer("Открыта заново")
    text, kb = _task_detail_view(get_task(tid))
    await q.edit_message_text(text, parse_mode="HTML", reply_markup=kb)


async def close_start(update, context):
    q = update.callback_query
    await q.answer()
    parts = q.data.split(":")
    tid = int(parts[2])
    context.user_data["close_task_id"] = tid
    context.user_data["close_ctx"] = "review" if parts[0] == "rev" else "task"
    t = get_task(tid)
    title = t["title"] if t else f"#{tid}"
    await q.message.reply_text(
        f"✍️ Опиши результат по задаче «{short(title, 40)}».\n"
        "Фиксация результата обязательна (или /cancel).")
    return CLOSE_RESULT


async def close_result(update, context):
    result = update.message.text.strip()
    if not result:
        await update.message.reply_text("Результат не может быть пустым.")
        return CLOSE_RESULT
    tid = context.user_data.get("close_task_id")
    close_task(tid, result)
    await update.message.reply_text(f"✅ Задача #{tid} закрыта. Результат зафиксирован.")
    if context.user_data.get("close_ctx") == "review":
        await send_review_view(update.effective_chat.id, context)
    context.user_data.clear()
    return ConversationHandler.END


async def edit_start(update, context):
    q = update.callback_query
    await q.answer()
    context.user_data["edit_task_id"] = int(q.data.split(":")[2])
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("Название", callback_data="editf:title"),
         InlineKeyboardButton("Описание", callback_data="editf:description")],
        [InlineKeyboardButton("Дедлайн", callback_data="editf:deadline")]])
    await q.edit_message_text("Что изменить?", reply_markup=kb)
    return EDIT_CHOOSE


async def edit_choose(update, context):
    q = update.callback_query
    await q.answer()
    field = q.data.split(":")[1]
    context.user_data["edit_field"] = field
    prompts = {"title": "Новое название?",
               "description": "Новое описание? («-» чтобы очистить)",
               "deadline": "Новый дедлайн? (15.07.2025, «завтра», «+3» или «-»)"}
    await q.message.reply_text(prompts[field] + " (или /cancel)")
    return EDIT_VALUE


async def edit_value(update, context):
    field = context.user_data["edit_field"]
    tid = context.user_data["edit_task_id"]
    raw = update.message.text.strip()
    if field == "deadline":
        try:
            dl = parse_deadline(raw)
        except ValueError:
            await update.message.reply_text("Не понял дату, ещё раз или /cancel.")
            return EDIT_VALUE
        update_task_field(tid, "deadline", dl.isoformat(timespec="minutes") if dl else None)
    elif field == "description":
        update_task_field(tid, "description", None if raw in ("-", "нет") else raw)
    else:
        update_task_field(tid, "title", raw)
    await update.message.reply_text("✅ Изменено.")
    context.user_data.clear()
    return ConversationHandler.END


# ===========================================================================
# ПЛАНИРОВАНИЕ
# ===========================================================================
def build_planning_view(day):
    open_tasks = get_open_tasks()
    plan_ids = set(get_plan_task_ids(day))
    header = f"🌅 Планирование на {day.strftime('%d.%m.%Y')}\n"
    if not open_tasks:
        header += "\nОткрытых задач нет. Можно добавить новую 👇"
    else:
        header += (f"\nОтметь задачи на сегодня (в плане: {len(plan_ids)}).\n"
                   "Нажми на задачу, чтобы добавить/убрать её из плана.")
    rows = []
    for t in open_tasks[:40]:
        box = "✅" if t["id"] in plan_ids else "⬜"
        overdue = "⚠️" if is_overdue(t["deadline"]) else ""
        rows.append([InlineKeyboardButton(
            f"{box} {overdue}#{t['id']} {short(t['title'],24)} [{fmt_deadline(t['deadline'])}]",
            callback_data=f"plan:toggle:{t['id']}")])
    rows.append([InlineKeyboardButton("➕ Новая задача", callback_data="plan:new"),
                 InlineKeyboardButton("✅ Завершить", callback_data="plan:done")])
    return header, InlineKeyboardMarkup(rows)


async def plan_cmd(update, context):
    text, kb = build_planning_view(date.today())
    await update.message.reply_text(text, reply_markup=kb)


async def send_planning_view(chat_id, context):
    text, kb = build_planning_view(date.today())
    await context.bot.send_message(chat_id, text, reply_markup=kb)


async def plan_toggle(update, context):
    q = update.callback_query
    tid = int(q.data.split(":")[2])
    today = date.today()
    if tid in set(get_plan_task_ids(today)):
        remove_from_plan(today, tid)
        await q.answer("Убрано из плана")
    else:
        add_to_plan(today, tid)
        await q.answer("Добавлено в план")
    text, kb = build_planning_view(today)
    await q.edit_message_text(text, reply_markup=kb)


async def plan_done(update, context):
    q = update.callback_query
    await q.answer("План сохранён")
    tasks = get_plan_tasks(date.today())
    if not tasks:
        await q.edit_message_text("На сегодня задач не выбрано. Вернуться: /plan")
        return
    lines = ["✅ План на сегодня:"]
    for i, t in enumerate(tasks, 1):
        lines.append(f"{i}. #{t['id']} {t['title']}  [{fmt_deadline(t['deadline'])}]")
    lines.append("\nВечером пришлю опрос по итогам: /review")
    await q.edit_message_text("\n".join(lines))


async def morning_job(context):
    owner = get_setting("owner_chat_id")
    if not owner:
        return
    created = materialize_recurring(date.today())
    if created:
        await context.bot.send_message(int(owner), f"🔁 Создано регулярных задач: {created}")
    await send_planning_view(int(owner), context)


# ===========================================================================
# ВЕЧЕРНИЙ РАЗБОР
# ===========================================================================
def _analysis(day):
    plan_tasks = get_plan_tasks(day)
    planned = len(plan_tasks)
    done_planned = [t for t in plan_tasks if t["status"] == "done"]
    open_planned = [t for t in plan_tasks if t["status"] == "open"]
    closed_today = get_tasks_closed_on(day)
    extra_done = [t for t in closed_today if t["id"] not in {p["id"] for p in plan_tasks}]
    pct = round(len(done_planned) / planned * 100) if planned else 0
    return {"planned": planned, "done_planned": done_planned,
            "open_planned": open_planned, "extra_done": extra_done, "pct": pct}


def build_review_view(day):
    a = _analysis(day)
    lines = [f"🌙 Итоги дня {day.strftime('%d.%m.%Y')}\n"]
    if a["planned"] == 0:
        lines.append("На сегодня не было запланировано задач.")
    else:
        lines.append(f"Выполнено из плана: {len(a['done_planned'])} из {a['planned']} ({a['pct']}%)")
    if a["extra_done"]:
        lines.append(f"Плюс закрыто вне плана: {len(a['extra_done'])}")
    if a["done_planned"]:
        lines.append("\n✅ Сделано:")
        for t in a["done_planned"]:
            lines.append(f"  • #{t['id']} {short(t['title'],40)}")
    if a["open_planned"]:
        lines.append("\n🔸 Осталось (отметь выполненные):")
        for t in a["open_planned"]:
            lines.append(f"  • #{t['id']} {short(t['title'],40)}")
    rows = []
    for t in a["open_planned"]:
        rows.append([InlineKeyboardButton(
            f"✅ Выполнено: #{t['id']} {short(t['title'],22)}", callback_data=f"rev:done:{t['id']}")])
    rows.append([InlineKeyboardButton("📊 Подвести итог", callback_data="rev:finish")])
    return "\n".join(lines), InlineKeyboardMarkup(rows)


async def review_cmd(update, context):
    text, kb = build_review_view(date.today())
    await update.message.reply_text(text, reply_markup=kb)


async def send_review_view(chat_id, context):
    text, kb = build_review_view(date.today())
    await context.bot.send_message(chat_id, text, reply_markup=kb)


async def review_finish(update, context):
    q = update.callback_query
    await q.answer()
    a = _analysis(date.today())
    if a["planned"] == 0 and not a["extra_done"]:
        await q.edit_message_text("Сегодня задач не было. Отдыхай 🙂")
        return
    lines = ["📊 Итог дня:",
             f"• План выполнен на {a['pct']}% ({len(a['done_planned'])}/{a['planned']})",
             f"• Закрыто вне плана: {len(a['extra_done'])}",
             f"• Осталось открытыми: {len(a['open_planned'])}"]
    if a["open_planned"]:
        lines.append("\nНезакрытые задачи останутся и предложатся завтра при /plan.")
    await q.edit_message_text("\n".join(lines))


async def stats_cmd(update, context):
    a = _analysis(date.today())
    await update.message.reply_text(
        f"📊 Статистика на сегодня:\n• В плане: {a['planned']}\n"
        f"• Выполнено из плана: {len(a['done_planned'])} ({a['pct']}%)\n"
        f"• Закрыто вне плана: {len(a['extra_done'])}\n"
        f"• Всего открытых задач: {len(get_open_tasks())}")


async def evening_job(context):
    owner = get_setting("owner_chat_id")
    if not owner:
        return
    await send_review_view(int(owner), context)


# ===========================================================================
# РЕГУЛЯРНЫЕ ЗАДАЧИ
# ===========================================================================
def build_recurring_view():
    items = list_recurring()
    if not items:
        text = "🔁 Регулярных задач пока нет.\nОни сами создаются утром в свой срок."
    else:
        lines = ["🔁 Регулярные задачи:\n"]
        for r in items:
            state = "🟢" if r["active"] else "⚪️"
            lines.append(f"{state} #{r['id']} [{FREQ_LABELS.get(r['frequency'], r['frequency'])}] {r['title']}")
        text = "\n".join(lines)
    rows = []
    for r in items[:30]:
        state = "🟢вкл" if r["active"] else "⚪️выкл"
        rows.append([InlineKeyboardButton(f"{state} #{r['id']} {short(r['title'],18)}",
                                          callback_data=f"rec:toggle:{r['id']}"),
                     InlineKeyboardButton("🗑", callback_data=f"rec:del:{r['id']}")])
    rows.append([InlineKeyboardButton("➕ Добавить регулярную", callback_data="rec:add")])
    return text, InlineKeyboardMarkup(rows)


async def recurring_cmd(update, context):
    text, kb = build_recurring_view()
    await update.message.reply_text(text, reply_markup=kb)


async def rec_refresh(q):
    text, kb = build_recurring_view()
    await q.edit_message_text(text, reply_markup=kb)


async def rec_toggle(update, context):
    q = update.callback_query
    toggle_recurring(int(q.data.split(":")[2]))
    await q.answer("Переключено")
    await rec_refresh(q)


async def rec_delete(update, context):
    q = update.callback_query
    delete_recurring(int(q.data.split(":")[2]))
    await q.answer("Удалено")
    await rec_refresh(q)


async def rec_add_start(update, context):
    q = update.callback_query
    await q.answer()
    await q.message.reply_text("🔁 Название регулярной задачи? (или /cancel)")
    return REC_TITLE


async def rec_add_title(update, context):
    context.user_data["rec_title"] = update.message.text.strip()
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("Ежедневно", callback_data="recfreq:daily"),
         InlineKeyboardButton("Ежемесячно", callback_data="recfreq:monthly")],
        [InlineKeyboardButton("Ежеквартально", callback_data="recfreq:quarterly"),
         InlineKeyboardButton("Ежегодно", callback_data="recfreq:yearly")]])
    await update.message.reply_text("Как часто повторять?", reply_markup=kb)
    return REC_FREQ


async def rec_add_freq(update, context):
    q = update.callback_query
    await q.answer()
    freq = q.data.split(":")[1]
    rid = add_recurring(context.user_data["rec_title"], freq)
    await q.edit_message_text(
        f"✅ Регулярная задача #{rid} создана ({FREQ_LABELS[freq]}).\n"
        "Будет появляться в срок при утреннем планировании.")
    context.user_data.clear()
    return ConversationHandler.END


# ===========================================================================
# НАСТРОЙКИ
# ===========================================================================
def _current_settings(app):
    return {"tz": get_setting("tz", app.bot_data["default_tz"]),
            "morning": get_setting("morning_time", app.bot_data["default_morning"]),
            "evening": get_setting("evening_time", app.bot_data["default_evening"])}


def build_settings_view(app):
    c = _current_settings(app)
    text = (f"⚙️ Настройки\n\n🌅 Утреннее планирование: {c['morning']}\n"
            f"🌙 Вечерний опрос: {c['evening']}\n🌍 Часовой пояс: {c['tz']}\n\n"
            "Часовой пояс: /tz Europe/Moscow")
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("🌅 Изменить утро", callback_data="set:morning"),
         InlineKeyboardButton("🌙 Изменить вечер", callback_data="set:evening")]])
    return text, kb


async def settings_cmd(update, context):
    text, kb = build_settings_view(context.application)
    await update.message.reply_text(text, reply_markup=kb)


async def set_time_start(update, context):
    q = update.callback_query
    await q.answer()
    which = q.data.split(":")[1]
    context.user_data["set_which"] = which
    label = "утреннего планирования" if which == "morning" else "вечернего опроса"
    await q.message.reply_text(f"Во сколько присылать {label}? ЧЧ:ММ (например 08:30). /cancel — отмена")
    return SET_TIME


async def set_time_value(update, context):
    raw = update.message.text.strip()
    try:
        h, m = raw.split(":")
        h, m = int(h), int(m)
        assert 0 <= h < 24 and 0 <= m < 60
    except (ValueError, AssertionError):
        await update.message.reply_text("Неверный формат. Пример: 08:30. Ещё раз или /cancel.")
        return SET_TIME
    which = context.user_data["set_which"]
    set_setting("morning_time" if which == "morning" else "evening_time", f"{h:02d}:{m:02d}")
    schedule_jobs(context.application)
    await update.message.reply_text(f"✅ Время обновлено: {h:02d}:{m:02d}.")
    context.user_data.clear()
    return ConversationHandler.END


async def tz_cmd(update, context):
    if not context.args:
        await update.message.reply_text(
            "Укажи пояс, например:\n/tz Europe/Moscow\n/tz Europe/Chisinau\n/tz Europe/Kyiv")
        return
    tz = context.args[0]
    if tz not in available_timezones():
        await update.message.reply_text("Не знаю такой пояс. Пример: Europe/Moscow")
        return
    set_setting("tz", tz)
    schedule_jobs(context.application)
    await update.message.reply_text(f"✅ Часовой пояс: {tz}.")


# ===========================================================================
# ПЛАНИРОВЩИК
# ===========================================================================
def schedule_jobs(app):
    jq = app.job_queue
    for name in ("morning", "evening"):
        for job in jq.get_jobs_by_name(name):
            job.schedule_removal()
    tz = ZoneInfo(get_setting("tz", app.bot_data["default_tz"]))
    mh, mm = map(int, get_setting("morning_time", app.bot_data["default_morning"]).split(":"))
    eh, em = map(int, get_setting("evening_time", app.bot_data["default_evening"]).split(":"))
    jq.run_daily(morning_job, time=time(mh, mm, tzinfo=tz), name="morning")
    jq.run_daily(evening_job, time=time(eh, em, tzinfo=tz), name="evening")


# ===========================================================================
# СБОРКА И ЗАПУСК
# ===========================================================================
def build_application():
    db_init(DB_PATH)
    app = Application.builder().token(BOT_TOKEN).build()
    app.bot_data["default_tz"] = DEFAULT_TZ
    app.bot_data["default_morning"] = DEFAULT_MORNING
    app.bot_data["default_evening"] = DEFAULT_EVENING

    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("help", help_cmd))
    app.add_handler(CommandHandler("cancel", cancel))

    app.add_handler(ConversationHandler(
        entry_points=[CommandHandler("add", add_start),
                      CallbackQueryHandler(add_start_from_plan, pattern=r"^plan:new$")],
        states={ADD_TITLE: [MessageHandler(filters.TEXT & ~filters.COMMAND, add_title)],
                ADD_DESC: [MessageHandler(filters.TEXT & ~filters.COMMAND, add_desc)],
                ADD_DEADLINE: [MessageHandler(filters.TEXT & ~filters.COMMAND, add_deadline)]},
        fallbacks=[CommandHandler("cancel", cancel)]))

    app.add_handler(ConversationHandler(
        entry_points=[CallbackQueryHandler(close_start, pattern=r"^task:close:\d+$"),
                      CallbackQueryHandler(close_start, pattern=r"^rev:done:\d+$")],
        states={CLOSE_RESULT: [MessageHandler(filters.TEXT & ~filters.COMMAND, close_result)]},
        fallbacks=[CommandHandler("cancel", cancel)]))

    app.add_handler(ConversationHandler(
        entry_points=[CallbackQueryHandler(edit_start, pattern=r"^task:edit:\d+$")],
        states={EDIT_CHOOSE: [CallbackQueryHandler(edit_choose, pattern=r"^editf:(title|description|deadline)$")],
                EDIT_VALUE: [MessageHandler(filters.TEXT & ~filters.COMMAND, edit_value)]},
        fallbacks=[CommandHandler("cancel", cancel)]))

    app.add_handler(ConversationHandler(
        entry_points=[CallbackQueryHandler(rec_add_start, pattern=r"^rec:add$")],
        states={REC_TITLE: [MessageHandler(filters.TEXT & ~filters.COMMAND, rec_add_title)],
                REC_FREQ: [CallbackQueryHandler(rec_add_freq, pattern=r"^recfreq:(daily|monthly|quarterly|yearly)$")]},
        fallbacks=[CommandHandler("cancel", cancel)]))

    app.add_handler(ConversationHandler(
        entry_points=[CallbackQueryHandler(set_time_start, pattern=r"^set:(morning|evening)$")],
        states={SET_TIME: [MessageHandler(filters.TEXT & ~filters.COMMAND, set_time_value)]},
        fallbacks=[CommandHandler("cancel", cancel)]))

    app.add_handler(CommandHandler("tasks", tasks_cmd))
    app.add_handler(CallbackQueryHandler(task_view, pattern=r"^task:view:\d+$"))
    app.add_handler(CallbackQueryHandler(task_list_cb, pattern=r"^task:list$"))
    app.add_handler(CallbackQueryHandler(task_delete, pattern=r"^task:del:\d+$"))
    app.add_handler(CallbackQueryHandler(task_reopen, pattern=r"^task:reopen:\d+$"))

    app.add_handler(CommandHandler("plan", plan_cmd))
    app.add_handler(CallbackQueryHandler(plan_toggle, pattern=r"^plan:toggle:\d+$"))
    app.add_handler(CallbackQueryHandler(plan_done, pattern=r"^plan:done$"))

    app.add_handler(CommandHandler("review", review_cmd))
    app.add_handler(CommandHandler("stats", stats_cmd))
    app.add_handler(CallbackQueryHandler(review_finish, pattern=r"^rev:finish$"))

    app.add_handler(CommandHandler("recurring", recurring_cmd))
    app.add_handler(CallbackQueryHandler(rec_toggle, pattern=r"^rec:toggle:\d+$"))
    app.add_handler(CallbackQueryHandler(rec_delete, pattern=r"^rec:del:\d+$"))

    app.add_handler(CommandHandler("settings", settings_cmd))
    app.add_handler(CommandHandler("tz", tz_cmd))

    app.add_handler(CallbackQueryHandler(menu_router, pattern=r"^menu:"))

    schedule_jobs(app)
    return app


def main():
    if not BOT_TOKEN:
        raise SystemExit(
            "BOT_TOKEN не задан. Задайте переменную окружения BOT_TOKEN "
            "(токен от @BotFather) и запустите снова.")
    app = build_application()
    log.info("Бот запущен. Ожидание сообщений…")
    app.run_polling(allowed_updates=Update.ALL_TYPES)


if __name__ == "__main__":
    main()
