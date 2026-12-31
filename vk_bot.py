import os
import json
import math
import asyncio
import datetime
import sqlite3
import re
import base64
import xml.etree.ElementTree as ET
from collections import defaultdict, deque
from typing import Dict, List, Any
from openai import OpenAI
from dotenv import load_dotenv
from vkbottle.bot import Bot, Message
from ddgs import DDGS
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.jobstores.sqlalchemy import SQLAlchemyJobStore
import pytz
import httpx
import time

load_dotenv()

VK_TOKEN = os.getenv("VK_TOKEN")
DEEPSEEK_API_KEY = os.getenv("DEEPSEEK_API_KEY")
NOTES_DB_PATH = os.getenv("NOTES_DB_PATH", "notes.db")
JOBS_DB_PATH = os.getenv("JOBS_DB_PATH", "jobs.db")

if not VK_TOKEN:
    raise RuntimeError("VK_TOKEN не задан в .env")
if not DEEPSEEK_API_KEY:
    raise RuntimeError("DEEPSEEK_API_KEY не задан в .env")


# Безопасный калькулятор
def safe_calculator(expression: str) -> str:
    allowed_names = {k: getattr(math, k) for k in dir(math) if not k.startswith("_")}

    if not re.match(r'^[\d\s\.\+\-\*/\(\)]+$', expression):
        return "Ошибка: разрешены только числа, скобки ( ), знаки + - * / и пробелы"

    try:
        result = eval(expression, {"__builtins__": {}}, allowed_names)
        return str(result)
    except Exception as e:
        return f"Ошибка вычисления: {e}"


# Асинхронная работа с БД заметок
class NotesDB:
    def __init__(self, db_path: str):
        self.db_path = db_path
        self._init_db_sync()

    def _init_db_sync(self):
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.cursor()
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS notes (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    text TEXT,
                    date TEXT
                )
            ''')
            conn.commit()

    async def add_note(self, text: str) -> str:
        loop = asyncio.get_running_loop()
        now = datetime.datetime.now(pytz.timezone("Europe/Moscow")).strftime("%Y-%m-%d %H:%M")
        await loop.run_in_executor(None, self._add_note_sync, text, now)
        return f"Заметка сохранена: '{text}'"

    def _add_note_sync(self, text: str, date: str):
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.cursor()
            cursor.execute('INSERT INTO notes (text, date) VALUES (?, ?)', (text, date))
            conn.commit()

    async def read_notes(self) -> str:
        loop = asyncio.get_running_loop()
        rows = await loop.run_in_executor(None, self._read_notes_sync)
        if not rows:
            return "Заметок пока нет."
        result = "Твои заметки:\n"
        for row in rows:
            result += f"{row[0]}. [{row[2]}] {row[1]}\n"
        return result

    def _read_notes_sync(self):
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.cursor()
            cursor.execute('SELECT id, text, date FROM notes ORDER BY id DESC')
            return cursor.fetchall()


# Rate limiter
class RateLimiter:
    def __init__(self, max_calls: int, period: float):
        self.max_calls = max_calls
        self.period = period
        self.calls: Dict[int, deque] = defaultdict(deque)

    async def check(self, peer_id: int) -> bool:
        now = time.time()
        user_calls = self.calls[peer_id]

        while user_calls and now - user_calls[0] > self.period:
            user_calls.popleft()

        if len(user_calls) >= self.max_calls:
            return False

        user_calls.append(now)
        return True


# Инициализация компонентов
db = NotesDB(NOTES_DB_PATH)
rate_limiter = RateLimiter(max_calls=5, period=60)
client = OpenAI(base_url="https://api.deepseek.com", api_key=DEEPSEEK_API_KEY)
bot = Bot(token=VK_TOKEN)

jobstores = {
    'default': SQLAlchemyJobStore(url=f"sqlite:///{JOBS_DB_PATH}")
}
scheduler = AsyncIOScheduler(jobstores=jobstores)
MSK = pytz.timezone("Europe/Moscow")


async def send_reminder(peer_id: int, text: str):
    await bot.api.messages.send(
        peer_id=peer_id,
        message=f"🔔 Напоминание: {text}",
        random_id=0
    )


def add_reminder(peer_id: int, text: str, target_dt: datetime.datetime) -> str:
    now = datetime.datetime.now(MSK)
    if target_dt < now:
        return "Ошибка: указанное время уже прошло."
    scheduler.add_job(send_reminder, 'date', run_date=target_dt, args=[peer_id, text])
    return f"Ок, напомню {target_dt.strftime('%d.%m.%Y в %H:%M')}: '{text}'"


async def web_search(query: str) -> str:
    try:
        results = DDGS().text(query, max_results=5)
        if not results:
            return "Ничего не найдено."
        return "\n\n".join([f"Заголовок: {r['title']}\nТекст: {r['body']}" for r in results])
    except Exception as e:
        return f"Ошибка поиска: {e}"


async def get_weather(city: str) -> str:
    try:
        async with httpx.AsyncClient(timeout=10) as client_http:
            geo_resp = await client_http.get(
                "https://geocoding-api.open-meteo.com/v1/search",
                params={"name": city, "count": 1, "language": "ru"}
            )
            geo_resp.raise_for_status()
            geo = geo_resp.json()

            if not geo.get("results"):
                return f"Город '{city}' не найден."

            loc = geo["results"][0]
            lat, lon, name = loc["latitude"], loc["longitude"], loc["name"]

            weather_resp = await client_http.get(
                "https://api.open-meteo.com/v1/forecast",
                params={
                    "latitude": lat,
                    "longitude": lon,
                    "current": "temperature_2m,apparent_temperature,relative_humidity_2m,wind_speed_10m",
                    "timezone": "Europe/Moscow"
                }
            )
            weather_resp.raise_for_status()
            cur = weather_resp.json()["current"]

            return (
                f"Погода в {name}: {cur['temperature_2m']}°C "
                f"(ощущается {cur['apparent_temperature']}°C), "
                f"влажность {cur['relative_humidity_2m']}%, "
                f"ветер {cur['wind_speed_10m']} км/ч."
            )
    except httpx.HTTPStatusError as e:
        return f"Ошибка получения данных о погоде: HTTP {e.response.status_code}"
    except (KeyError, IndexError):
        return "Ошибка: получен некорректный ответ от сервиса погоды."
    except Exception as e:
        return f"Ошибка получения погоды: {e}"


async def get_cbr_rate(currency: str = "USD") -> str:
    try:
        async with httpx.AsyncClient(timeout=10) as client_http:
            resp = await client_http.get("https://www.cbr.ru/scripts/XML_daily.asp")
            resp.encoding = "windows-1251"
            root = ET.fromstring(resp.text)

            for valute in root.findall("Valute"):
                code = valute.findtext("CharCode")
                if code and code.upper() == currency.upper():
                    nominal = valute.findtext("Nominal")
                    value = valute.findtext("Value")
                    name = valute.findtext("Name")
                    return f"Курс ЦБ РФ: 1 {code} = {value} руб. (номинал {nominal}, {name})"
            return f"Валюта {currency} не найдена."
    except Exception as e:
        return f"Ошибка получения курса ЦБ: {e}"


async def analyze_image(image_url: str, user_text: str) -> str:
    try:
        async with httpx.AsyncClient(timeout=15) as client_http:
            img_resp = await client_http.get(image_url)
            img_resp.raise_for_status()
            b64 = base64.b64encode(img_resp.content).decode()

            prompt = user_text.strip() if user_text and user_text.strip() else "Что на фото?"

            response = client.chat.completions.create(
                model="deepseek-flash",
                messages=[{
                    "role": "user",
                    "content": [
                        {"type": "text", "text": prompt},
                        {"type": "image_url", "image_url": {"url": f"data:image/jpeg;base64,{b64}"}}
                    ]
                }]
            )
            return response.choices[0].message.content
    except Exception as e:
        return f"Ошибка анализа изображения: {e}"


tools = [
    {"type": "function", "function": {"name": "safe_calculator", "description": "Калькулятор", "parameters": {"type": "object", "properties": {"expression": {"type": "string"}}, "required": ["expression"]}}},
    {"type": "function", "function": {"name": "add_db_note", "description": "Сохранить заметку", "parameters": {"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]}}},
    {"type": "function", "function": {"name": "read_db_notes", "description": "Прочитать заметки", "parameters": {"type": "object", "properties": {}}}},
    {"type": "function", "function": {"name": "get_weather", "description": "Текущая погода в городе", "parameters": {"type": "object", "properties": {"city": {"type": "string"}}, "required": ["city"]}}},
    {"type": "function", "function": {"name": "get_cbr_rate", "description": "Курс валюты ЦБ РФ на сегодня", "parameters": {"type": "object", "properties": {"currency": {"type": "string", "description": "Код валюты: USD, EUR, CNY"}}, "required": ["currency"]}}}
]

user_histories = defaultdict(list)


@bot.on.message(text=["начать", "start", "привет"])
async def cmd_start(message: Message):
    user_histories[message.peer_id].clear()
    await message.answer("Привет! Я твой VK-агент. Напиши, и я постараюсь помочь. Я умею искать в интернете, считать, вести заметки, ставить напоминания, узнавать погоду и курс валют, а также смотреть фото.")


@bot.on.message(text=["/reset", "сброс"])
async def cmd_reset(message: Message):
    user_histories[message.peer_id].clear()
    await message.answer("История диалога очищена.")


@bot.on.message()
async def handle_message(message: Message):
    peer_id = message.peer_id
    user_text = message.text or ""

    if not await rate_limiter.check(peer_id):
        await message.answer("Слишком много запросов. Подожди минуту.")
        return

    if message.attachments:
        for att in message.attachments:
            if att.type == "photo":
                sizes = att.photo.sizes
                largest = max(sizes, key=lambda s: s.width * s.height)
                await message.answer("👀 Смотрю на фото...")
                answer = await analyze_image(largest.url, user_text)
                await message.answer(answer)
                return

    if not user_text:
        await message.answer("Пока я понимаю только текст и фото.")
        return

    if ("сколько" in user_text.lower() and "врем" in user_text.lower()) or ("по москве" in user_text.lower()):
        now = datetime.datetime.now(MSK)
        await message.answer(f"🕒 Сейчас {now.strftime('%H:%M:%S, %d.%m.%Y')}")
        return

    if "напомни" in user_text.lower():
        min_match = re.search(r'через\s*(\d+)\s*(?:минут[а-я]*|мин)\b', user_text, re.IGNORECASE)
        if min_match:
            minutes = int(min_match.group(1))
            after = user_text[min_match.end():].strip()
            reminder_text = after if after else "Напоминание"
            target_dt = datetime.datetime.now(MSK) + datetime.timedelta(minutes=minutes)
            await message.answer(add_reminder(peer_id, reminder_text, target_dt))
            return

        date_match = re.search(r'(\d{4}-\d{2}-\d{2})\s+(\d{2}:\d{2})', user_text)
        if date_match:
            naive = datetime.datetime.strptime(f"{date_match.group(1)} {date_match.group(2)}", "%Y-%m-%d %H:%M")
            target_dt = MSK.localize(naive)
            after = user_text[date_match.end():].strip()
            reminder_text = after if after else "Напоминание"
            await message.answer(add_reminder(peer_id, reminder_text, target_dt))
            return

        await message.answer("Не понял время. Скажи, например: 'Напомни через 5 минут выпить воды' или 'Напомни 2026-12-06 15:30 пойти на обед'.")
        return

    if any(word in user_text.lower() for word in ["поищи", "найди", "погугли", "что пишут", "новости"]):
        query = re.sub(r'(поищи|найди|погугли|в интернете|что пишут|новости|о|про|об)\s*', '', user_text, flags=re.IGNORECASE).strip()
        if not query or len(query) < 2:
            query = user_text
        await message.answer(f"🔍 Ищу: {query}")
        search_result = await web_search(query)
        await message.answer(search_result)
        return

    user_histories[peer_id].append({"role": "user", "content": user_text})
    if len(user_histories[peer_id]) > 10:
        user_histories[peer_id] = user_histories[peer_id][-10:]

    await message.answer("🤔 Думаю...")

    messages = [
        {"role": "system", "content": "Ты — полезный ИИ-агент в VK. Ты умеешь: считать (calculator), вести заметки (add_db_note, read_db_notes), ставить напоминания, узнавать погоду (get_weather), курс валют ЦБ (get_cbr_rate), а также смотреть фотографии. Поиск в интернете осуществляется отдельно по запросу пользователя. Отвечай коротко, простым текстом без Markdown."}
    ] + user_histories[peer_id]

    try:
        response = client.chat.completions.create(
            model="deepseek-flash",
            messages=messages,
            tools=tools,
            tool_choice="auto"
        )
        msg = response.choices[0].message

        if msg.tool_calls:
            messages.append(msg)
            for tool_call in msg.tool_calls:
                func_name = tool_call.function.name
                args = json.loads(tool_call.function.arguments or "{}")

                if func_name == "safe_calculator":
                    result = safe_calculator(**args)
                elif func_name == "add_db_note":
                    result = await db.add_note(**args)
                elif func_name == "read_db_notes":
                    result = await db.read_notes()
                elif func_name == "get_weather":
                    result = await get_weather(**args)
                elif func_name == "get_cbr_rate":
                    result = await get_cbr_rate(**args)
                else:
                    result = "Неизвестный инструмент"

                messages.append({
                    "role": "tool",
                    "tool_call_id": tool_call.id,
                    "content": str(result)
                })

            second_response = client.chat.completions.create(
                model="deepseek-flash",
                messages=messages
            )
            final_answer = second_response.choices[0].message.content
        else:
            final_answer = msg.content or "Не удалось получить ответ."

        user_histories[peer_id].append({"role": "assistant", "content": final_answer})
        await message.answer(final_answer)

    except Exception as e:
        await message.answer(f"Произошла ошибка: {e}")


async def main():
    scheduler.start()
    print("VK-бот запущен! Нажми Ctrl+C для остановки.")
    await bot.run_polling()


if __name__ == "__main__":
    asyncio.run(main())