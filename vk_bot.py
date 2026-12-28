import os
import json
import math
import asyncio
import datetime
import sqlite3
import re
import base64
import xml.etree.ElementTree as ET
from collections import defaultdict
from openai import OpenAI
from dotenv import load_dotenv
from vkbottle.bot import Bot, Message
from duckduckgo_search import DDGS
from apscheduler.schedulers.asyncio import AsyncIOScheduler
import pytz
import requests

load_dotenv()

# --- ПРОВЕРКА ПЕРЕМЕННЫХ ---
VK_TOKEN = os.getenv("VK_TOKEN")
DEEPSEEK_API_KEY = os.getenv("DEEPSEEK_API_KEY")

if not VK_TOKEN:
    raise RuntimeError("VK_TOKEN не задан в .env")
if not DEEPSEEK_API_KEY:
    raise RuntimeError("DEEPSEEK_API_KEY не задан в .env")

# --- НАСТРОЙКА DEEPSEEK ---
client = OpenAI(
    base_url="https://api.deepseek.com",
    api_key=DEEPSEEK_API_KEY,
)

# --- НАСТРОЙКА VK ---
bot = Bot(token=VK_TOKEN)

# --- ПЛАНИРОВЩИК ЗАДАЧ ---
scheduler = AsyncIOScheduler()
MSK = pytz.timezone("Europe/Moscow")

# Путь к базе: на ПК — notes.db, на Amvera — /data/notes.db (через переменную)
DB_PATH = os.getenv("NOTES_DB_PATH", "notes.db")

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

# Память для каждого пользователя
user_histories = defaultdict(list)

# --- БАЗА ДАННЫХ ДЛЯ ЗАМЕТОК ---
def init_notes_db():
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS notes (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            text TEXT,
            date TEXT
        )
    ''')
    conn.commit()
    conn.close()

init_notes_db()

def add_db_note(text: str) -> str:
    now = datetime.datetime.now(MSK).strftime("%Y-%m-%d %H:%M")
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute('INSERT INTO notes (text, date) VALUES (?, ?)', (text, now))
    conn.commit()
    conn.close()
    return f"Заметка сохранена в базе: '{text}'"

def read_db_notes() -> str:
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute('SELECT id, text, date FROM notes ORDER BY id DESC')
    rows = cursor.fetchall()
    conn.close()
    if not rows:
        return "Заметок пока нет."
    result = "Твои заметки:\n"
    for row in rows:
        result += f"{row[0]}. [{row[2]}] {row[1]}\n"
    return result

# --- ИНСТРУМЕНТЫ АГЕНТА ---
def calculator(expression: str) -> str:
    try:
        allowed = {k: getattr(math, k) for k in dir(math) if not k.startswith("_")}
        return str(eval(expression, {"__builtins__": {}}, allowed))
    except Exception as e:
        return f"Ошибка вычисления: {e}"

def web_search(query: str) -> str:
    try:
        results = DDGS().text(query, max_results=5)
        if not results:
            return "Ничего не найдено."
        return "\n\n".join([f"Заголовок: {r['title']}\nТекст: {r['body']}" for r in results])
    except Exception as e:
        return f"Ошибка поиска: {e}"

def get_weather(city: str) -> str:
    try:
        geo = requests.get(
            "https://geocoding-api.open-meteo.com/v1/search",
            params={"name": city, "count": 1, "language": "ru"},
            timeout=10
        ).json()
        if not geo.get("results"):
            return f"Город '{city}' не найден."
        loc = geo["results"][0]
        lat, lon, name = loc["latitude"], loc["longitude"], loc["name"]

        weather = requests.get(
            "https://api.open-meteo.com/v1/forecast",
            params={
                "latitude": lat,
                "longitude": lon,
                "current": "temperature_2m,apparent_temperature,relative_humidity_2m,wind_speed_10m",
                "timezone": "Europe/Moscow"
            },
            timeout=10
        ).json()
        cur = weather["current"]
        return (
            f"Погода в {name}: {cur['temperature_2m']}°C "
            f"(ощущается {cur['apparent_temperature']}°C), "
            f"влажность {cur['relative_humidity_2m']}%, "
            f"ветер {cur['wind_speed_10m']} км/ч."
        )
    except Exception as e:
        return f"Ошибка получения погоды: {e}"

def analyze_image(image_url: str, user_text: str) -> str:
    try:
        img_resp = requests.get(image_url, timeout=15)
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

def get_cbr_rate(currency: str = "USD") -> str:
    try:
        resp = requests.get("https://www.cbr.ru/scripts/XML_daily.asp", timeout=10)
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

tools = [
    {"type": "function", "function": {"name": "web_search", "description": "Поиск в интернете", "parameters": {"type": "object", "properties": {"query": {"type": "string"}}, "required": ["query"]}}},
    {"type": "function", "function": {"name": "calculator", "description": "Калькулятор", "parameters": {"type": "object", "properties": {"expression": {"type": "string"}}, "required": ["expression"]}}},
    {"type": "function", "function": {"name": "add_db_note", "description": "Сохранить заметку", "parameters": {"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]}}},
    {"type": "function", "function": {"name": "read_db_notes", "description": "Прочитать заметки", "parameters": {"type": "object", "properties": {}}}},
    {"type": "function", "function": {"name": "get_weather", "description": "Текущая погода в городе", "parameters": {"type": "object", "properties": {"city": {"type": "string"}}, "required": ["city"]}}},
    {"type": "function", "function": {"name": "get_cbr_rate", "description": "Курс валюты ЦБ РФ на сегодня", "parameters": {"type": "object", "properties": {"currency": {"type": "string", "description": "Код валюты: USD, EUR, CNY"}}, "required": ["currency"]}}}
]

# --- ОБРАБОТЧИКИ VK ---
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

    if message.attachments:
        for att in message.attachments:
            if att.type == "photo":
                sizes = att.photo.sizes
                largest = max(sizes, key=lambda s: s.width * s.height)
                await message.answer("👀 Смотрю на фото...")
                answer = analyze_image(largest.url, user_text)
                await message.answer(answer)
                return

    if not user_text:
        await message.answer("Пока я понимаю только текст и фото.")
        return

    # --- 0. ПЕРЕХВАТ ВРЕМЕНИ ---
    if ("сколько" in user_text.lower() and "врем" in user_text.lower()) or ("по москве" in user_text.lower()):
        now = datetime.datetime.now(MSK)
        await message.answer(f"🕒 Сейчас {now.strftime('%H:%M:%S, %d.%m.%Y')}")
        return

    # --- 1. ПЕРЕХВАТ НАПОМИНАНИЙ ---
    if "напомни" in user_text.lower():
        # 1. «через N минут»
        min_match = re.search(r'через\s*(\d+)\s*(?:минут[а-я]*|мин)\b', user_text, re.IGNORECASE)
        if min_match:
            minutes = int(min_match.group(1))
            after = user_text[min_match.end():].strip()
            reminder_text = after if after else "Напоминание"
            target_dt = datetime.datetime.now(MSK) + datetime.timedelta(minutes=minutes)
            await message.answer(add_reminder(peer_id, reminder_text, target_dt))
            return

        # 2. Конкретная дата «ГГГГ-ММ-ДД ЧЧ:ММ»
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

    # --- 2. ДИАЛОГ С DEEPSEEK ---
    user_histories[peer_id].append({"role": "user", "content": user_text})
    if len(user_histories[peer_id]) > 10:
        user_histories[peer_id] = user_histories[peer_id][-10:]

    await message.answer("🤔 Думаю...")

    messages = [
        {"role": "system", "content": "Ты — полезный ИИ-агент в VK. Ты умеешь: искать в интернете (web_search), считать (calculator), вести заметки (add_db_note, read_db_notes), ставить напоминания, узнавать погоду (get_weather), курс валют ЦБ (get_cbr_rate), а также смотреть фотографии — если пользователь прикрепляет картинку, она передаётся тебе. Отвечай коротко, простым текстом без Markdown (не используй **, *, #)."}
    ] + user_histories[peer_id]

    try:
        response = client.chat.completions.create(
            model="deepseek-flash",
            messages=messages,
            tools=tools,
            tool_choice="auto"
        )
        msg = response.choices[0].message

        # Перехват DSML-тегов (даже если модель вызвала web_search несколько раз)
        if msg.content and "DSML" in msg.content and "web_search" in msg.content:
            queries = re.findall(r'name="query"[^>]*>(.*?)</', msg.content, re.IGNORECASE)
            if queries:
                all_results = []
                for q in queries:
                    q = q.strip().strip('"')
                    await message.answer(f"🔍 Ищу: {q}")
                    all_results.append(f"Запрос: {q}\n{web_search(q)}")

                combined = "\n\n".join(all_results)
                messages.append({"role": "assistant", "content": msg.content})
                messages.append({"role": "user", "content": f"Вот результаты поиска:\n{combined}\n\nОтветь на вопрос пользователя на основе этих данных."})
                final_response = client.chat.completions.create(
                    model="deepseek-flash",
                    messages=messages
                )
                final_answer = final_response.choices[0].message.content
                user_histories[peer_id].append({"role": "assistant", "content": final_answer})
                await message.answer(final_answer)
                return

        if msg.tool_calls:
            messages.append(msg)
            for tool_call in msg.tool_calls:
                func_name = tool_call.function.name
                args = json.loads(tool_call.function.arguments)

                if func_name == "web_search":
                    result = web_search(**args)
                elif func_name == "calculator":
                    result = calculator(**args)
                elif func_name == "add_db_note":
                    result = add_db_note(**args)
                elif func_name == "read_db_notes":
                    result = read_db_notes()
                elif func_name == "get_weather":
                    result = get_weather(**args)
                elif func_name == "get_cbr_rate":
                    result = get_cbr_rate(**args)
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
            final_answer = msg.content

        user_histories[peer_id].append({"role": "assistant", "content": final_answer})
        await message.answer(final_answer)

    except Exception as e:
        await message.answer(f"Произошла ошибка: {e}")

# --- ЗАПУСК ---
async def main():
    scheduler.start()
    print("VK-бот запущен! Нажми Ctrl+C для остановки.")
    await bot.run_polling()

if __name__ == "__main__":
    asyncio.run(main())