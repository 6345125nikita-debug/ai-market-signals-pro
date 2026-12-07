import os
import requests
from flask import Flask, request, jsonify

app = Flask(__name__)

BOT_TOKEN = os.environ["BOT_TOKEN"]
WEBHOOK_SECRET = os.environ["WEBHOOK_SECRET"]

COINBASE_URL = "https://api.exchange.coinbase.com"


@app.route("/")
def home():
    return jsonify({
        "service": "AI Market Signals PRO",
        "status": "ok"
    })


@app.route("/telegram", methods=["POST"])
def telegram():
    if request.headers.get(
        "X-Telegram-Bot-Api-Secret-Token"
    ) != WEBHOOK_SECRET:
        return "Forbidden", 403

    update = request.get_json(silent=True) or {}
    message = update.get("message", {})
    chat_id = message.get("chat", {}).get("id")
    text = message.get("text", "").strip()

    if not chat_id:
        return "OK", 200

    if text == "/start":
        answer = (
            "Привет! 👋\n"
            "AI Market Signals PRO работает.\n\n"
            "Команда /signal — получить сигнал."
        )
    else:
        answer = "Бот работает. Скоро добавим сигналы!"

    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"

    requests.post(
        url,
        json={"chat_id": chat_id, "text": answer},
        timeout=20
    ).raise_for_status()

    return "OK", 200
