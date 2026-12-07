import os
import requests
import otcharts
from otcharts import Client

otc = Client()
@app.route("/test-otc")
def test_otc():
    try:
        symbols = otc.symbols("binodex")
        return jsonify({
            "status": "ok",
            "symbols": symbols
        })
    except Exception as error:
        print("OTC TEST ERROR:", repr(error))
        return jsonify({
            "status": "error",
            "message": str(error)
        }), 500
from flask import Flask, request, jsonify

app = Flask(__name__)

BOT_TOKEN = os.environ["BOT_TOKEN"]
WEBHOOK_SECRET = os.environ["WEBHOOK_SECRET"]

COINBASE_URL = "https://api.exchange.coinbase.com"


def send_message(chat_id, text):
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    response = requests.post(
        url,
        json={"chat_id": chat_id, "text": text},
        timeout=20
    )
    response.raise_for_status()


def get_signal(symbol="BTC-USD", interval="5m"):
    intervals = {
        "1m": 60,
        "5m": 300,
        "15m": 900,
        "1h": 3600,
        "6h": 21600,
        "1d": 86400
    }

    if interval not in intervals:
        raise ValueError("Неподдерживаемый таймфрейм")

    response = requests.get(
        f"{COINBASE_URL}/products/{symbol}/candles",
        params={"granularity": intervals[interval]},
        headers={"User-Agent": "MarketSignalsBot"},
        timeout=20
    )
    response.raise_for_status()

    candles = sorted(response.json(), key=lambda x: x[0])

    if len(candles) < 30:
        raise ValueError("Недостаточно рыночных данных")

    closes = [float(c[4]) for c in candles]

    ema9 = sum(closes[-9:]) / 9
    ema21 = sum(closes[-21:]) / 21

    changes = [
        closes[i] - closes[i - 1]
        for i in range(1, len(closes))
    ]

    gains = [max(x, 0) for x in changes[-14:]]
    losses = [max(-x, 0) for x in changes[-14:]]

    avg_gain = sum(gains) / 14
    avg_loss = sum(losses) / 14

    if avg_loss == 0:
        rsi = 100
    else:
        rsi = 100 - (100 / (1 + avg_gain / avg_loss))

    if ema9 > ema21 and rsi < 70:
        direction = "CALL 🟢"
    elif ema9 < ema21 and rsi > 30:
        direction = "PUT 🔴"
    else:
        direction = "НЕТ СИГНАЛА ⚪"

    return (
        f"📊 AI MARKET SIGNALS PRO\n\n"
        f"Актив: {symbol}\n"
        f"Таймфрейм: {interval}\n"
        f"Цена: {closes[-1]:.4f}\n"
        f"RSI: {rsi:.2f}\n"
        f"EMA 9: {ema9:.4f}\n"
        f"EMA 21: {ema21:.4f}\n\n"
        f"Сигнал: {direction}\n\n"
        f"⚠️ Это технический индикатор, "
        f"а не гарантия прибыльной сделки."
    )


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
    chat = message.get("chat", {})
    chat_id = chat.get("id")
    text = message.get("text", "").strip()

    if not chat_id:
        return "OK", 200

    try:
        if text == "/start":
            answer = (
                "Привет! 👋\n"
                "AI Market Signals PRO работает.\n\n"
                "Команда /signal — получить сигнал.\n"
                "Пример: /signal ETH-USD 15m"
            )

        elif text.startswith("/signal"):
            parts = text.split()
            symbol = parts[1].upper() if len(parts) > 1 else "BTC-USD"
            interval = parts[2] if len(parts) > 2 else "5m"
            answer = get_signal(symbol, interval)

        else:
            answer = "Используй /start или /signal"

        send_message(chat_id, answer)

    except Exception as error:
        print("ERROR:", repr(error))
        send_message(
            chat_id,
            "Не удалось получить рыночные данные. "
            "Попробуй позже или проверь название актива и таймфрейм."
        )

    return "OK", 200
