import os
import requests
from flask import Flask, request, jsonify

app = Flask(__name__)

BOT_TOKEN = os.environ["BOT_TOKEN"]
WEBHOOK_SECRET = os.environ["WEBHOOK_SECRET"]

COINBASE_URL = "https://api.exchange.coinbase.com"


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
        return "Неподдерживаемый таймфрейм."

    response = requests.get(
        f"{COINBASE_URL}/products/{symbol}/candles",
        params={"granularity": intervals[interval]},
        headers={"User-Agent": "AI-Market-Signals"},
        timeout=20
    )
    response.raise_for_status()

    candles = sorted(response.json(), key=lambda x: x[0])
    closes = [float(c[4]) for c in candles]

    if len(closes) < 30:
        return "Недостаточно рыночных данных."

    def calculate_ema(values, period):
        multiplier = 2 / (period + 1)
        ema = sum(values[:period]) / period

        for price in values[period:]:
            ema = (price - ema) * multiplier + ema

        return ema

    ema9 = calculate_ema(closes, 9)
    ema21 = calculate_ema(closes, 21)

    changes = [
        closes[i] - closes[i - 1]
        for i in range(1, len(closes))
    ]

    gains = [max(change, 0) for change in changes[-14:]]
    losses = [max(-change, 0) for change in changes[-14:]]

    avg_gain = sum(gains) / 14
    avg_loss = sum(losses) / 14

    if avg_loss == 0:
        rsi = 100
    else:
        rsi = 100 - (100 / (1 + avg_gain / avg_loss))

    price = closes[-1]

    if price > ema9 > ema21 and rsi < 70:
        signal = "CALL 🟢"
    elif price < ema9 < ema21 and rsi > 30:
        signal = "PUT 🔴"
    else:
        signal = "НЕТ СИГНАЛА ⚪"

    return (
        "📊 AI MARKET SIGNALS PRO\n\n"
        f"Актив: {symbol}\n"
        f"Таймфрейм: {interval}\n"
        f"Цена: {price:.5f}\n"
        f"RSI: {rsi:.2f}\n"
        f"EMA 9: {ema9:.5f}\n"
        f"EMA 21: {ema21:.5f}\n\n"
        f"Сигнал: {signal}\n\n"
        "⚠️ Это технический индикатор, "
        "а не гарантия прибыльной сделки."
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
    chat_id = message.get("chat", {}).get("id")
    text = message.get("text", "").strip()

    if not chat_id:
        return "OK", 200

    try:
        if text == "/start":
            answer = (
                "Привет! 👋\n"
                "AI Market Signals PRO работает.\n\n"
                "Команды:\n"
                "/signal — BTC-USD, таймфрейм 5m\n"
                "/signal ETH-USD 15m — Ethereum"
            )

        elif text.startswith("/signal"):
            parts = text.split()
            symbol = parts[1].upper() if len(parts) > 1 else "BTC-USD"
            interval = parts[2] if len(parts) > 2 else "5m"
            answer = get_signal(symbol, interval)

        else:
            answer = "Используй /start или /signal"

        url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"

        requests.post(
            url,
            json={"chat_id": chat_id, "text": answer},
            timeout=20
        ).raise_for_status()

    except Exception as error:
        print("TELEGRAM ERROR:", repr(error))

        requests.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
            json={
                "chat_id": chat_id,
                "text": "Не удалось получить сигнал. Попробуй позже."
            },
            timeout=20
        ).raise_for_status()

    return "OK", 200
