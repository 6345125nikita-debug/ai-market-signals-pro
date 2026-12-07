import os
import logging
import requests
from flask import Flask, request, jsonify

# Render environment variables:
# BOT_TOKEN, WEBHOOK_SECRET, TWELVE_DATA_API_KEY
BOT_TOKEN = os.environ["BOT_TOKEN"]
WEBHOOK_SECRET = os.environ["WEBHOOK_SECRET"]
TWELVE_DATA_API_KEY = os.environ["TWELVE_DATA_API_KEY"]

TWELVE_DATA_URL = "https://api.twelvedata.com/time_series"
TELEGRAM_URL = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"

app = Flask(__name__)
logging.basicConfig(level=logging.INFO)

PAIRS = {
    "EUR/USD": "EUR/USD", "EURUSD": "EUR/USD",
    "GBP/USD": "GBP/USD", "GBPUSD": "GBP/USD",
    "USD/JPY": "USD/JPY", "USDJPY": "USD/JPY",
    "EUR/JPY": "EUR/JPY", "EURJPY": "EUR/JPY",
    "AUD/USD": "AUD/USD", "AUDUSD": "AUD/USD",
    "USD/CHF": "USD/CHF", "USDCHF": "USD/CHF",
    "GBP/JPY": "GBP/JPY", "GBPJPY": "GBP/JPY",
}
TIMEFRAMES = {"5m": "5min", "15m": "15min", "1h": "1h"}


def fetch_candles(symbol, interval, outputsize=120):
    response = requests.get(
        TWELVE_DATA_URL,
        params={
            "symbol": symbol,
            "interval": interval,
            "outputsize": outputsize,
            "apikey": TWELVE_DATA_API_KEY,
        },
        timeout=20,
    )
    response.raise_for_status()
    payload = response.json()
    if "values" not in payload:
        message = payload.get("message") or payload.get("code") or str(payload)
        raise RuntimeError(f"Twelve Data: {message}")

    # API returns newest candles first; indicators need oldest first.
    values = list(reversed(payload["values"]))
    closes = []
    for candle in values:
        try:
            closes.append(float(candle["close"]))
        except (KeyError, TypeError, ValueError):
            continue
    if len(closes) < 30:
        raise RuntimeError(f"Недостаточно свечей: получено {len(closes)}.")
    return closes, values[-1].get("datetime", "неизвестно")


def ema(values, period):
    result = sum(values[:period]) / period
    multiplier = 2 / (period + 1)
    for price in values[period:]:
        result = (price - result) * multiplier + result
    return result


def rsi(values, period=14):
    changes = [values[i] - values[i - 1] for i in range(1, len(values))]
    recent = changes[-period:]
    gains = [max(change, 0) for change in recent]
    losses = [max(-change, 0) for change in recent]
    average_gain = sum(gains) / period
    average_loss = sum(losses) / period
    if average_loss == 0:
        return 100.0 if average_gain > 0 else 50.0
    strength = average_gain / average_loss
    return 100 - (100 / (1 + strength))


def get_signal(symbol="EUR/USD", timeframe="5m"):
    if timeframe not in TIMEFRAMES:
        raise ValueError("Таймфрейм должен быть 5m, 15m или 1h.")
    candles, candle_time = fetch_candles(symbol, TIMEFRAMES[timeframe])
    price = candles[-1]
    ema9 = ema(candles, 9)
    ema21 = ema(candles, 21)
    rsi_value = rsi(candles, 14)

    if ema9 > ema21 and rsi_value >= 50:
        signal = "CALL 🟢"
    elif ema9 < ema21 and rsi_value <= 50:
        signal = "PUT 🔴"
    else:
        signal = "NO SIGNAL ⚪"

    return (
        f"📊 Forex: {symbol}\n"
        f"Таймфрейм: {timeframe}\n"
        f"Время свечи: {candle_time}\n\n"
        f"Цена закрытия: {price:.5f}\n"
        f"RSI 14: {rsi_value:.2f}\n"
        f"EMA 9: {ema9:.5f}\n"
        f"EMA 21: {ema21:.5f}\n\n"
        f"Сигнал: {signal}\n\n"
        "Источник: Twelve Data. Сигнал не гарантирует результат."
    )


def send_telegram_message(chat_id, text):
    response = requests.post(
        TELEGRAM_URL,
        json={"chat_id": chat_id, "text": text},
        timeout=20,
    )
    response.raise_for_status()


def handle_message(message):
    chat_id = message.get("chat", {}).get("id")
    text = (message.get("text") or "").strip()
    if not chat_id or not text:
        return

    parts = text.split()
    command = parts[0].split("@")[0].lower()

    if command == "/start":
        send_telegram_message(
            chat_id,
            "Привет! 👋\nAI Market Signals PRO — Forex.\n\n"
            "Команды:\n"
            "/signal — EUR/USD, 5m\n"
            "/signal GBP/USD 15m\n"
            "/signal USD/JPY 1h\n\n"
            "Пары: EUR/USD, GBP/USD, USD/JPY, EUR/JPY, "
            "AUD/USD, USD/CHF, GBP/JPY.",
        )
        return

    if command == "/signal":
        symbol = "EUR/USD"
        timeframe = "5m"
        if len(parts) >= 2:
            symbol = PAIRS.get(parts[1].upper())
            if not symbol:
                send_telegram_message(
                    chat_id, "Неизвестная пара. Пример: /signal EUR/USD 5m"
                )
                return
        if len(parts) >= 3:
            timeframe = parts[2].lower()
        if timeframe not in TIMEFRAMES:
            send_telegram_message(
                chat_id, "Неверный таймфрейм. Используй 5m, 15m или 1h."
            )
            return
        try:
            result = get_signal(symbol, timeframe)
        except Exception as error:
            logging.exception("Signal calculation failed")
            result = f"Не удалось получить Forex-данные. Причина: {str(error)[:350]}"
        send_telegram_message(chat_id, result)
        return

    send_telegram_message(chat_id, "Неизвестная команда. Напиши /start.")


@app.get("/")
def health():
    return jsonify({"service": "AI Market Signals PRO", "status": "ok"})


@app.post("/telegram")
def telegram_webhook():
    supplied_secret = request.headers.get(
        "X-Telegram-Bot-Api-Secret-Token", ""
    )
    if supplied_secret != WEBHOOK_SECRET:
        return jsonify({"ok": False, "error": "unauthorized"}), 403

    update = request.get_json(silent=True) or {}
    message = update.get("message") or update.get("edited_message")
    if message:
        try:
            handle_message(message)
        except Exception:
            logging.exception("Telegram update handling failed")
    return jsonify({"ok": True})


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "10000"))
    app.run(host="0.0.0.0", port=port)
