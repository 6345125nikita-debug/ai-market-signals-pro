import os
import logging
import requests
from flask import Flask, request, jsonify

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("market-bot")

TOKEN = os.environ.get("BOT_TOKEN", "").strip()
WEBHOOK_SECRET = os.environ.get("WEBHOOK_SECRET", "").strip()
TELEGRAM_API = f"https://api.telegram.org/bot{TOKEN}"
BINANCE_API = "https://api.binance.com"

app = Flask(__name__)

def tg_send(chat_id, text):
    if not TOKEN:
        log.error("BOT_TOKEN is not configured")
        return
    try:
        requests.post(
            f"{TELEGRAM_API}/sendMessage",
            json={"chat_id": chat_id, "text": text},
            timeout=15,
        ).raise_for_status()
    except requests.RequestException:
        log.exception("Telegram sendMessage failed")

def candles(symbol="BTCUSDT", interval="5m", limit=120):
    r = requests.get(
        f"{BINANCE_API}/api/v3/klines",
        params={"symbol": symbol.upper(), "interval": interval, "limit": limit},
        timeout=15,
    )
    r.raise_for_status()
    return [float(row[4]) for row in r.json()]

def ema(values, period):
    alpha = 2 / (period + 1)
    result = values[0]
    for value in values[1:]:
        result = alpha * value + (1 - alpha) * result
    return result

def rsi(values, period=14):
    changes = [values[i] - values[i-1] for i in range(1, len(values))]
    gains = [max(x, 0) for x in changes[-period:]]
    losses = [max(-x, 0) for x in changes[-period:]]
    avg_gain = sum(gains) / period
    avg_loss = sum(losses) / period
    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    return 100 - 100 / (1 + rs)

def analyze(symbol="BTCUSDT", interval="5m"):
    prices = candles(symbol, interval)
    if len(prices) < 60:
        raise ValueError("Недостаточно данных для анализа")
    fast = ema(prices[-60:], 9)
    slow = ema(prices[-60:], 21)
    strength = rsi(prices)
    last = prices[-1]

    score = 0
    score += 1 if fast > slow else -1
    score += 1 if last > fast else -1
    score += 1 if strength < 45 else (-1 if strength > 55 else 0)

    if score >= 2:
        direction = "CALL / вверх 🟢"
    elif score <= -2:
        direction = "PUT / вниз 🔴"
    else:
        direction = "НЕТ СИГНАЛА / ожидание ⚪"

    return (
        f"📊 {symbol.upper()} · {interval}\n"
        f"Цена: {last:.6g}\n"
        f"RSI(14): {strength:.1f}\n"
        f"EMA 9: {fast:.6g}\n"
        f"EMA 21: {slow:.6g}\n\n"
        f"Результат: {direction}\n"
        f"Оценка совпадений: {abs(score)}/3\n\n"
        "Это технический учебный сигнал, не гарантия результата. "
        "Данные Binance не являются котировками BinoDex или OTC."
    )

def handle_message(message):
    chat = message.get("chat", {}).get("id")
    text = (message.get("text") or "").strip()
    if not chat:
        return
    if text in ("/start", "/help"):
        tg_send(chat,
            "🤖 AI Market Signals PRO — тестовая версия\n\n"
            "Команды:\n"
            "/signal — анализ BTCUSDT на 5m\n"
            "/signal ETHUSDT 15m — анализ выбранной пары и таймфрейма\n\n"
            "Пока доступны только спотовые криптоданные Binance. "
            "Опционы, Forex и OTC не подключены."
        )
    elif text.startswith("/signal"):
        parts = text.split()
        symbol = parts[1].upper() if len(parts) > 1 else "BTCUSDT"
        interval = parts[2] if len(parts) > 2 else "5m"
        allowed = {"1m", "5m", "15m", "30m", "1h", "4h"}
        if interval not in allowed:
            tg_send(chat, "Таймфрейм: 1m, 5m, 15m, 30m, 1h или 4h.")
            return
        try:
            tg_send(chat, analyze(symbol, interval))
        except Exception as exc:
            log.exception("Analysis failed")
            tg_send(chat, f"Не удалось получить данные или выполнить анализ: {exc}")
    else:
        tg_send(chat, "Напиши /start для списка команд.")

@app.get("/")
def home():
    return jsonify({"status": "ok", "service": "AI Market Signals PRO", "mode": "webhook"})

@app.post("/telegram")
def telegram_webhook():
    if WEBHOOK_SECRET:
        supplied = request.headers.get("X-Telegram-Bot-Api-Secret-Token", "")
        if supplied != WEBHOOK_SECRET:
            return "forbidden", 403
    update = request.get_json(silent=True) or {}
    message = update.get("message") or update.get("edited_message")
    if message:
        handle_message(message)
    return "ok", 200

if __name__ == "__main__":
    port = int(os.environ.get("PORT", "10000"))
    app.run(host="0.0.0.0", port=port)
