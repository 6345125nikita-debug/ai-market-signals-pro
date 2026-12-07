import os
import time
import logging
import threading
from datetime import datetime
from zoneinfo import ZoneInfo

import requests
from flask import Flask, request

# ============================================================
# AI Market Signals PRO — Twelve Data + Telegram
# ============================================================

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "").strip()
TWELVE_DATA_API_KEY = os.getenv("TWELVE_DATA_API_KEY", "").strip()

TELEGRAM_API = f"https://api.telegram.org/bot{BOT_TOKEN}"
TWELVE_DATA_URL = "https://api.twelvedata.com/time_series"
MOSCOW_TZ = ZoneInfo("Europe/Moscow")

# 21 API requests per full scan (7 pairs x 3 timeframes).
# 3600 seconds is a conservative default for limited API quotas.
SCAN_INTERVAL_SECONDS = int(os.getenv("SCAN_INTERVAL_SECONDS", "300"))
REQUEST_GAP_SECONDS = float(os.getenv("REQUEST_GAP_SECONDS", "1"))
ALERT_COOLDOWN_SECONDS = int(os.getenv("ALERT_COOLDOWN_SECONDS", "14400"))

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("ai-market-signals-pro")
app = Flask(__name__)

PAIRS = [
    "EUR/USD", "GBP/USD", "USD/JPY", "EUR/JPY",
    "AUD/USD", "USD/CHF", "GBP/JPY",
]
PAIR_ALIASES = {
    pair.replace("/", ""): pair for pair in PAIRS
}
TIMEFRAMES = {"5m": "5min", "15m": "15min", "1h": "1h"}

# In-memory alert state. It resets when the Render service restarts.
last_alert = {}
last_alert_time = {}
scan_lock = threading.Lock()
scheduler_started = False
scheduler_lock = threading.Lock()


def moscow_now():
    return datetime.now(MOSCOW_TZ)


def telegram_send(chat_id, text):
    if not BOT_TOKEN:
        logger.error("BOT_TOKEN is missing")
        return False
    try:
        response = requests.post(
            f"{TELEGRAM_API}/sendMessage",
            json={"chat_id": chat_id, "text": text},
            timeout=20,
        )
        response.raise_for_status()
        return True
    except requests.RequestException:
        logger.exception("Telegram sendMessage failed")
        return False


def telegram_broadcast(text):
    # Notify every chat that has interacted with the bot.
    # Chat IDs are kept in memory and are lost on service restart.
    for chat_id in list(subscribers):
        telegram_send(chat_id, text)


subscribers = set()


def fetch_candles(symbol, interval, outputsize=120):
    if not TWELVE_DATA_API_KEY:
        raise RuntimeError("Не задан TWELVE_DATA_API_KEY в Render.")

    params = {
        "symbol": symbol,
        "interval": interval,
        "outputsize": outputsize,
        "timezone": "Europe/Moscow",
        "apikey": TWELVE_DATA_API_KEY,
        "format": "JSON",
    }
    response = requests.get(TWELVE_DATA_URL, params=params, timeout=30)
    response.raise_for_status()
    payload = response.json()

    if "values" not in payload:
        detail = payload.get("message") or payload.get("code") or str(payload)
        raise RuntimeError(f"Twelve Data: {detail}")

    # API returns newest-first; process chronologically.
    candles = list(reversed(payload["values"]))
    closes, candle_times = [], []
    for candle in candles:
        try:
            closes.append(float(candle["close"]))
            candle_times.append(candle.get("datetime", ""))
        except (KeyError, TypeError, ValueError):
            continue

    if len(closes) < 30:
        raise RuntimeError("Недостаточно свечей для расчёта.")
    return closes, candle_times[-1] if candle_times else "неизвестно"


def ema(values, period):
    if len(values) < period:
        raise ValueError("Недостаточно данных для EMA.")
    value = sum(values[:period]) / period
    multiplier = 2 / (period + 1)
    for item in values[period:]:
        value = (item - value) * multiplier + value
    return value


def rsi(values, period=14):
    if len(values) < period + 1:
        raise ValueError("Недостаточно данных для RSI.")
    changes = [
        values[i] - values[i - 1]
        for i in range(len(values) - period, len(values))
    ]
    gains = [max(change, 0) for change in changes]
    losses = [max(-change, 0) for change in changes]
    avg_gain = sum(gains) / period
    avg_loss = sum(losses) / period
    if avg_loss == 0:
        return 100.0 if avg_gain > 0 else 50.0
    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))


def analyze(values):
    e9 = ema(values, 9)
    e21 = ema(values, 21)
    return {
        "price": values[-1],
        "ema9": e9,
        "ema21": e21,
        "rsi": rsi(values, 14),
        "previous_price": values[-2],
        "previous_ema9": ema(values[:-1], 9),
    }


def direction(data):
    if data["ema9"] > data["ema21"]:
        return "CALL"
    if data["ema9"] < data["ema21"]:
        return "PUT"
    return "FLAT"


def evaluate_pair(symbol, include_details=True):
    # Main entry timeframe is 5m; 15m and 1h must confirm its direction.
    data = {}
    times = {}
    for label, interval in (("5m", "5min"), ("15m", "15min"), ("1h", "1h")):
        values, candle_time = fetch_candles(symbol, interval)
        data[label] = analyze(values)
        times[label] = candle_time
        time.sleep(REQUEST_GAP_SECONDS)

    d5, d15, d1h = direction(data["5m"]), direction(data["15m"]), direction(data["1h"])
    signal = d5 if d5 in ("CALL", "PUT") and d5 == d15 == d1h else "NO SIGNAL"
    reasons = []

    # False-signal filters: avoid overbought/oversold entries,
    # require price and short EMA momentum to support the direction.
    main = data["5m"]
    if signal == "CALL":
        if main["rsi"] >= 70:
            reasons.append("RSI показывает перекупленность")
        if main["rsi"] < 50:
            reasons.append("RSI не подтверждает рост")
        if main["price"] <= main["ema9"]:
            reasons.append("цена ниже EMA 9")
        if main["ema9"] <= main["previous_ema9"]:
            reasons.append("EMA 9 не растёт")
    elif signal == "PUT":
        if main["rsi"] <= 30:
            reasons.append("RSI показывает перепроданность")
        if main["rsi"] > 50:
            reasons.append("RSI не подтверждает снижение")
        if main["price"] >= main["ema9"]:
            reasons.append("цена выше EMA 9")
        if main["ema9"] >= main["previous_ema9"]:
            reasons.append("EMA 9 не снижается")

    if signal == "NO SIGNAL":
        reasons.append("тренд 5m, 15m и 1h не совпадает")
    if reasons:
        signal = "NO SIGNAL"

    # Transparent heuristic score, not a probability of success.
    score = 0
    if d5 == d15 == d1h and d5 in ("CALL", "PUT"):
        score += 40
    if signal in ("CALL", "PUT"):
        score += 20
    if signal == "CALL" and 50 <= main["rsi"] < 65:
        score += 15
    elif signal == "PUT" and 35 < main["rsi"] <= 50:
        score += 15
    if signal == "CALL" and main["price"] > main["ema9"]:
        score += 10
    elif signal == "PUT" and main["price"] < main["ema9"]:
        score += 10
    if signal == "CALL" and main["ema9"] > main["previous_ema9"]:
        score += 15
    elif signal == "PUT" and main["ema9"] < main["previous_ema9"]:
        score += 15

    strength = (
        "Сильный" if score >= 80 else
        "Средний" if score >= 60 else
        "Слабый"
    )
    if signal == "NO SIGNAL":
        strength = "Нет подтверждённого сигнала"

    result = {
        "symbol": symbol,
        "signal": signal,
        "score": score,
        "strength": strength,
        "reason": "; ".join(reasons),
        "data": data,
        "times": times,
    }
    return result


def render_result(result):
    symbol = result["symbol"]
    data = result["data"]
    main = data["5m"]
    icon = "🟢" if result["signal"] == "CALL" else "🔴" if result["signal"] == "PUT" else "⚪"
    generated = moscow_now().strftime("%Y-%m-%d %H:%M:%S")
    reason = f"\nФильтр: {result['reason']}" if result["reason"] else ""

    return (
        f"📊 {symbol}\n"
        f"Сигнал: {result['signal']} {icon}\n"
        f"Сила: {result['strength']} ({result['score']}/100)\n\n"
        f"RSI 14 (5m): {main['rsi']:.2f}\n"
        f"EMA 9 (5m): {main['ema9']:.5f}\n"
        f"EMA 21 (5m): {main['ema21']:.5f}\n"
        f"Тренд 15m: {direction(data['15m'])}\n"
        f"Тренд 1h: {direction(data['1h'])}\n\n"
        f"Свеча 5m (Москва): {result['times']['5m']}\n"
        f"Свеча 15m (Москва): {result['times']['15m']}\n"
        f"Свеча 1h (Москва): {result['times']['1h']}\n"
        f"Расчёт (Москва): {generated}"
        f"{reason}\n\n"
        "Оценка силы — технический балл, не вероятность прибыльной сделки.\n"
        "Источник: Twelve Data. Сигнал не гарантирует результат."
    )


def scan_all_pairs():
    results = []
    if not scan_lock.acquire(blocking=False):
        return ["Сканирование уже выполняется."]
    try:
        for symbol in PAIRS:
            try:
                result = evaluate_pair(symbol)
                results.append(result)
            except Exception as exc:
                logger.exception("Scan failed for %s", symbol)
                results.append({
                    "symbol": symbol,
                    "signal": "ERROR",
                    "score": 0,
                    "strength": "Нет данных",
                    "reason": str(exc),
                })
        return results
    finally:
        scan_lock.release()


def notify_new_signals(results):
    now = time.time()
    for result in results:
        signal = result.get("signal")
        if signal not in ("CALL", "PUT"):
            continue
        symbol = result["symbol"]
        key = (symbol, signal)
        previous = last_alert.get(symbol)
        cooldown_ok = now - last_alert_time.get(key, 0) >= ALERT_COOLDOWN_SECONDS
        if previous != signal and cooldown_ok:
            message = "🚨 НОВЫЙ СИГНАЛ\n\n" + render_result(result)
            telegram_broadcast(message)
            last_alert[symbol] = signal
            last_alert_time[key] = now
        elif previous != signal:
            last_alert[symbol] = signal


def scheduler_loop():
    logger.info("Automatic scanner started; interval=%s seconds", SCAN_INTERVAL_SECONDS)
    # Delay first scan slightly so the web process can finish starting.
    time.sleep(20)
    while True:
        started = time.time()
        try:
            results = scan_all_pairs()
            notify_new_signals(results)
        except Exception:
            logger.exception("Automatic scan cycle failed")
        elapsed = time.time() - started
        time.sleep(max(30, SCAN_INTERVAL_SECONDS - elapsed))


def start_scheduler_once():
    global scheduler_started
    with scheduler_lock:
        if scheduler_started:
            return
        scheduler_started = True
        thread = threading.Thread(target=scheduler_loop, daemon=True, name="market-scanner")
        thread.start()


@app.route("/", methods=["GET"])
def health():
    start_scheduler_once()
    return {
        "status": "ok",
        "service": "AI Market Signals PRO",
        "source": "Twelve Data",
        "timezone": "Europe/Moscow",
        "pairs": PAIRS,
        "automatic_scan_interval_seconds": SCAN_INTERVAL_SECONDS,
    }


@app.route("/telegram", methods=["POST"])
def telegram_webhook():
    if WEBHOOK_SECRET:
        supplied = request.headers.get("X-Telegram-Bot-Api-Secret-Token", "")
        if supplied != WEBHOOK_SECRET:
            return "Unauthorized", 401

    start_scheduler_once()
    update = request.get_json(silent=True) or {}
    message = update.get("message") or update.get("edited_message")
    if not message:
        return "ok", 200

    chat_id = (message.get("chat") or {}).get("id")
    text = (message.get("text") or "").strip()
    if not chat_id:
        return "ok", 200
    subscribers.add(chat_id)

    if text.lower().startswith(("/start", "/help")):
        telegram_send(
            chat_id,
            "🤖 AI Market Signals PRO\n\n"
            "Команды:\n"
            "/signal EUR/USD — анализ одной пары\n"
            "/scan — анализ всех 7 пар\n\n"
            "Пары: " + ", ".join(PAIRS) + "\n"
            "Автопроверка включена; уведомления приходят при появлении нового CALL/PUT.\n"
            "Время — московское."
        )
        return "ok", 200

    if text.lower().startswith("/scan"):
        telegram_send(chat_id, "⏳ Запускаю анализ всех 7 пар. Это займёт несколько минут.")
        results = scan_all_pairs()
        for result in results:
            if result.get("signal") == "ERROR":
                telegram_send(chat_id, f"⚠️ {result['symbol']}: {result['reason']}")
            else:
                telegram_send(chat_id, render_result(result))
        return "ok", 200

    if text.lower().startswith("/signal"):
        parts = text.split()
        if len(parts) < 2:
            telegram_send(chat_id, "Формат: /signal EUR/USD")
            return "ok", 200
        pair_key = parts[1].upper().replace("/", "")
        symbol = PAIR_ALIASES.get(pair_key)
        if not symbol:
            telegram_send(chat_id, "Неизвестная пара. Доступно: " + ", ".join(PAIRS))
            return "ok", 200
        telegram_send(chat_id, "⏳ Анализирую " + symbol + " по 5m, 15m и 1h...")
        try:
            result = evaluate_pair(symbol)
            telegram_send(chat_id, render_result(result))
        except Exception as exc:
            logger.exception("Manual signal failed")
            telegram_send(chat_id, f"Не удалось получить анализ: {exc}")
        return "ok", 200

    telegram_send(chat_id, "Команды: /start, /signal EUR/USD, /scan")
    return "ok", 200


if __name__ == "__main__":
    start_scheduler_once()
    port = int(os.getenv("PORT", "10000"))
    app.run(host="0.0.0.0", port=port)
