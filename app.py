import os
import time
import logging
import threading
import sqlite3
import json
from collections import deque, defaultdict
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import requests
from flask import Flask, request, jsonify, render_template

# ============================================================
# AI Market Signals PRO v6
# Flask + Gunicorn + Telegram + Twelve Data
# ============================================================

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "").strip()
TWELVE_DATA_API_KEY = os.getenv("TWELVE_DATA_API_KEY", "").strip()

TELEGRAM_API = f"https://api.telegram.org/bot{BOT_TOKEN}"
TWELVE_DATA_URL = "https://api.twelvedata.com/time_series"
MOSCOW_TZ = ZoneInfo("Europe/Moscow")

API_LIMIT_PER_MINUTE = int(os.getenv("API_LIMIT_PER_MINUTE", "8"))
API_RESERVE = int(os.getenv("API_RESERVE", "1"))
API_SAFE_LIMIT = max(1, API_LIMIT_PER_MINUTE - API_RESERVE)
REQUEST_TIMEOUT = int(os.getenv("REQUEST_TIMEOUT", "25"))
WATCHER_MIN_INTERVAL = int(os.getenv("WATCHER_MIN_INTERVAL", "60"))
SIGNAL_SCORE_MINIMUM = max(70, int(os.getenv("SIGNAL_SCORE_MINIMUM", "70")))
ALERT_COOLDOWN_SECONDS = int(os.getenv("ALERT_COOLDOWN_SECONDS", "0"))
RESULT_HORIZON_CANDLES = 3
SCANNER_INTERVAL_SECONDS = int(os.getenv("SCANNER_INTERVAL_SECONDS", "60"))
SIGNAL_LEAD_SECONDS = int(os.getenv("SIGNAL_LEAD_SECONDS", "45"))
EXPIRATIONS_MINUTES = (1, 3, 5)
DB_PATH = os.getenv("DB_PATH", "market_signals.sqlite3")

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("ai-market-signals-pro")
app = Flask(__name__)

PAIRS = [
    "EUR/USD", "GBP/USD", "USD/JPY", "EUR/JPY",
    "AUD/USD", "USD/CHF", "GBP/JPY"
]
PAIR_ALIASES = {pair.replace("/", ""): pair for pair in PAIRS}

# Twelve Data's documented interval names.
TIMEFRAMES = {
    "1m": {"api": "1min", "seconds": 60, "label": "1 минута"},
    "5m": {"api": "5min", "seconds": 300, "label": "5 минут"},
    "15m": {"api": "15min", "seconds": 900, "label": "15 минут"},
    "30m": {"api": "30min", "seconds": 1800, "label": "30 минут"},
    "1h": {"api": "1h", "seconds": 3600, "label": "1 час"},
}
# A higher timeframe is used as an additional trend confirmation.
CONFIRMATION_INTERVAL = {
    "1m": "5min", "5m": "15min", "15m": "30min",
    "30m": "1h", "1h": "4h"
}
CONFIRMATION_SECONDS = {
    "1m": 300, "5m": 900, "15m": 1800, "30m": 3600, "1h": 14400
}

# Runtime state is intentionally in memory. Render Free may restart/sleep,
# so subscriptions and statistics can reset after a restart/deploy.
subscriptions = {}       # chat_id -> {symbol, timeframe, next_run, last_candle}
pending_pair = {}        # chat_id -> symbol
pending_outcomes = []    # signal results waiting for 3 later candles
stats = {
    "call": 0, "put": 0, "win": 0, "loss": 0, "draw": 0,
    "by_pair": defaultdict(lambda: {"call": 0, "put": 0, "win": 0, "loss": 0, "draw": 0}),
    "by_timeframe": defaultdict(lambda: {"call": 0, "put": 0, "win": 0, "loss": 0, "draw": 0}),
}
api_request_times = deque()
api_lock = threading.Lock()
state_lock = threading.RLock()
scheduler_started = False
scheduler_lock = threading.Lock()
session = requests.Session()
scanner_subscribers = set()
scanner_thread_started = False
scanner_thread_lock = threading.Lock()
db_lock = threading.RLock()

# Web dashboard runtime state. Values are populated only by successful market-data analysis.
WEB_SCANNER_ENABLED = os.getenv("WEB_SCANNER_ENABLED", "true").strip().lower() in ("1", "true", "yes", "on")
dashboard_lock = threading.RLock()
dashboard_pairs = {}
scanner_last_started = None
scanner_last_finished = None
scanner_last_error = None
scanner_last_success = None



def moscow_now():
    return datetime.now(MOSCOW_TZ)


def fmt_time(value=None):
    value = value or moscow_now()
    return value.strftime("%d.%m.%Y %H:%M:%S")


def telegram_send(chat_id, text, reply_markup=None):
    if not BOT_TOKEN:
        logger.error("BOT_TOKEN is missing")
        return False
    payload = {"chat_id": chat_id, "text": text}
    if reply_markup:
        payload["reply_markup"] = reply_markup
    try:
        response = session.post(f"{TELEGRAM_API}/sendMessage", json=payload, timeout=20)
        response.raise_for_status()
        data = response.json()
        if not data.get("ok", False):
            logger.error("Telegram API error: %s", data)
            return False
        return True
    except requests.RequestException:
        logger.exception("Telegram sendMessage failed")
        return False


def answer_callback(callback_id, text="Принято"):
    try:
        session.post(
            f"{TELEGRAM_API}/answerCallbackQuery",
            json={"callback_query_id": callback_id, "text": text[:180]},
            timeout=15
        ).raise_for_status()
    except requests.RequestException:
        logger.exception("Could not answer callback query")


def api_usage_snapshot():
    now = time.time()
    with api_lock:
        while api_request_times and now - api_request_times[0] >= 60:
            api_request_times.popleft()
        used = len(api_request_times)
    remaining = max(0, API_LIMIT_PER_MINUTE - used)
    safe_remaining = max(0, API_SAFE_LIMIT - used)
    return used, remaining, safe_remaining


def api_usage_text():
    used, remaining, safe_remaining = api_usage_snapshot()
    return (
        "📡 СЧЁТЧИК TWELVE DATA\n"
        f"Запросов бота за последние 60 секунд: {used}\n"
        f"Остаток до лимита {API_LIMIT_PER_MINUTE}: {remaining}\n"
        f"Доступно с резервом {API_RESERVE}: {safe_remaining}\n\n"
        "Счётчик учитывает запросы этого экземпляра бота. Он не видит "
        "ручные запросы и другие приложения, использующие тот же API-ключ."
    )


def reserve_api_credit():
    """Wait for a safe slot. Every outgoing time_series request is counted."""
    while True:
        now = time.time()
        with api_lock:
            while api_request_times and now - api_request_times[0] >= 60:
                api_request_times.popleft()
            if len(api_request_times) < API_SAFE_LIMIT:
                api_request_times.append(now)
                return
            wait_for = max(1.0, 60 - (now - api_request_times[0]) + 0.2)
        time.sleep(min(wait_for, 15))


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
    reserve_api_credit()
    try:
        response = session.get(TWELVE_DATA_URL, params=params, timeout=REQUEST_TIMEOUT)
        if response.status_code == 429:
            logger.warning("Twelve Data returned HTTP 429; backing off.")
            time.sleep(20)
            raise RuntimeError("Twelve Data временно ограничил запросы (429). Повтори позже.")
        response.raise_for_status()
        payload = response.json()
    except requests.RequestException as exc:
        raise RuntimeError(f"Ошибка соединения с Twelve Data: {exc}") from exc

    if "values" not in payload:
        detail = payload.get("message") or payload.get("code") or str(payload)
        if str(payload.get("code", "")) == "429":
            time.sleep(20)
        raise RuntimeError(f"Twelve Data: {detail}")

    candles = list(reversed(payload["values"]))
    parsed = []
    for candle in candles:
        try:
            parsed.append({
                "open": float(candle["open"]),
                "high": float(candle["high"]),
                "low": float(candle["low"]),
                "close": float(candle["close"]),
                "time": candle.get("datetime", "")
            })
        except (KeyError, TypeError, ValueError):
            continue
    if len(parsed) < 40:
        raise RuntimeError("Twelve Data вернул недостаточно свечей для анализа.")
    return parsed


def ema(values, period):
    if len(values) < period:
        raise ValueError(f"Недостаточно данных для EMA {period}.")
    value = sum(values[:period]) / period
    multiplier = 2.0 / (period + 1)
    for item in values[period:]:
        value = (item - value) * multiplier + value
    return value


def rsi(values, period=14):
    if len(values) < period + 1:
        raise ValueError("Недостаточно данных для RSI.")
    changes = [values[i] - values[i - 1] for i in range(len(values) - period, len(values))]
    gains = sum(max(x, 0) for x in changes) / period
    losses = sum(max(-x, 0) for x in changes) / period
    if losses == 0:
        return 100.0 if gains > 0 else 50.0
    return 100 - 100 / (1 + gains / losses)


def macd(values):
    if len(values) < 35:
        raise ValueError("Недостаточно данных для MACD.")
    # Calculate MACD series to produce a signal line.
    fast, slow = [], []
    for end in range(26, len(values) + 1):
        segment = values[:end]
        fast.append(ema(segment, 12))
        slow.append(ema(segment, 26))
    line = [a - b for a, b in zip(fast, slow)]
    signal_line = ema(line, 9) if len(line) >= 9 else line[-1]
    return line[-1], signal_line, line[-1] - signal_line


def adx(candles, period=14):
    if len(candles) < period * 2 + 2:
        raise ValueError("Недостаточно данных для ADX.")
    trs, plus_dm, minus_dm = [], [], []
    for i in range(1, len(candles)):
        cur, prev = candles[i], candles[i - 1]
        up = cur["high"] - prev["high"]
        down = prev["low"] - cur["low"]
        plus_dm.append(up if up > down and up > 0 else 0.0)
        minus_dm.append(down if down > up and down > 0 else 0.0)
        trs.append(max(
            cur["high"] - cur["low"],
            abs(cur["high"] - prev["close"]),
            abs(cur["low"] - prev["close"])
        ))
    dx_values = []
    for end in range(period, len(trs) + 1):
        tr_sum = sum(trs[end - period:end])
        if tr_sum <= 0:
            dx_values.append(0.0)
            continue
        pdi = 100 * sum(plus_dm[end - period:end]) / tr_sum
        mdi = 100 * sum(minus_dm[end - period:end]) / tr_sum
        denom = pdi + mdi
        dx_values.append(100 * abs(pdi - mdi) / denom if denom else 0.0)
    if len(dx_values) < period:
        raise ValueError("Недостаточно данных для ADX.")
    return sum(dx_values[-period:]) / period


def analyze(candles):
    closes = [c["close"] for c in candles]
    return {
        "price": closes[-1],
        "previous_price": closes[-2],
        "ema9": ema(closes, 9),
        "ema21": ema(closes, 21),
        "ema50": ema(closes, 50),
        "previous_ema9": ema(closes[:-1], 9),
        "rsi": rsi(closes, 14),
        "macd": macd(closes),
        "adx": adx(candles, 14),
        "candle_time": candles[-1]["time"],
    }


def raw_direction(data):
    if data["ema9"] > data["ema21"]:
        return "CALL"
    if data["ema9"] < data["ema21"]:
        return "PUT"
    return "FLAT"



def candle_datetime(value):
    """Parse Twelve Data candle timestamps in the configured Moscow timezone."""
    dt = datetime.fromisoformat(str(value))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=MOSCOW_TZ)
    return dt.astimezone(MOSCOW_TZ)


def completed_candles(candles, interval_seconds):
    """Return only candles whose full interval has elapsed; never analyze a live candle."""
    now = moscow_now()
    result = []
    for candle in candles:
        try:
            start = candle_datetime(candle["time"])
            if start + timedelta(seconds=interval_seconds) <= now:
                result.append(candle)
        except (KeyError, TypeError, ValueError):
            continue
    return result


def evaluate(symbol, timeframe, main_candles=None, confirm_candles=None):
    main_candles = main_candles or fetch_candles(symbol, TIMEFRAMES[timeframe]["api"], 150)
    confirm_candles = confirm_candles or fetch_candles(symbol, CONFIRMATION_INTERVAL[timeframe], 100)
    main_seconds = TIMEFRAMES[timeframe]["seconds"]
    confirm_seconds = CONFIRMATION_SECONDS[timeframe]
    main_candles = completed_candles(main_candles, main_seconds)
    confirm_candles = completed_candles(confirm_candles, confirm_seconds)
    if len(main_candles) < 55 or len(confirm_candles) < 55:
        raise RuntimeError("Недостаточно завершённых свечей после фильтрации текущей свечи.")
    main = analyze(main_candles)
    confirm = analyze(confirm_candles)
    direction = raw_direction(main)
    confirm_direction = raw_direction(confirm)
    reasons = []

    score = 0
    if direction in ("CALL", "PUT") and direction == confirm_direction:
        score += 25
    else:
        reasons.append("старший таймфрейм не подтверждает направление")

    if direction == "CALL":
        if main["rsi"] >= 70:
            reasons.append("RSI: возможная перекупленность")
        elif main["rsi"] > 50:
            score += 15
        else:
            reasons.append("RSI не подтверждает рост")
        if main["price"] > main["ema9"] and main["ema9"] > main["ema21"]:
            score += 15
        else:
            reasons.append("цена/EMA не подтверждают восходящий импульс")
        if main["macd"][0] > main["macd"][1]:
            score += 15
        else:
            reasons.append("MACD не подтверждает рост")
        if main["adx"] >= 20:
            score += 15 if main["adx"] >= 25 else 10
        else:
            reasons.append("ADX ниже 20: тренд слабый")
        if main["ema9"] > main["previous_ema9"]:
            score += 10
        else:
            reasons.append("EMA 9 теряет восходящий наклон")
        if main["price"] > main["ema50"] and main["ema21"] > main["ema50"]:
            score += 10
        else:
            reasons.append("EMA 50 не подтверждает восходящий тренд")
        if main["rsi"] >= 65:
            reasons.append("RSI близок к зоне перекупленности")
    elif direction == "PUT":
        if main["rsi"] <= 30:
            reasons.append("RSI: возможная перепроданность")
        elif main["rsi"] < 50:
            score += 15
        else:
            reasons.append("RSI не подтверждает снижение")
        if main["price"] < main["ema9"] and main["ema9"] < main["ema21"]:
            score += 15
        else:
            reasons.append("цена/EMA не подтверждают нисходящий импульс")
        if main["macd"][0] < main["macd"][1]:
            score += 15
        else:
            reasons.append("MACD не подтверждает снижение")
        if main["adx"] >= 20:
            score += 15 if main["adx"] >= 25 else 10
        else:
            reasons.append("ADX ниже 20: тренд слабый")
        if main["ema9"] < main["previous_ema9"]:
            score += 10
        else:
            reasons.append("EMA 9 теряет нисходящий наклон")
        if main["price"] < main["ema50"] and main["ema21"] < main["ema50"]:
            score += 10
        else:
            reasons.append("EMA 50 не подтверждает нисходящий тренд")
        if main["rsi"] <= 35:
            reasons.append("RSI близок к зоне перепроданности")
    else:
        reasons.append("EMA 9 и EMA 21 не определяют направление")

    # Penalize contradictory momentum and possible exhaustion/reversal.
    if direction == "CALL" and main["macd"][2] < 0:
        score -= 10
        reasons.append("гистограмма MACD против роста")
    if direction == "PUT" and main["macd"][2] > 0:
        score -= 10
        reasons.append("гистограмма MACD против снижения")
    score = max(0, min(100, score))

    # Avoid low-energy/sideways markets and trades against the slower trend.
    ema50_aligned = (
        direction == "CALL" and main["price"] > main["ema50"] and main["ema21"] > main["ema50"]
    ) or (
        direction == "PUT" and main["price"] < main["ema50"] and main["ema21"] < main["ema50"]
    )
    hard_filter_ok = direction in ("CALL", "PUT") and main["adx"] >= 18 and ema50_aligned
    if main["adx"] < 18:
        reasons.append("Боковой/слабый рынок: ADX ниже 18")
    signal = direction if hard_filter_ok and score >= SIGNAL_SCORE_MINIMUM else "NO SIGNAL"
    if signal == "NO SIGNAL" and not reasons:
        reasons.append("технические условия недостаточно согласованы")

    strength = "Сильная согласованность" if score >= 80 else (
        "Средняя согласованность" if score >= 65 else "Слабая согласованность"
    )
    return {
        "symbol": symbol, "timeframe": timeframe, "signal": signal,
        "score": score, "strength": strength, "main": main,
        "confirm": confirm, "candles": main_candles,
        "reason": "; ".join(dict.fromkeys(reasons)),
    }


def price_format(symbol, value):
    decimals = 3 if "JPY" in symbol else 5
    return f"{value:.{decimals}f}"


def render_result(result, alert=False):
    main, confirm = result["main"], result["confirm"]
    signal = result["signal"]
    icon = "🟢" if signal == "CALL" else "🔴" if signal == "PUT" else "⚪"
    title = "🚨 НОВЫЙ СИГНАЛ" if alert else "📊 АНАЛИЗ РЫНКА"
    return (
        f"{title}\n\n"
        f"Пара: {result['symbol']}\n"
        f"Таймфрейм: {TIMEFRAMES[result['timeframe']]['label']}\n"
        f"Сигнал: {signal} {icon}\n"
        f"Согласованность индикаторов: {result['score']}/100\n"
        f"Оценка: {result['strength']}\n\n"
        f"Цена: {price_format(result['symbol'], main['price'])}\n"
        f"EMA 9: {price_format(result['symbol'], main['ema9'])}\n"
        f"EMA 21: {price_format(result['symbol'], main['ema21'])}\n"
        f"RSI 14: {main['rsi']:.1f}\n"
        f"MACD: {main['macd'][0]:.6f}\n"
        f"Сигнальная линия MACD: {main['macd'][1]:.6f}\n"
        f"ADX 14: {main['adx']:.1f}\n"
        f"Подтверждение старшего ТФ: {raw_direction(confirm)}\n\n"
        f"Свеча (Москва): {main['candle_time']}\n"
        f"Расчёт (Москва): {fmt_time()}\n"
        f"Фильтры: {result['reason'] or 'противоречий не обнаружено'}\n\n"
        "Важно: 0–100 — техническая оценка согласованности индикаторов, "
        "а не вероятность прибыльной сделки. Сигнал не гарантирует результат."
    )


# -------------------- Automatic all-pairs scanner (v7) --------------------
def db_connect():
    conn = sqlite3.connect(DB_PATH, timeout=20)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    with db_lock, db_connect() as conn:
        conn.execute("""CREATE TABLE IF NOT EXISTS subscribers (
            chat_id INTEGER PRIMARY KEY, enabled INTEGER NOT NULL DEFAULT 1)""")
        conn.execute("""CREATE TABLE IF NOT EXISTS auto_signals (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            symbol TEXT NOT NULL, direction TEXT NOT NULL, score INTEGER NOT NULL,
            candle_time TEXT NOT NULL, created_at REAL NOT NULL,
            entry_at REAL NOT NULL, expiry_minutes INTEGER NOT NULL,
            entry_price REAL, exit_price REAL, outcome TEXT,
            UNIQUE(symbol, candle_time))""")
        conn.commit()
        rows = conn.execute("SELECT chat_id FROM subscribers WHERE enabled=1").fetchall()
        scanner_subscribers.update(int(r[0]) for r in rows)


def set_scanner_subscription(chat_id, enabled):
    with db_lock, db_connect() as conn:
        conn.execute("INSERT INTO subscribers(chat_id, enabled) VALUES(?, ?) "
                     "ON CONFLICT(chat_id) DO UPDATE SET enabled=excluded.enabled",
                     (int(chat_id), 1 if enabled else 0))
        conn.commit()
    with state_lock:
        if enabled:
            scanner_subscribers.add(int(chat_id))
        else:
            scanner_subscribers.discard(int(chat_id))


def scanner_menu():
    return {"inline_keyboard": [
        [{"text": "▶️ Запустить сканер всех пар", "callback_data": "auto_start"}],
        [{"text": "⏹ Остановить сканер", "callback_data": "auto_stop"}],
        [{"text": "📊 Статистика сигналов", "callback_data": "stats"}],
        [{"text": "📡 Использование API", "callback_data": "api"}],
    ]}


def aggregate_5m(candles):
    """Aggregate only five contiguous, fully closed 1-minute candles."""
    closed = completed_candles(candles, 60)
    groups = {}
    for c in closed:
        try:
            dt = candle_datetime(c["time"])
        except (KeyError, TypeError, ValueError):
            continue
        epoch_minute = int(dt.timestamp() // 60)
        bucket = epoch_minute // 5
        groups.setdefault(bucket, []).append((epoch_minute, c))
    out = []
    for bucket in sorted(groups):
        items = sorted(groups[bucket], key=lambda x: x[0])
        minutes = [x[0] for x in items]
        if len(items) != 5 or minutes != list(range(minutes[0], minutes[0] + 5)):
            continue
        rows = [x[1] for x in items]
        out.append({"time": rows[0]["time"], "open": rows[0]["open"],
                    "high": max(x["high"] for x in rows),
                    "low": min(x["low"] for x in rows), "close": rows[-1]["close"]})
    return out


def choose_expiration(result):
    """Conservative 1/3/5-minute heuristic; not a trained probability model."""
    score, trend_strength = result["score"], result["main"]["adx"]
    if score >= 88 and trend_strength >= 30:
        return 1
    if score >= 82 and trend_strength >= 25:
        return 3
    if score >= 75 and trend_strength >= 20:
        return 5
    return None


def parse_candle_time(value):
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=MOSCOW_TZ)
    return dt.timestamp()


def settle_signals(symbol, candles):
    """Settle using the open of the first 1m candle at/after entry and expiry."""
    parsed = []
    for c in candles:
        try:
            parsed.append((parse_candle_time(c["time"]), c))
        except (TypeError, ValueError):
            pass
    if not parsed:
        return
    with db_lock, db_connect() as conn:
        pending = conn.execute("SELECT * FROM auto_signals WHERE symbol=? AND outcome IS NULL", (symbol,)).fetchall()
        for sig in pending:
            entry = next((c for ts, c in parsed if ts >= sig["entry_at"]), None)
            if entry is None:
                continue
            expiry_ts = sig["entry_at"] + sig["expiry_minutes"] * 60
            exit_candle = next((c for ts, c in parsed if ts >= expiry_ts), None)
            if exit_candle is None:
                continue
            entry_price, exit_price = float(entry["open"]), float(exit_candle["close"])
            diff = exit_price - entry_price
            outcome = "DRAW" if abs(diff) < 1e-12 else (
                "WIN" if (diff > 0 and sig["direction"] == "CALL") or
                         (diff < 0 and sig["direction"] == "PUT") else "LOSS")
            conn.execute("UPDATE auto_signals SET entry_price=?, exit_price=?, outcome=? WHERE id=?",
                         (entry_price, exit_price, outcome, sig["id"]))
        conn.commit()


def empirical_accuracy(symbol, expiry):
    with db_lock, db_connect() as conn:
        row = conn.execute(
            "SELECT COUNT(*) n, SUM(CASE WHEN outcome='WIN' THEN 1 ELSE 0 END) w "
            "FROM auto_signals WHERE symbol=? AND expiry_minutes=? AND outcome IN ('WIN','LOSS')",
            (symbol, expiry)).fetchone()
    n = int(row["n"] or 0)
    if n < 20:
        return f"пока недостаточно данных ({n}/20 сделок)"
    return f"{100 * int(row['w'] or 0) / n:.1f}% на {n} завершённых сигналах"


def signal_message(result, entry_at, expiry):
    direction = result["signal"]
    icon = "🟢" if direction == "CALL" else "🔴"
    entry_dt = datetime.fromtimestamp(entry_at, MOSCOW_TZ)
    expiry_dt = entry_dt + timedelta(minutes=expiry)
    return (
        "🚨 АВТОСИГНАЛ\n\n"
        f"Пара: {result['symbol']}\n"
        f"Направление: {direction} {icon}\n"
        f"Вход через: {SIGNAL_LEAD_SECONDS} сек.\n"
        f"Время входа: {entry_dt:%H:%M:%S} (МСК)\n"
        f"Экспирация: {expiry} мин.\n"
        f"Время экспирации: {expiry_dt:%H:%M:%S} (МСК)\n"
        f"Согласованность индикаторов: {result['score']}/100\n"
        f"Историческая точность пары/экспирации: {empirical_accuracy(result['symbol'], expiry)}\n"
        f"Сила тренда ADX: {result['main']['adx']:.1f}\n"
        f"Ориентир цены: {price_format(result['symbol'], result['main']['price'])}\n\n"
        "Оценка 0–100 отражает согласованность индикаторов, а не вероятность выигрыша. "
        "Результат будет учтён после наступления экспирации."
    )


def broadcast(text):
    with state_lock:
        recipients = list(scanner_subscribers)
    for chat_id in recipients:
        telegram_send(chat_id, text, scanner_menu())


def auto_scan_cycle():
    with state_lock:
        active = bool(scanner_subscribers) or WEB_SCANNER_ENABLED
    if not active:
        return
    global scanner_last_started, scanner_last_finished, scanner_last_error
    with dashboard_lock:
        scanner_last_started = time.time()
        scanner_last_error = None
    logger.info("Starting all-pairs scan (%d pairs)", len(PAIRS))
    for symbol in PAIRS:
        try:
            # One API request per pair per cycle. The 5m confirmation is built locally
            # from the same 1m series to respect the source's configured request quota.
            candles = fetch_candles(symbol, "1min", 300)
            settle_signals(symbol, candles)
            confirm = aggregate_5m(candles)
            if len(confirm) < 30:
                logger.warning("Not enough aggregated 5m candles for %s", symbol)
                continue
            result = evaluate(symbol, "1m", main_candles=candles, confirm_candles=confirm)
            now = time.time()
            expiry = choose_expiration(result) if result["signal"] in ("CALL", "PUT") else None
            if result["signal"] in ("CALL", "PUT") and expiry is None:
                result["signal"] = "NO SIGNAL"
                result["reason"] = (result["reason"] + "; " if result["reason"] else "") + "недостаточно силы для экспирации 1–5 минут"
            with dashboard_lock:
                dashboard_pairs[symbol] = {
                    "symbol": symbol,
                    "price": result["main"]["price"],
                    "signal": result["signal"],
                    "score": result["score"],
                    "timeframe": "1m",
                    "expiry_minutes": expiry,
                    "adx": result["main"]["adx"],
                    "rsi": result["main"]["rsi"],
                    "candle_time": result["main"]["candle_time"],
                    "updated_at": now,
                    "reason": result["reason"],
                }
            with dashboard_lock:
                global scanner_last_success
                scanner_last_success = now
            if result["signal"] not in ("CALL", "PUT"):
                continue
            entry_at = now + SIGNAL_LEAD_SECONDS
            try:
                candle_ts = result["main"]["candle_time"]
            except KeyError:
                candle_ts = str(now)
            with db_lock, db_connect() as conn:
                cur = conn.execute(
                    "INSERT OR IGNORE INTO auto_signals "
                    "(symbol,direction,score,candle_time,created_at,entry_at,expiry_minutes) "
                    "VALUES(?,?,?,?,?,?,?)",
                    (symbol, result["signal"], result["score"], candle_ts, now, entry_at, expiry))
                conn.commit()
                is_new = cur.rowcount == 1
            if is_new:
                broadcast(signal_message(result, entry_at, expiry))
        except Exception as exc:
            with dashboard_lock:
                scanner_last_error = f"{symbol}: {str(exc)[:240]}"
            logger.exception("Auto scan failed for %s", symbol)
    with dashboard_lock:
        scanner_last_finished = time.time()
    logger.info("All-pairs scan finished")


def scanner_loop():
    while True:
        started = time.time()
        try:
            auto_scan_cycle()
        except Exception:
            logger.exception("Scanner cycle failed")
        elapsed = time.time() - started
        time.sleep(max(2, SCANNER_INTERVAL_SECONDS - elapsed))


def start_scanner_once():
    global scanner_thread_started
    with scanner_thread_lock:
        if scanner_thread_started:
            return
        scanner_thread_started = True
        threading.Thread(target=scanner_loop, daemon=True, name="all-pairs-scanner").start()


def scanner_stats_text():
    with db_lock, db_connect() as conn:
        total = conn.execute("SELECT COUNT(*) FROM auto_signals").fetchone()[0]
        wins = conn.execute("SELECT COUNT(*) FROM auto_signals WHERE outcome='WIN'").fetchone()[0]
        losses = conn.execute("SELECT COUNT(*) FROM auto_signals WHERE outcome='LOSS'").fetchone()[0]
        draws = conn.execute("SELECT COUNT(*) FROM auto_signals WHERE outcome='DRAW'").fetchone()[0]
        pending = conn.execute("SELECT COUNT(*) FROM auto_signals WHERE outcome IS NULL").fetchone()[0]
        rows = conn.execute("SELECT expiry_minutes, COUNT(*) n, "
                            "SUM(CASE WHEN outcome='WIN' THEN 1 ELSE 0 END) w, "
                            "SUM(CASE WHEN outcome='LOSS' THEN 1 ELSE 0 END) l "
                            "FROM auto_signals WHERE outcome IS NOT NULL GROUP BY expiry_minutes ORDER BY expiry_minutes").fetchall()
    decided = wins + losses
    rate = f"{100*wins/decided:.1f}%" if decided else "нет данных"
    lines = ["📊 СТАТИСТИКА АВТОСКАНЕРА", f"Всего сигналов: {total}",
             f"WIN: {wins} | LOSS: {losses} | DRAW: {draws}",
             f"Win rate (без DRAW): {rate}", f"Ожидают экспирации: {pending}", "", "По экспирации:"]
    for r in rows:
        d = r["w"] + r["l"]
        wr = f"{100*r['w']/d:.1f}%" if d else "нет данных"
        lines.append(f"{r['expiry_minutes']} мин.: {r['w']}W / {r['l']}L — {wr}")
    lines.append("\nРезультаты считаются по цене открытия первой минутной свечи после входа и закрытию свечи на/после экспирации. История сохраняется в SQLite.")
    return "\n".join(lines)


def pair_menu():
    rows = []
    for i in range(0, len(PAIRS), 2):
        rows.append([{
            "text": pair,
            "callback_data": "pair:" + pair.replace("/", "")
        } for pair in PAIRS[i:i + 2]])
    rows.append([{"text": "📈 Статистика", "callback_data": "stats"},
                 {"text": "📡 API", "callback_data": "api"}])
    return {"inline_keyboard": rows}


def timeframe_menu():
    rows = [[{"text": item["label"], "callback_data": "tf:" + key}]
            for key, item in TIMEFRAMES.items()]
    rows.append([{"text": "⬅️ Выбрать другую пару", "callback_data": "back_pairs"}])
    return {"inline_keyboard": rows}


def observation_menu():
    return {"inline_keyboard": [
        [{"text": "⏹ Остановить наблюдение", "callback_data": "stop"}],
        [{"text": "📊 Мой статус", "callback_data": "status"},
         {"text": "📈 Статистика", "callback_data": "stats"}],
        [{"text": "🔄 Выбрать другую пару", "callback_data": "back_pairs"}]
    ]}


def send_pair_menu(chat_id, text="Выбери валютную пару:"):
    telegram_send(chat_id, text, pair_menu())


def send_timeframe_menu(chat_id, symbol):
    telegram_send(chat_id, f"Выбрана {symbol}. Теперь выбери таймфрейм:", timeframe_menu())


def stats_text():
    total = stats["win"] + stats["loss"]
    win_rate = (100 * stats["win"] / total) if total else None
    lines = [
        "📈 СТАТИСТИКА AI MARKET SIGNALS PRO v7",
        f"CALL: {stats['call']} | PUT: {stats['put']}",
        f"WIN: {stats['win']} | LOSS: {stats['loss']} | DRAW: {stats['draw']}",
        f"Win Rate: {win_rate:.1f}%" if win_rate is not None else "Win Rate: пока нет завершённых оценок",
        "",
        "По валютным парам:"
    ]
    for pair in PAIRS:
        item = stats["by_pair"][pair]
        lines.append(f"{pair}: CALL {item['call']} / PUT {item['put']} / W {item['win']} / L {item['loss']}")
    lines.append("")
    lines.append("По таймфреймам:")
    for key, item in TIMEFRAMES.items():
        row = stats["by_timeframe"][key]
        lines.append(f"{item['label']}: CALL {row['call']} / PUT {row['put']} / W {row['win']} / L {row['loss']}")
    lines.append("\nРезультат сигнала проверяется по цене через 3 следующие свечи. "
                 "Статистика хранится в памяти и сбрасывается при перезапуске Render.")
    return "\n".join(lines)


def record_signal(result):
    key = "call" if result["signal"] == "CALL" else "put"
    stats[key] += 1
    stats["by_pair"][result["symbol"]][key] += 1
    stats["by_timeframe"][result["timeframe"]][key] += 1
    pending_outcomes.append({
        "symbol": result["symbol"],
        "timeframe": result["timeframe"],
        "direction": result["signal"],
        "signal_time": result["main"]["candle_time"],
        "signal_price": result["main"]["price"],
        "checked": False,
    })


def update_outcomes(result):
    times = [c["time"] for c in result["candles"]]
    closes = [c["close"] for c in result["candles"]]
    for item in list(pending_outcomes):
        if item["checked"] or item["symbol"] != result["symbol"] or item["timeframe"] != result["timeframe"]:
            continue
        try:
            index = times.index(item["signal_time"])
        except ValueError:
            continue
        target_index = index + RESULT_HORIZON_CANDLES
        if target_index >= len(closes):
            continue
        difference = closes[target_index] - item["signal_price"]
        outcome = "draw" if abs(difference) < 1e-12 else (
            "win" if (difference > 0 and item["direction"] == "CALL") or
                     (difference < 0 and item["direction"] == "PUT") else "loss"
        )
        stats[outcome] += 1
        stats["by_pair"][item["symbol"]][outcome] += 1
        stats["by_timeframe"][item["timeframe"]][outcome] += 1
        item["checked"] = True
        pending_outcomes.remove(item)


def analyze_once(chat_id, symbol, timeframe):
    telegram_send(chat_id, f"⏳ Анализирую {symbol}, {TIMEFRAMES[timeframe]['label']}…")
    try:
        result = evaluate(symbol, timeframe)
        update_outcomes(result)
        telegram_send(chat_id, render_result(result))
    except Exception as exc:
        logger.exception("Analysis failed for %s %s", symbol, timeframe)
        telegram_send(chat_id, f"Не удалось выполнить анализ: {exc}")


def start_observation(chat_id, symbol, timeframe):
    with state_lock:
        subscriptions[chat_id] = {
            "symbol": symbol,
            "timeframe": timeframe,
            "next_run": 0,
            "last_candle": None,
            "last_signal": None,
            "last_alert_time": 0,
        }
    telegram_send(
        chat_id,
        "✅ Наблюдение включено.\n"
        f"Пара: {symbol}\nТаймфрейм: {TIMEFRAMES[timeframe]['label']}\n"
        "Бот будет проверять рынок и присылать уведомление при появлении нового сигнала.\n"
        "Остановка: кнопка ниже или команда /stop.\n\n"
        "На бесплатном Render наблюдение может прерываться во время сна или перезапуска.",
        observation_menu()
    )
    run_subscription(chat_id, force=True)


def run_subscription(chat_id, force=False):
    with state_lock:
        sub = subscriptions.get(chat_id)
        if not sub:
            return
        symbol, timeframe = sub["symbol"], sub["timeframe"]
    try:
        result = evaluate(symbol, timeframe)
        update_outcomes(result)
        candle_time = result["main"]["candle_time"]
        should_send = force or candle_time != sub.get("last_candle")
        with state_lock:
            current = subscriptions.get(chat_id)
            if current is None:
                return
            current["last_candle"] = candle_time
            current["next_run"] = time.time() + max(
                WATCHER_MIN_INTERVAL, TIMEFRAMES[timeframe]["seconds"]
            )
        if should_send:
            if result["signal"] in ("CALL", "PUT"):
                with state_lock:
                    current = subscriptions.get(chat_id)
                    is_new_direction = current is not None and current.get("last_signal") != result["signal"]
                    if current is not None:
                        current["last_signal"] = result["signal"]
                if is_new_direction:
                    record_signal(result)
                    telegram_send(chat_id, render_result(result, alert=True), observation_menu())
            else:
                with state_lock:
                    current = subscriptions.get(chat_id)
                    if current is not None:
                        current["last_signal"] = None
                if force:
                    telegram_send(chat_id, render_result(result), observation_menu())
    except Exception as exc:
        logger.exception("Observation failed for %s %s", symbol, timeframe)
        telegram_send(chat_id, f"⚠️ Ошибка наблюдения: {exc}\nБот попробует повторить позже.")
        with state_lock:
            if chat_id in subscriptions:
                subscriptions[chat_id]["next_run"] = time.time() + 90


def scheduler_loop():
    logger.info("v6 observation scheduler started")
    while True:
        now = time.time()
        with state_lock:
            due = [chat_id for chat_id, sub in subscriptions.items()
                   if sub.get("next_run", 0) <= now]
        for chat_id in due:
            run_subscription(chat_id)
        time.sleep(2)


def start_scheduler_once():
    global scheduler_started
    with scheduler_lock:
        if scheduler_started:
            return
        scheduler_started = True
        threading.Thread(target=scheduler_loop, daemon=True, name="market-observer").start()


@app.route("/", methods=["GET"])
def dashboard_home():
    return render_template("index.html")


@app.route("/api/dashboard", methods=["GET"])
def dashboard_data():
    used, remaining, safe_remaining = api_usage_snapshot()
    with dashboard_lock:
        pairs = [dashboard_pairs.get(symbol, {"symbol": symbol, "price": None,
                 "signal": "WAITING", "score": None, "timeframe": "1m",
                 "expiry_minutes": None, "updated_at": None, "candle_time": None})
                 for symbol in PAIRS]
        started = scanner_last_started
        finished = scanner_last_finished
        last_success = scanner_last_success
        last_error = scanner_last_error
    return jsonify({
        "service": "AI Market Signals PRO",
        "mode": "live" if TWELVE_DATA_API_KEY else "not_configured",
        "scanner_enabled": WEB_SCANNER_ENABLED or bool(scanner_subscribers),
        "scanner_running": bool(started and (finished is None or started > finished)),
        "last_scan_started": started,
        "last_scan_finished": finished,
        "last_success": last_success,
        "last_error": last_error,
        "api": {"used_last_60s": used, "limit": API_LIMIT_PER_MINUTE,
                "remaining": remaining, "safe_remaining": safe_remaining,
                "key_configured": bool(TWELVE_DATA_API_KEY)},
        "pairs": pairs,
        "server_time": time.time(),
        "timeframes": list(TIMEFRAMES.keys()),
        "expirations_minutes": list(EXPIRATIONS_MINUTES),
    })


@app.route("/health", methods=["GET"])
def health():
    return {
        "status": "ok",
        "service": "AI Market Signals PRO",
        "version": "7",
        "source": "Twelve Data",
        "timezone": "Europe/Moscow",
        "pairs": PAIRS,
        "timeframes": list(TIMEFRAMES.keys()),
        "observation": "all-pairs scanner; requires always-on worker for continuous scanning",
        "expirations_minutes": list(EXPIRATIONS_MINUTES),
    }


@app.route("/telegram", methods=["POST"])
def telegram_webhook():
    if WEBHOOK_SECRET:
        supplied = request.headers.get("X-Telegram-Bot-Api-Secret-Token", "")
        if supplied != WEBHOOK_SECRET:
            return "Unauthorized", 401

    update = request.get_json(silent=True) or {}
    callback = update.get("callback_query")
    if callback:
        callback_id = callback.get("id")
        data = callback.get("data", "")
        chat_id = ((callback.get("message") or {}).get("chat") or {}).get("id")
        if not chat_id:
            answer_callback(callback_id, "Не удалось определить чат")
            return "ok", 200

        if data == "auto_start":
            set_scanner_subscription(chat_id, True)
            answer_callback(callback_id, "Автосканер включён")
            telegram_send(chat_id,
                "✅ Автосканер включён. Бот проверяет все 7 валютных пар по минутному графику. "
                f"Сигнал формируется примерно за {SIGNAL_LEAD_SECONDS} секунд до расчётного входа. "
                "Экспирация выбирается автоматически: 1, 3, 5, 10 или 15 минут.", scanner_menu())
            return "ok", 200

        if data == "auto_stop":
            set_scanner_subscription(chat_id, False)
            answer_callback(callback_id, "Автосканер остановлен")
            telegram_send(chat_id, "⏹ Автосканер остановлен.", scanner_menu())
            return "ok", 200

        if data.startswith("pair:"):
            pair = PAIR_ALIASES.get(data.split(":", 1)[1].upper())
            if not pair:
                answer_callback(callback_id, "Неизвестная пара")
                return "ok", 200
            pending_pair[chat_id] = pair
            answer_callback(callback_id, pair)
            send_timeframe_menu(chat_id, pair)
            return "ok", 200

        if data.startswith("tf:"):
            timeframe = data.split(":", 1)[1]
            symbol = pending_pair.get(chat_id)
            if timeframe not in TIMEFRAMES or not symbol:
                answer_callback(callback_id, "Сначала выбери пару")
                send_pair_menu(chat_id)
                return "ok", 200
            answer_callback(callback_id, "Наблюдение запускается")
            threading.Thread(
                target=start_observation, args=(chat_id, symbol, timeframe), daemon=True
            ).start()
            return "ok", 200

        if data == "stop":
            with state_lock:
                existed = subscriptions.pop(chat_id, None)
            answer_callback(callback_id, "Наблюдение остановлено" if existed else "Наблюдение не запущено")
            telegram_send(chat_id, "⏹ Наблюдение остановлено." if existed else "Сейчас наблюдение не активно.", pair_menu())
            return "ok", 200

        if data == "back_pairs":
            answer_callback(callback_id, "Выбор пары")
            send_pair_menu(chat_id)
            return "ok", 200

        if data == "stats":
            answer_callback(callback_id, "Статистика")
            telegram_send(chat_id, scanner_stats_text())
            return "ok", 200

        if data == "api":
            answer_callback(callback_id, "Счётчик API")
            telegram_send(chat_id, api_usage_text())
            return "ok", 200

        if data == "status":
            with state_lock:
                sub = subscriptions.get(chat_id)
                auto_active = chat_id in scanner_subscribers
            answer_callback(callback_id, "Статус")
            if auto_active:
                telegram_send(chat_id, "🟢 Автосканер активен: анализируются все 7 валютных пар.", scanner_menu())
            elif sub:
                telegram_send(chat_id, f"🟢 Наблюдение активно\n{ sub['symbol'] }\n"
                               f"{TIMEFRAMES[sub['timeframe']]['label']}", observation_menu())
            else:
                telegram_send(chat_id, "Наблюдение не активно.", pair_menu())
            return "ok", 200

        answer_callback(callback_id, "Неизвестная команда")
        return "ok", 200

    message = update.get("message") or update.get("edited_message")
    if not message:
        return "ok", 200
    chat_id = (message.get("chat") or {}).get("id")
    text = (message.get("text") or "").strip()
    if not chat_id:
        return "ok", 200

    command = text.split()[0].lower() if text else ""
    if command in ("/start", "/help", "/menu", "/scan"):
        telegram_send(chat_id,
            "AI Market Signals PRO v7\nАвтоматический сканер всех 7 валютных пар.", scanner_menu())
    elif command == "/pairs":
        send_pair_menu(chat_id, "Ручной анализ: выбери валютную пару:")
    elif command == "/autostart":
        set_scanner_subscription(chat_id, True)
        telegram_send(chat_id, "✅ Автосканер включён: проверяются все 7 пар.", scanner_menu())
    elif command == "/autostop":
        set_scanner_subscription(chat_id, False)
        telegram_send(chat_id, "⏹ Автосканер остановлен.", scanner_menu())
    elif command == "/stop":
        with state_lock:
            existed = subscriptions.pop(chat_id, None)
        telegram_send(chat_id, "⏹ Наблюдение остановлено." if existed else "Наблюдение не активно.", pair_menu())
    elif command == "/signal":
        parts = text.split()
        if len(parts) >= 2:
            pair = PAIR_ALIASES.get(parts[1].upper().replace("/", ""))
            if pair:
                pending_pair[chat_id] = pair
                send_timeframe_menu(chat_id, pair)
            else:
                telegram_send(chat_id, "Неизвестная пара. Используй /menu.")
        else:
            send_pair_menu(chat_id, "Выбери валютную пару:")
    elif command == "/stats":
        telegram_send(chat_id, scanner_stats_text())
    elif command == "/api":
        telegram_send(chat_id, api_usage_text())
    elif command == "/status":
        with state_lock:
            sub = subscriptions.get(chat_id)
            auto_active = chat_id in scanner_subscribers
        if auto_active:
            telegram_send(chat_id, "🟢 Автосканер активен: анализируются все 7 валютных пар.", scanner_menu())
        elif sub:
            telegram_send(chat_id, f"🟢 Наблюдение активно: {sub['symbol']} / "
                           f"{TIMEFRAMES[sub['timeframe']]['label']}", observation_menu())
        else:
            telegram_send(chat_id, "Наблюдение не активно.", pair_menu())
    else:
        telegram_send(chat_id, "Команды: /start, /autostart, /autostop, /stats, /api, /pairs, /signal")
    return "ok", 200


init_db()
start_scheduler_once()
start_scanner_once()

if __name__ == "__main__":
    port = int(os.getenv("PORT", "10000"))
    app.run(host="0.0.0.0", port=port)
