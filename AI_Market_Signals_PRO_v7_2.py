import os
import time
import logging
import threading
import sqlite3
import uuid
import math
from contextlib import contextmanager
from collections import deque, defaultdict
from datetime import datetime
from zoneinfo import ZoneInfo

import requests
from flask import Flask, request

# ============================================================
# AI Market Signals PRO v7.2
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
SIGNAL_SCORE_MINIMUM = max(85, int(os.getenv("SIGNAL_SCORE_MINIMUM", "85")))
DB_PATH = os.getenv("SIGNALS_DB_PATH", "signals.db")
ALERT_COOLDOWN_SECONDS = int(os.getenv("ALERT_COOLDOWN_SECONDS", "0"))
EXPIRATIONS = {"1": "1 минута", "3": "3 минуты", "5": "5 минут", "15": "15 минут"}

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

demo_chats = set()  # persisted chat IDs with virtual AUTO DEMO enabled; never places real orders

# Runtime state is intentionally in memory. Render Free may restart/sleep,
# so subscriptions and statistics can reset after a restart/deploy.
subscriptions = {}       # chat_id -> {symbol, timeframe, next_run, last_candle}
all_pairs_subscriptions = {}  # chat_id -> {active, expiration, per_pair state}
pending_pair = {}        # chat_id -> symbol
pending_timeframe = {}   # chat_id -> timeframe
pending_expiration = {}  # chat_id -> expiration minutes
pending_outcomes = []    # reserved for future outcome processing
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
    # Не используем формирующуюся свечу: анализируем только полностью закрытые.
    interval_seconds = {"1min": 60, "5min": 300, "15min": 900,
                        "30min": 1800, "1h": 3600, "4h": 14400}.get(interval)
    if interval_seconds:
        now = datetime.now(MOSCOW_TZ)
        closed = []
        for candle in parsed:
            try:
                stamp = datetime.fromisoformat(candle["time"])
                if stamp.tzinfo is None:
                    stamp = stamp.replace(tzinfo=MOSCOW_TZ)
                if (now - stamp.astimezone(MOSCOW_TZ)).total_seconds() >= interval_seconds:
                    closed.append(candle)
            except (TypeError, ValueError):
                continue
        parsed = closed
    if len(parsed) < 55:
        raise RuntimeError("После исключения незакрытых свечей осталось недостаточно данных.")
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


def bollinger(values, period=20, deviations=2.0):
    sample = values[-period:]
    if len(sample) < period:
        raise ValueError("Недостаточно данных для Bollinger Bands.")
    middle = sum(sample) / period
    variance = sum((x - middle) ** 2 for x in sample) / period
    std = math.sqrt(variance)
    return middle + deviations * std, middle, middle - deviations * std


def stochastic(candles, period=14, smooth=3):
    sample = candles[-period:]
    if len(sample) < period:
        raise ValueError("Недостаточно данных для Stochastic.")
    highest = max(c["high"] for c in sample)
    lowest = min(c["low"] for c in sample)
    if highest == lowest:
        k = 50.0
    else:
        k = 100.0 * (sample[-1]["close"] - lowest) / (highest - lowest)
    history = []
    for end in range(max(period, len(candles) - smooth + 1), len(candles) + 1):
        part = candles[end-period:end]
        hi, lo = max(c["high"] for c in part), min(c["low"] for c in part)
        history.append(50.0 if hi == lo else 100.0 * (part[-1]["close"] - lo) / (hi - lo))
    d = sum(history[-smooth:]) / min(smooth, len(history))
    return k, d


def atr(candles, period=14):
    if len(candles) < period + 1:
        raise ValueError("Недостаточно данных для ATR.")
    true_ranges = []
    for i in range(1, len(candles)):
        cur, prev = candles[i], candles[i-1]
        true_ranges.append(max(cur["high"] - cur["low"],
                               abs(cur["high"] - prev["close"]),
                               abs(cur["low"] - prev["close"])))
    return sum(true_ranges[-period:]) / period


def find_swing_points(candles, left=3, right=3):
    """Find confirmed pivot highs/lows; the right-side bars confirm a pivot."""
    highs, lows = [], []
    if len(candles) < left + right + 5:
        return highs, lows
    for i in range(left, len(candles) - right):
        high = candles[i]["high"]
        low = candles[i]["low"]
        left_highs = [c["high"] for c in candles[i-left:i]]
        right_highs = [c["high"] for c in candles[i+1:i+right+1]]
        left_lows = [c["low"] for c in candles[i-left:i]]
        right_lows = [c["low"] for c in candles[i+1:i+right+1]]
        if high > max(left_highs) and high >= max(right_highs):
            highs.append({"index": i, "price": high, "time": candles[i].get("time", "")})
        if low < min(left_lows) and low <= min(right_lows):
            lows.append({"index": i, "price": low, "time": candles[i].get("time", "")})
    return highs[-6:], lows[-6:]


def market_structure(candles, atr_value):
    """Classify HH/HL or LH/LL and find nearest confirmed support/resistance."""
    swing_highs, swing_lows = find_swing_points(candles)
    price = candles[-1]["close"]
    trend = "MIXED"
    if len(swing_highs) >= 2 and len(swing_lows) >= 2:
        higher_highs = swing_highs[-1]["price"] > swing_highs[-2]["price"]
        higher_lows = swing_lows[-1]["price"] > swing_lows[-2]["price"]
        lower_highs = swing_highs[-1]["price"] < swing_highs[-2]["price"]
        lower_lows = swing_lows[-1]["price"] < swing_lows[-2]["price"]
        if higher_highs and higher_lows:
            trend = "BULLISH"
        elif lower_highs and lower_lows:
            trend = "BEARISH"

    supports = [point["price"] for point in swing_lows if point["price"] < price]
    resistances = [point["price"] for point in swing_highs if point["price"] > price]
    support = max(supports) if supports else None
    resistance = min(resistances) if resistances else None

    # A wick beyond a confirmed swing followed by a close back inside is a possible
    # liquidity sweep / failed breakout. It is a caution filter, not a prediction.
    previous_highs = [point["price"] for point in swing_highs if point["index"] < len(candles) - 1]
    previous_lows = [point["price"] for point in swing_lows if point["index"] < len(candles) - 1]
    last = candles[-1]
    swept_high = bool(previous_highs and last["high"] > max(previous_highs) and last["close"] < max(previous_highs))
    swept_low = bool(previous_lows and last["low"] < min(previous_lows) and last["close"] > min(previous_lows))

    return {
        "trend": trend,
        "swing_highs": swing_highs,
        "swing_lows": swing_lows,
        "support": support,
        "resistance": resistance,
        "support_distance_atr": ((price - support) / atr_value) if support is not None and atr_value > 0 else None,
        "resistance_distance_atr": ((resistance - price) / atr_value) if resistance is not None and atr_value > 0 else None,
        "swept_high": swept_high,
        "swept_low": swept_low,
    }


def aggregate_candles(candles, target_seconds=900):
    """Build complete higher-timeframe candles from closed lower-timeframe candles."""
    groups = defaultdict(list)
    for candle in candles:
        try:
            stamp = datetime.fromisoformat(candle["time"])
            if stamp.tzinfo is None:
                stamp = stamp.replace(tzinfo=MOSCOW_TZ)
            epoch = int(stamp.timestamp())
            bucket = (epoch // target_seconds) * target_seconds
            groups[bucket].append(candle)
        except (TypeError, ValueError):
            continue

    aggregated = []
    now_epoch = time.time()
    for bucket in sorted(groups):
        items = sorted(groups[bucket], key=lambda item: item["time"])
        # Accept a higher-timeframe candle only when every expected
        # one-minute bar is present and the interval has fully ended.
        expected_bars = target_seconds // 60
        if len(items) != expected_bars or bucket + target_seconds > now_epoch:
            continue
        aggregated.append({
            "open": items[0]["open"],
            "high": max(item["high"] for item in items),
            "low": min(item["low"] for item in items),
            "close": items[-1]["close"],
            "time": datetime.fromtimestamp(bucket, MOSCOW_TZ).strftime("%Y-%m-%d %H:%M:%S"),
        })
    return aggregated


def analyze(candles):
    closes = [c["close"] for c in candles]
    upper, middle, lower = bollinger(closes, 20, 2.0)
    atr_value = atr(candles, 14)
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
        "bb_upper": upper, "bb_middle": middle, "bb_lower": lower,
        "bb_width_pct": ((upper-lower) / closes[-1] * 100) if closes[-1] else 0,
        "stochastic": stochastic(candles, 14, 3),
        "atr": atr_value,
        "structure": market_structure(candles, atr_value),
        "candle_time": candles[-1]["time"],
    }


def raw_direction(data):
    if data["ema9"] > data["ema21"]:
        return "CALL"
    if data["ema9"] < data["ema21"]:
        return "PUT"
    return "FLAT"


def evaluate(symbol, timeframe, main_candles=None, confirm_candles=None):
    if main_candles is None:
        main_candles = fetch_candles(symbol, TIMEFRAMES[timeframe]["api"], 180)
    if confirm_candles is None:
        confirm_candles = fetch_candles(symbol, CONFIRMATION_INTERVAL[timeframe], 120)
    main = analyze(main_candles)
    confirm = analyze(confirm_candles)
    direction = raw_direction(main)
    confirm_direction = raw_direction(confirm)
    structure = main["structure"]
    confirm_structure = confirm["structure"]
    reasons = []
    score = 0
    hard_blocks = []

    if direction in ("CALL", "PUT") and direction == confirm_direction:
        score += 15
    else:
        reasons.append("старший таймфрейм противоречит или не подтверждает направление")
        hard_blocks.append("нет подтверждения направления старшим таймфреймом")

    # Структура цены имеет приоритет над суммой индикаторных баллов.
    expected_structure = "BULLISH" if direction == "CALL" else "BEARISH"
    opposite_structure = "BEARISH" if direction == "CALL" else "BULLISH"
    if direction in ("CALL", "PUT") and structure["trend"] == expected_structure:
        score += 15
    else:
        reasons.append("локальная структура HH/HL или LH/LL не подтверждает направление")
        hard_blocks.append("локальная структура рынка не подтверждает направление")
    if direction in ("CALL", "PUT") and confirm_structure["trend"] == expected_structure:
        score += 8
    else:
        reasons.append("структура старшего таймфрейма не подтверждает направление")
        hard_blocks.append("нет структурного подтверждения старшего таймфрейма")

    if direction == "CALL":
        if main["ema9"] > main["ema21"] > main["ema50"] and main["price"] > main["ema50"]:
            score += 12
        else:
            reasons.append("EMA 9/21/50 не подтверждают восходящий тренд")
        if 52 < main["rsi"] < 65:
            score += 8
        else:
            reasons.append("RSI не подтверждает рост или близок к перекупленности")
        if main["macd"][0] > main["macd"][1] and main["macd"][2] > 0:
            score += 12
        else:
            reasons.append("MACD не подтверждает восходящий импульс")
        if main["stochastic"][0] > main["stochastic"][1] and main["stochastic"][0] < 85:
            score += 8
        else:
            reasons.append("Stochastic не подтверждает рост или находится высоко")
        if main["price"] > main["bb_middle"] and main["price"] < main["bb_upper"]:
            score += 4
        else:
            reasons.append("положение цены относительно Bollinger Bands неблагоприятно")
        if main["ema9"] > main["previous_ema9"]:
            score += 4
        else:
            reasons.append("EMA 9 теряет восходящий наклон")
        room = structure["resistance_distance_atr"]
        if room is not None:
            if room < 0.8:
                reasons.append("до локального сопротивления слишком мало места для движения вверх")
                hard_blocks.append("цена слишком близко к локальному сопротивлению")
            elif room >= 1.2:
                score += 8
            else:
                score += 3
        if structure["swept_high"]:
            reasons.append("возможный ложный пробой локального максимума")
            hard_blocks.append("обнаружен возможный ложный пробой сопротивления")
    elif direction == "PUT":
        if main["ema9"] < main["ema21"] < main["ema50"] and main["price"] < main["ema50"]:
            score += 12
        else:
            reasons.append("EMA 9/21/50 не подтверждают нисходящий тренд")
        if 35 < main["rsi"] < 48:
            score += 8
        else:
            reasons.append("RSI не подтверждает снижение или близок к перепроданности")
        if main["macd"][0] < main["macd"][1] and main["macd"][2] < 0:
            score += 12
        else:
            reasons.append("MACD не подтверждает нисходящий импульс")
        if main["stochastic"][0] < main["stochastic"][1] and main["stochastic"][0] > 15:
            score += 8
        else:
            reasons.append("Stochastic не подтверждает снижение или находится низко")
        if main["price"] < main["bb_middle"] and main["price"] > main["bb_lower"]:
            score += 4
        else:
            reasons.append("положение цены относительно Bollinger Bands неблагоприятно")
        if main["ema9"] < main["previous_ema9"]:
            score += 4
        else:
            reasons.append("EMA 9 теряет нисходящий наклон")
        room = structure["support_distance_atr"]
        if room is not None:
            if room < 0.8:
                reasons.append("до локальной поддержки слишком мало места для движения вниз")
                hard_blocks.append("цена слишком близко к локальной поддержке")
            elif room >= 1.2:
                score += 8
            else:
                score += 3
        if structure["swept_low"]:
            reasons.append("возможный ложный пробой локального минимума")
            hard_blocks.append("обнаружен возможный ложный пробой поддержки")
    else:
        reasons.append("EMA 9 и EMA 21 не определяют направление")
        hard_blocks.append("направление не определено")

    # Дополнительная проверка последней полностью закрытой свечи.
    last_candle = main_candles[-1]
    if direction == "CALL" and not (last_candle["close"] > last_candle["open"] and
                                      main["price"] > main["previous_price"]):
        reasons.append("последняя закрытая свеча не подтверждает движение вверх")
        hard_blocks.append("нет подтверждения бычьей свечой")
    elif direction == "PUT" and not (last_candle["close"] < last_candle["open"] and
                                       main["price"] < main["previous_price"]):
        reasons.append("последняя закрытая свеча не подтверждает движение вниз")
        hard_blocks.append("нет подтверждения медвежьей свечой")

    if main["adx"] >= 25:
        score += 12
    else:
        reasons.append("ADX ниже 25: сила тренда недостаточна для строгого режима")
        hard_blocks.append("ADX ниже минимального уровня 25")

    atr_ratio = main["atr"] / main["price"] if main["price"] else 0
    if atr_ratio < 0.00002:
        reasons.append("волатильность слишком низкая")
        hard_blocks.append("слишком низкая волатильность")
    elif atr_ratio > 0.003:
        reasons.append("аномально высокая волатильность")
        hard_blocks.append("аномально высокая волатильность")
    else:
        score += 4

    if main["bb_width_pct"] < 0.025:
        reasons.append("узкие Bollinger Bands: вероятен боковой рынок")
        hard_blocks.append("Bollinger Bands указывают на сжатие рынка")
    else:
        score += 4

    ema_distance = abs(main["price"] - main["ema9"])
    if main["atr"] > 0 and ema_distance <= 0.6 * main["atr"]:
        score += 4
    else:
        reasons.append("цена слишком далеко от EMA 9: возможен поздний вход")
        hard_blocks.append("возможен поздний вход")

    score = max(0, min(100, score))
    hard_block = bool(hard_blocks) or score < SIGNAL_SCORE_MINIMUM
    signal = direction if not hard_block else "NO SIGNAL"
    if signal == "NO SIGNAL" and not reasons:
        reasons.append("технические условия недостаточно согласованы")
    strength = "Сильная согласованность" if score >= 85 else (
        "Достаточная согласованность" if score >= 70 else "Слабая согласованность")
    return {"symbol": symbol, "timeframe": timeframe, "signal": signal,
            "score": score, "strength": strength, "main": main,
            "confirm": confirm, "candles": main_candles,
            "hard_blocks": hard_blocks,
            "reason": "; ".join(dict.fromkeys(reasons))}


def price_format(symbol, value):
    decimals = 3 if "JPY" in symbol else 5
    return f"{value:.{decimals}f}"


def render_result(result, alert=False, expiration=None):
    main, confirm = result["main"], result["confirm"]
    signal = result["signal"]
    icon = "🟢" if signal == "CALL" else "🔴" if signal == "PUT" else "⚪"
    title = "🚨 НОВЫЙ СИГНАЛ" if alert else "📊 АНАЛИЗ РЫНКА"
    exp_text = EXPIRATIONS.get(str(expiration), "не выбрана") if expiration else "не выбрана"
    return (
        f"{title}\n\nПара: {result['symbol']}\n"
        f"Таймфрейм анализа: {TIMEFRAMES[result['timeframe']]['label']}\n"
        f"Экспирация: {exp_text}\n"
        f"Техническая оценка: {result['score']}/100 (порог: {SIGNAL_SCORE_MINIMUM})\nОценка: {result['strength']}\n\n"
        f"Цена: {price_format(result['symbol'], main['price'])}\n"
        f"EMA 9 / 21 / 50: {price_format(result['symbol'], main['ema9'])} / "
        f"{price_format(result['symbol'], main['ema21'])} / {price_format(result['symbol'], main['ema50'])}\n"
        f"RSI 14: {main['rsi']:.1f} | ADX 14: {main['adx']:.1f}\n"
        f"MACD: {main['macd'][0]:.6f} | Stochastic %K/%D: "
        f"{main['stochastic'][0]:.1f}/{main['stochastic'][1]:.1f}\n"
        f"ATR 14: {main['atr']:.6f} | Bollinger width: {main['bb_width_pct']:.3f}%\n"
        f"Подтверждение старшего ТФ: {raw_direction(confirm)}\n"
        f"Структура рынка: { {'BULLISH': 'HH/HL — восходящая', 'BEARISH': 'LH/LL — нисходящая', 'MIXED': 'смешанная/неподтверждённая'}.get(main['structure']['trend'], 'не определена') }\n"
        f"Локальная поддержка: {price_format(result['symbol'], main['structure']['support']) if main['structure']['support'] is not None else 'нет подтверждённой'}\n"
        f"Локальное сопротивление: {price_format(result['symbol'], main['structure']['resistance']) if main['structure']['resistance'] is not None else 'нет подтверждённого'}\n"
        f"Закрытая свеча (Москва): {main['candle_time']}\nРасчёт (Москва): {fmt_time()}\n\n"
        f"Фильтры строгого режима: {result['reason'] or 'противоречий не обнаружено'}\n\n"
        "Важно: 85/100 — техническая оценка согласованности, а не вероятность выигрыша. "
        "Сигнал не гарантирует результат.\n\n"
        f"СИГНАЛ: {signal} {icon}"
    )


def result_keyboard(signal_id):
    return {"inline_keyboard": [[
        {"text": "✅ WIN", "callback_data": f"result:WIN:{signal_id}"},
        {"text": "❌ LOSS", "callback_data": f"result:LOSS:{signal_id}"},
        {"text": "➖ DRAW", "callback_data": f"result:DRAW:{signal_id}"}
    ]]}


def pair_menu():
    rows = []
    for i in range(0, len(PAIRS), 2):
        rows.append([{"text": pair, "callback_data": "pair:" + pair.replace("/", "")}
                     for pair in PAIRS[i:i + 2]])
    rows.append([{"text": "📈 Статистика", "callback_data": "stats"},
                 {"text": "📡 API", "callback_data": "api"}])
    return {"inline_keyboard": rows}


def timeframe_menu():
    rows = [[{"text": item["label"], "callback_data": "tf:" + key}]
            for key, item in TIMEFRAMES.items()]
    rows.append([{"text": "⬅️ Выбрать другую пару", "callback_data": "back_pairs"}])
    return {"inline_keyboard": rows}


def expiration_menu():
    rows = [[{"text": label, "callback_data": "exp:" + minutes}]
            for minutes, label in EXPIRATIONS.items()]
    rows.append([{"text": "⬅️ Назад к таймфрейму", "callback_data": "back_tf"}])
    return {"inline_keyboard": rows}


def observation_menu():
    return {"inline_keyboard": [
        [{"text": "⏹ Остановить наблюдение", "callback_data": "stop"}],
        [{"text": "📊 Мой статус", "callback_data": "status"},
         {"text": "📈 Статистика", "callback_data": "stats"}],
        [{"text": "🔄 Выбрать другую пару", "callback_data": "back_pairs"}]
    ]}


def main_menu():
    return {"inline_keyboard": [
        [{"text": "▶️ СТАРТ — анализ всех 7 пар", "callback_data": "scan_all_start"}],
        [{"text": "⏹ СТОП — остановить сканирование", "callback_data": "scan_all_stop"}],
        [{"text": "🤖 AUTO DEMO — ВКЛ", "callback_data": "demo_on"},
         {"text": "⏸ AUTO DEMO — ВЫКЛ", "callback_data": "demo_off"}],
        [{"text": "📊 Статус сканера", "callback_data": "scan_all_status"}],
        [{"text": "📋 Мои виртуальные сделки", "callback_data": "demo_trades"}],
        [{"text": "🤖 Статус AUTO DEMO", "callback_data": "demo_status"}],
        [{"text": "🔎 Анализ одной пары", "callback_data": "back_pairs"}],
        [{"text": "📈 Статистика", "callback_data": "stats"},
         {"text": "📡 API", "callback_data": "api"}],
    ]}


def send_main_menu(chat_id, text="Выбери действие:"):
    telegram_send(chat_id, text, main_menu())


def send_pair_menu(chat_id, text="Выбери валютную пару:"):
    telegram_send(chat_id, text, pair_menu())


def send_timeframe_menu(chat_id, symbol):
    telegram_send(chat_id, f"Выбрана {symbol}. Теперь выбери таймфрейм:", timeframe_menu())


@contextmanager
def db_connect():
    conn = sqlite3.connect(DB_PATH, timeout=20)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_db():
    with db_connect() as conn:
        conn.execute("""CREATE TABLE IF NOT EXISTS signals (
            id TEXT PRIMARY KEY, chat_id INTEGER NOT NULL, symbol TEXT NOT NULL,
            timeframe TEXT NOT NULL, expiration INTEGER NOT NULL, direction TEXT NOT NULL,
            score INTEGER NOT NULL, signal_time TEXT NOT NULL, signal_price REAL NOT NULL,
            manual_result TEXT, manual_time TEXT, auto_result TEXT, auto_checked INTEGER NOT NULL DEFAULT 0
        )""")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_signals_open ON signals(symbol,timeframe,auto_checked)")
        conn.execute("""CREATE TABLE IF NOT EXISTS demo_trades (
            id TEXT PRIMARY KEY, chat_id INTEGER NOT NULL, symbol TEXT NOT NULL,
            timeframe TEXT NOT NULL, direction TEXT NOT NULL, score INTEGER NOT NULL,
            entry_time TEXT NOT NULL, entry_price REAL NOT NULL, expiration INTEGER NOT NULL,
            outcome TEXT, exit_time TEXT, exit_price REAL
        )""")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_demo_open ON demo_trades(symbol,timeframe,outcome)")
        conn.execute("""CREATE TABLE IF NOT EXISTS demo_settings (
            chat_id INTEGER PRIMARY KEY, enabled INTEGER NOT NULL DEFAULT 0,
            updated_at TEXT NOT NULL
        )""")
        # Restore AUTO DEMO preferences after a process restart.
        enabled_rows = conn.execute("SELECT chat_id FROM demo_settings WHERE enabled=1").fetchall()
        demo_chats.update(int(row["chat_id"]) for row in enabled_rows)


def record_signal(result, chat_id, expiration):
    signal_id = uuid.uuid4().hex[:12]
    with db_connect() as conn:
        conn.execute("""INSERT INTO signals
            (id,chat_id,symbol,timeframe,expiration,direction,score,signal_time,signal_price)
            VALUES (?,?,?,?,?,?,?,?,?)""",
            (signal_id, int(chat_id), result["symbol"], result["timeframe"], int(expiration),
             result["signal"], int(result["score"]), result["main"]["candle_time"],
             float(result["main"]["price"])))
    return signal_id


def set_demo_enabled(chat_id, enabled):
    chat_id = int(chat_id)
    with db_connect() as conn:
        conn.execute("""INSERT INTO demo_settings(chat_id,enabled,updated_at) VALUES(?,?,?)
            ON CONFLICT(chat_id) DO UPDATE SET enabled=excluded.enabled, updated_at=excluded.updated_at""",
            (chat_id, 1 if enabled else 0, fmt_time()))
    if enabled:
        demo_chats.add(chat_id)
    else:
        demo_chats.discard(chat_id)


def demo_trades_text(chat_id, limit=15):
    """Show open virtual trades and the latest completed trades for one chat."""
    with db_connect() as conn:
        open_rows = conn.execute("""SELECT * FROM demo_trades WHERE chat_id=? AND outcome IS NULL
            ORDER BY entry_time DESC LIMIT ?""", (int(chat_id), int(limit))).fetchall()
        recent_rows = conn.execute("""SELECT * FROM demo_trades WHERE chat_id=? AND outcome IS NOT NULL
            ORDER BY exit_time DESC LIMIT 8""", (int(chat_id),)).fetchall()

    lines = ["📋 МОИ ВИРТУАЛЬНЫЕ СДЕЛКИ", "Реальные ордера не отправляются.", ""]
    if open_rows:
        lines.append(f"🟡 ОТКРЫТЫЕ: {len(open_rows)}")
        now = moscow_now()
        for row in open_rows:
            try:
                entered = datetime.strptime(row["entry_time"], "%Y-%m-%d %H:%M:%S").replace(tzinfo=MOSCOW_TZ)
                deadline = entered.timestamp() + int(row["expiration"]) * 60
                remaining = max(0, int(deadline - now.timestamp()))
                remaining_text = f"{remaining // 60}м {remaining % 60}с" if remaining else "ожидает обновления котировок"
            except (TypeError, ValueError):
                remaining_text = "время уточняется"
            lines.append(
                f"• {row['symbol']} | {row['direction']} | {row['timeframe']}\n"
                f"  Вход: {float(row['entry_price']):.5f} | Экспирация: {row['expiration']} мин\n"
                f"  До срока: {remaining_text} | ID: {row['id']}"
            )
    else:
        lines.append("🟡 Открытых виртуальных сделок нет.")

    lines.append("\n🕘 ПОСЛЕДНИЕ ЗАКРЫТЫЕ")
    if recent_rows:
        for row in recent_rows:
            icon = {"WIN": "✅", "LOSS": "❌", "DRAW": "➖"}.get(row["outcome"], "•")
            lines.append(
                f"{icon} {row['symbol']} {row['direction']} — {row['outcome']}\n"
                f"  Вход {float(row['entry_price']):.5f} → выход "
                f"{float(row['exit_price']):.5f} | {row['expiration']} мин | {row['exit_time']}"
            )
    else:
        lines.append("Закрытых виртуальных сделок пока нет.")
    lines.append("\nТаймер ориентировочный. Итог фиксируется после получения нужной закрытой свечи от Twelve Data.")
    return "\n".join(lines)


def demo_status_text(chat_id):
    with db_connect() as conn:
        count = conn.execute("SELECT COUNT(*) n FROM demo_trades WHERE chat_id=? AND outcome IS NULL",
                             (int(chat_id),)).fetchone()["n"]
    return ("🤖 AUTO DEMO: ВКЛЮЧЁН" if chat_id in demo_chats else "⏸ AUTO DEMO: ВЫКЛЮЧЕН") + \
           f"\nОткрытых виртуальных сделок: {count}\nРеальные сделки не совершаются."


def mark_manual_result(signal_id, chat_id, outcome):
    if outcome not in ("WIN", "LOSS", "DRAW"):
        return False, "Неизвестный результат"
    with db_connect() as conn:
        cur = conn.execute("""UPDATE signals SET manual_result=?, manual_time=?
            WHERE id=? AND chat_id=? AND manual_result IS NULL""",
            (outcome, fmt_time(), signal_id, int(chat_id)))
        if cur.rowcount:
            return True, "Результат сохранён"
        row = conn.execute("SELECT chat_id,manual_result FROM signals WHERE id=?", (signal_id,)).fetchone()
        if row is None or int(row["chat_id"]) != int(chat_id):
            return False, "Сигнал не найден"
        return False, "Результат уже был отмечен"


def stats_text():
    with db_connect() as conn:
        total = conn.execute("SELECT COUNT(*) n FROM signals").fetchone()["n"]
        marked = conn.execute("SELECT COUNT(*) n FROM signals WHERE manual_result IS NOT NULL").fetchone()["n"]
        wins = conn.execute("SELECT COUNT(*) n FROM signals WHERE manual_result='WIN'").fetchone()["n"]
        losses = conn.execute("SELECT COUNT(*) n FROM signals WHERE manual_result='LOSS'").fetchone()["n"]
        draws = conn.execute("SELECT COUNT(*) n FROM signals WHERE manual_result='DRAW'").fetchone()["n"]
        auto_w = conn.execute("SELECT COUNT(*) n FROM signals WHERE auto_result='WIN'").fetchone()["n"]
        auto_l = conn.execute("SELECT COUNT(*) n FROM signals WHERE auto_result='LOSS'").fetchone()["n"]
        auto_d = conn.execute("SELECT COUNT(*) n FROM signals WHERE auto_result='DRAW'").fetchone()["n"]
        by_exp = conn.execute("""SELECT expiration, COUNT(*) total,
            SUM(CASE WHEN manual_result='WIN' THEN 1 ELSE 0 END) wins,
            SUM(CASE WHEN manual_result='LOSS' THEN 1 ELSE 0 END) losses
            FROM signals WHERE manual_result IS NOT NULL GROUP BY expiration ORDER BY expiration""").fetchall()
        by_pair = conn.execute("""SELECT symbol, COUNT(*) total,
            SUM(CASE WHEN manual_result='WIN' THEN 1 ELSE 0 END) wins,
            SUM(CASE WHEN manual_result='LOSS' THEN 1 ELSE 0 END) losses
            FROM signals WHERE manual_result IS NOT NULL GROUP BY symbol ORDER BY symbol""").fetchall()
        by_timeframe = conn.execute("""SELECT timeframe, COUNT(*) total,
            SUM(CASE WHEN manual_result='WIN' THEN 1 ELSE 0 END) wins,
            SUM(CASE WHEN manual_result='LOSS' THEN 1 ELSE 0 END) losses
            FROM signals WHERE manual_result IS NOT NULL GROUP BY timeframe ORDER BY timeframe""").fetchall()
    decisive = wins + losses
    rate = (100 * wins / decisive) if decisive else None
    with db_connect() as conn:
        demo_total = conn.execute("SELECT COUNT(*) n FROM demo_trades WHERE outcome IS NOT NULL").fetchone()["n"]
        demo_w = conn.execute("SELECT COUNT(*) n FROM demo_trades WHERE outcome='WIN'").fetchone()["n"]
        demo_l = conn.execute("SELECT COUNT(*) n FROM demo_trades WHERE outcome='LOSS'").fetchone()["n"]
        demo_d = conn.execute("SELECT COUNT(*) n FROM demo_trades WHERE outcome='DRAW'").fetchone()["n"]
        demo_open = conn.execute("SELECT COUNT(*) n FROM demo_trades WHERE outcome IS NULL").fetchone()["n"]
    demo_decisive = demo_w + demo_l
    demo_rate = (100 * demo_w / demo_decisive) if demo_decisive else None
    lines = ["📈 СТАТИСТИКА AI MARKET SIGNALS PRO v7.2",
             f"Всего сигналов: {total}", f"Отмечено вручную: {marked}",
             f"WIN: {wins} | LOSS: {losses} | DRAW: {draws}",
             f"Win Rate (без DRAW): {rate:.1f}%" if rate is not None else "Win Rate: пока нет WIN/LOSS",
             "", "Автоматическая оценка движения по выбранной экспирации "
             f"(ориентировочно по закрытию свечи): W {auto_w} / L {auto_l} / D {auto_d}",
             "", "Ручные результаты по экспирации:"]
    if by_exp:
        for row in by_exp:
            lines.append(f"{row['expiration']} мин: {row['wins'] or 0} WIN / {row['losses'] or 0} LOSS")
    else:
        lines.append("Пока нет отмеченных сделок.")
    lines.append("\nРучные результаты по валютным парам:")
    if by_pair:
        for row in by_pair:
            lines.append(f"{row['symbol']}: {row['wins'] or 0} WIN / {row['losses'] or 0} LOSS")
    else:
        lines.append("Пока нет отмеченных сделок.")
    lines.append("\nРучные результаты по таймфреймам:")
    if by_timeframe:
        for row in by_timeframe:
            label = TIMEFRAMES.get(row['timeframe'], {}).get('label', row['timeframe'])
            lines.append(f"{label}: {row['wins'] or 0} WIN / {row['losses'] or 0} LOSS")
    else:
        lines.append("Пока нет отмеченных сделок.")
    lines.append("\nРучные отметки и автоматическая оценка хранятся отдельно. "
                 "SQLite-файл на Render Free может быть потерян при пересоздании/перезапуске экземпляра без постоянного диска.")
    return "\n".join(lines)


def update_outcomes(result):
    times = [c["time"] for c in result["candles"]]
    closes = [c["close"] for c in result["candles"]]
    with db_connect() as conn:
        rows = conn.execute("""SELECT id,signal_time,signal_price,direction,expiration,timeframe FROM signals
            WHERE symbol=? AND timeframe=? AND auto_checked=0""",
            (result["symbol"], result["timeframe"])).fetchall()
        candle_seconds = TIMEFRAMES[result["timeframe"]]["seconds"]
        for item in rows:
            try:
                index = times.index(item["signal_time"])
            except ValueError:
                continue
            horizon = max(1, math.ceil((int(item["expiration"]) * 60) / candle_seconds))
            target_index = index + horizon
            if target_index >= len(closes):
                continue
            difference = closes[target_index] - float(item["signal_price"])
            outcome = "DRAW" if abs(difference) < 1e-12 else (
                "WIN" if (difference > 0 and item["direction"] == "CALL") or
                         (difference < 0 and item["direction"] == "PUT") else "LOSS")
            conn.execute("UPDATE signals SET auto_result=?, auto_checked=1 WHERE id=?",
                         (outcome, item["id"]))
        demo_rows = conn.execute("""SELECT id,chat_id,symbol,timeframe,direction,entry_time,entry_price,expiration
            FROM demo_trades WHERE symbol=? AND timeframe=? AND outcome IS NULL""",
            (result["symbol"], result["timeframe"])).fetchall()
        completed = []
        for item in demo_rows:
            try:
                entry_index = times.index(item["entry_time"])
            except ValueError:
                continue
            horizon = max(1, math.ceil((int(item["expiration"]) * 60) / candle_seconds))
            exit_index = entry_index + horizon
            if exit_index >= len(closes):
                continue
            exit_price = float(closes[exit_index])
            difference = exit_price - float(item["entry_price"])
            outcome = "DRAW" if abs(difference) < 1e-12 else (
                "WIN" if (difference > 0 and item["direction"] == "CALL") or
                         (difference < 0 and item["direction"] == "PUT") else "LOSS")
            conn.execute("""UPDATE demo_trades SET outcome=?,exit_time=?,exit_price=? WHERE id=?""",
                         (outcome, times[exit_index], exit_price, item["id"]))
            completed.append({
                "id": item["id"], "chat_id": int(item["chat_id"]),
                "symbol": item["symbol"], "timeframe": item["timeframe"],
                "direction": item["direction"], "entry_price": float(item["entry_price"]),
                "exit_price": exit_price, "expiration": int(item["expiration"]),
                "outcome": outcome, "exit_time": times[exit_index]
            })
    return completed


def notify_demo_completions(completed):
    for trade in completed or []:
        telegram_send(
            trade["chat_id"],
            "🏁 ВИРТУАЛЬНАЯ СДЕЛКА ЗАКРЫТА\n\n"
            f"Пара: {trade['symbol']}\nНаправление: {trade['direction']}\n"
            f"Результат: {trade['outcome']}\n"
            f"Вход: {trade['entry_price']:.5f}\nВыход: {trade['exit_price']:.5f}\n"
            f"Экспирация: {trade['expiration']} мин\nВремя закрытия (Москва): {trade['exit_time']}\n\n"
            "Это виртуальная оценка движения цены, не реальная сделка."
        )


def analyze_once(chat_id, symbol, timeframe, expiration="1"):
    telegram_send(chat_id, f"⏳ Анализирую {symbol}, {TIMEFRAMES[timeframe]['label']}…")
    try:
        result = evaluate(symbol, timeframe)
        completed = update_outcomes(result)
        notify_demo_completions(completed)
        telegram_send(chat_id, render_result(result, expiration=expiration))
    except Exception as exc:
        logger.exception("Analysis failed for %s %s", symbol, timeframe)
        telegram_send(chat_id, f"Не удалось выполнить анализ: {exc}")


def start_observation(chat_id, symbol, timeframe, expiration="1"):
    with state_lock:
        subscriptions[chat_id] = {
            "symbol": symbol,
            "timeframe": timeframe,
            "expiration": str(expiration),
            "next_run": 0,
            "last_candle": None,
            "last_signal": None,
            "last_alert_time": 0,
        }
    telegram_send(
        chat_id,
        "✅ Наблюдение включено.\n"
        f"Пара: {symbol}\nТаймфрейм: {TIMEFRAMES[timeframe]['label']}\nЭкспирация: {EXPIRATIONS.get(str(expiration), '1 минута')}\n"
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
        expiration = sub.get("expiration", "1")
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
                    signal_id = record_signal(result, chat_id, expiration)
                    markup = result_keyboard(signal_id)
                    markup["inline_keyboard"].extend(observation_menu()["inline_keyboard"])
                    telegram_send(chat_id, render_result(result, alert=True, expiration=expiration), markup)
            else:
                with state_lock:
                    current = subscriptions.get(chat_id)
                    if current is not None:
                        current["last_signal"] = None
                if force:
                    telegram_send(chat_id, render_result(result, expiration=expiration), observation_menu())
    except Exception as exc:
        logger.exception("Observation failed for %s %s", symbol, timeframe)
        telegram_send(chat_id, f"⚠️ Ошибка наблюдения: {exc}\nБот попробует повторить позже.")
        with state_lock:
            if chat_id in subscriptions:
                subscriptions[chat_id]["next_run"] = time.time() + 90


def start_all_pairs_scan(chat_id):
    with state_lock:
        already_active = chat_id in all_pairs_subscriptions
        if not already_active:
            all_pairs_subscriptions[chat_id] = {
                "active": True,
                "expiration": "15",
                "timeframe": "1m",
                "started_at": fmt_time(),
                "per_pair": {pair: {"last_candle": None, "last_signal": None}
                             for pair in PAIRS},
            }
        # Avoid running the old single-pair watcher for the same chat at once.
        subscriptions.pop(chat_id, None)
    telegram_send(
        chat_id,
        (("🟢 СКАНЕР ВСЕХ 7 ПАР УЖЕ РАБОТАЕТ\n\n" if already_active else
          "🟢 СКАНЕР ВСЕХ 7 ПАР ЗАПУЩЕН\n\n") +
         "Основной анализ: 1 минута\nПодтверждение направления: 5 минут\nЭкспирация: 15 минут\n"
         "Каждая пара проверяется примерно раз в минуту.\n"
         "Для экономии бесплатной API-квоты 5-минутные свечи строятся локально из пяти закрытых 1-минутных свечей.\n\n"
         "Сигналы рассматриваются только после закрытия новой минутной свечи и прохождения строгих фильтров.\n"
         "Остановка — кнопка СТОП ниже. На Render Free фоновые процессы могут прерываться при сне или перезапуске."),
        main_menu()
    )


def stop_all_pairs_scan(chat_id):
    with state_lock:
        existed = all_pairs_subscriptions.pop(chat_id, None)
    return bool(existed)


def record_demo_trade(result, chat_id, expiration="15"):
    """Create a virtual position only. This function has no broker/execution API."""
    trade_id = uuid.uuid4().hex[:12]
    with db_connect() as conn:
        conn.execute("""INSERT INTO demo_trades
            (id,chat_id,symbol,timeframe,direction,score,entry_time,entry_price,expiration)
            VALUES (?,?,?,?,?,?,?,?,?)""",
            (trade_id, int(chat_id), result["symbol"], result["timeframe"],
             result["signal"], int(result["score"]), result["main"]["candle_time"],
             float(result["main"]["price"]), int(expiration)))
    return trade_id


def process_all_pairs_result(chat_id, result):
    pair = result["symbol"]
    candle_time = result["main"]["candle_time"]
    with state_lock:
        sub = all_pairs_subscriptions.get(chat_id)
        if not sub or not sub.get("active"):
            return
        pair_state = sub["per_pair"].setdefault(pair, {"last_candle": None, "last_signal": None})
        if pair_state.get("last_candle") == candle_time:
            return
        pair_state["last_candle"] = candle_time
        previous_signal = pair_state.get("last_signal")
        if result["signal"] in ("CALL", "PUT"):
            pair_state["last_signal"] = result["signal"]
        else:
            pair_state["last_signal"] = None
        should_alert = result["signal"] in ("CALL", "PUT") and result["signal"] != previous_signal
        expiration = sub.get("expiration", "15")

    if should_alert:
        signal_id = record_signal(result, chat_id, expiration)
        demo_active = chat_id in demo_chats
        demo_id = record_demo_trade(result, chat_id, expiration) if demo_active else None
        demo_note = "\n🤖 Виртуальная сделка AUTO DEMO открыта." if demo_id else ""
        telegram_send(
            chat_id,
            render_result(result, alert=True, expiration=expiration) +
            "\n\n🤖 Режим: автоматическое сканирование 7 пар" + demo_note,
            result_keyboard(signal_id)
        )


def all_pairs_scheduler_loop():
    logger.info("v7.2 all-pairs scanner started")
    spacing = 60.0 / max(1, len(PAIRS))
    while True:
        with state_lock:
            active = bool(all_pairs_subscriptions)
        if not active:
            time.sleep(2)
            continue

        cycle_started = time.monotonic()
        for index, pair in enumerate(PAIRS):
            with state_lock:
                active_chats = list(all_pairs_subscriptions.keys())
            if not active_chats:
                break
            try:
                # One Twelve Data request per pair. The 5m confirmation series
                # is aggregated locally from the same closed 1m data, keeping
                # the seven-pair scan within the free plan's conservative
                # seven-requests-per-minute bot budget.
                main_candles = fetch_candles(pair, "1min", 300)
                confirm_candles = aggregate_candles(main_candles, 300)
                if len(confirm_candles) < 55:
                    raise RuntimeError(
                        "Недостаточно полных закрытых 5-минутных свечей для подтверждения тренда."
                    )
                result = evaluate(
                    pair, "1m", main_candles=main_candles,
                    confirm_candles=confirm_candles
                )
                completed = update_outcomes(result)
                notify_demo_completions(completed)
                with state_lock:
                    active_chats = list(all_pairs_subscriptions.keys())
                for chat_id in active_chats:
                    process_all_pairs_result(chat_id, result)
            except Exception as exc:
                logger.exception("All-pairs scan failed for %s", pair)
                with state_lock:
                    active_chats = list(all_pairs_subscriptions.keys())
                for chat_id in active_chats:
                    telegram_send(chat_id, f"⚠️ Не удалось проверить {pair}: {exc}")

            # Spread seven requests across roughly one minute. API throttling
            # may extend the cycle if other bot actions use the same key.
            target = cycle_started + (index + 1) * spacing
            delay = target - time.monotonic()
            if delay > 0:
                time.sleep(delay)


def scheduler_loop():
    logger.info("v7.2 observation scheduler started")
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
        threading.Thread(target=all_pairs_scheduler_loop, daemon=True, name="all-pairs-scanner").start()


@app.route("/", methods=["GET"])
def health():
    return {
        "status": "ok",
        "service": "AI Market Signals PRO",
        "version": "7.2",
        "source": "Twelve Data",
        "timezone": "Europe/Moscow",
        "pairs": PAIRS,
        "timeframes": list(TIMEFRAMES.keys()),
        "expirations_minutes": [1, 3, 5, 15],
        "minimum_technical_score": SIGNAL_SCORE_MINIMUM,
        "observation": "single-pair watcher and opt-in all-seven-pairs scanner; in-process and may pause on Render Free sleep/restart",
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

        if data == "demo_on":
            set_demo_enabled(chat_id, True)
            answer_callback(callback_id, "AUTO DEMO включён")
            telegram_send(chat_id, "🤖 AUTO DEMO ВКЛЮЧЁН. При новых подтверждённых сигналах будут создаваться только виртуальные сделки. Реальные ордера не отправляются. Для открытия виртуальных сделок также запусти сканер.", main_menu())
            return "ok", 200

        if data == "demo_off":
            set_demo_enabled(chat_id, False)
            answer_callback(callback_id, "AUTO DEMO выключен")
            telegram_send(chat_id, "⏸ AUTO DEMO выключен. Уже открытые виртуальные сделки будут рассчитаны до экспирации.", main_menu())
            return "ok", 200

        if data == "demo_trades":
            answer_callback(callback_id, "Список виртуальных сделок")
            telegram_send(chat_id, demo_trades_text(chat_id), main_menu())
            return "ok", 200

        if data == "demo_status":
            answer_callback(callback_id, "Статус AUTO DEMO")
            telegram_send(chat_id, demo_status_text(chat_id), main_menu())
            return "ok", 200

        if data == "scan_all_start":
            answer_callback(callback_id, "Запускаю сканирование всех 7 пар")
            start_all_pairs_scan(chat_id)
            return "ok", 200

        if data == "scan_all_stop":
            existed = stop_all_pairs_scan(chat_id)
            answer_callback(callback_id, "Сканирование остановлено" if existed else "Сканер не запущен")
            telegram_send(chat_id, "⏹ Сканирование всех пар остановлено." if existed
                          else "Сканирование сейчас не активно.", main_menu())
            return "ok", 200

        if data == "scan_all_status":
            with state_lock:
                active = chat_id in all_pairs_subscriptions
                started_at = all_pairs_subscriptions.get(chat_id, {}).get("started_at")
            answer_callback(callback_id, "Статус сканера")
            if active:
                telegram_send(chat_id,
                    "🟢 Сканер активен\nВсе 7 валютных пар\nАнализ: 1 минута\nПодтверждение: 5 минут\nЭкспирация: 15 минут\n"
                    f"Запущен: {started_at}\nКаждая пара проверяется примерно раз в минуту.",
                    main_menu())
            else:
                telegram_send(chat_id, "⚪ Сканер остановлен.", main_menu())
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
            pending_timeframe[chat_id] = timeframe
            answer_callback(callback_id, "Выбери экспирацию")
            telegram_send(chat_id, "Теперь выбери экспирацию сделки:", expiration_menu())
            return "ok", 200

        if data.startswith("exp:"):
            expiration = data.split(":", 1)[1]
            symbol = pending_pair.get(chat_id)
            timeframe = pending_timeframe.get(chat_id)
            if expiration not in EXPIRATIONS or not symbol or timeframe not in TIMEFRAMES:
                answer_callback(callback_id, "Сначала выбери пару и таймфрейм")
                send_pair_menu(chat_id)
                return "ok", 200
            pending_expiration[chat_id] = expiration
            answer_callback(callback_id, "Экспирация выбрана")
            threading.Thread(target=start_observation,
                             args=(chat_id, symbol, timeframe, expiration), daemon=True).start()
            return "ok", 200

        if data == "back_tf":
            answer_callback(callback_id, "Выбор таймфрейма")
            symbol = pending_pair.get(chat_id)
            if symbol:
                send_timeframe_menu(chat_id, symbol)
            else:
                send_pair_menu(chat_id)
            return "ok", 200

        if data.startswith("result:"):
            parts = data.split(":", 2)
            if len(parts) == 3:
                ok, message_text = mark_manual_result(parts[2], chat_id, parts[1])
                answer_callback(callback_id, message_text)
            else:
                answer_callback(callback_id, "Некорректная отметка")
            return "ok", 200

        if data == "stop":
            with state_lock:
                existed_single = subscriptions.pop(chat_id, None)
                existed_all = all_pairs_subscriptions.pop(chat_id, None)
            existed = existed_single or existed_all
            answer_callback(callback_id, "Наблюдение остановлено" if existed else "Наблюдение не запущено")
            telegram_send(chat_id, "⏹ Наблюдение остановлено." if existed else "Сейчас наблюдение не активно.", main_menu())
            return "ok", 200

        if data == "back_pairs":
            answer_callback(callback_id, "Выбор пары")
            send_pair_menu(chat_id)
            return "ok", 200

        if data == "stats":
            answer_callback(callback_id, "Статистика")
            telegram_send(chat_id, stats_text())
            return "ok", 200

        if data == "api":
            answer_callback(callback_id, "Счётчик API")
            telegram_send(chat_id, api_usage_text())
            return "ok", 200

        if data == "status":
            with state_lock:
                sub = subscriptions.get(chat_id)
            answer_callback(callback_id, "Статус")
            if sub:
                telegram_send(chat_id, f"🟢 Наблюдение активно\n{sub['symbol']}\n"
                               f"Таймфрейм: {TIMEFRAMES[sub['timeframe']]['label']}\n"
                               f"Экспирация: {EXPIRATIONS.get(str(sub.get('expiration', '1')), '1 минута')}",
                               observation_menu())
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
        send_main_menu(
            chat_id,
            "AI Market Signals PRO v7.2\nЗапусти сканирование всех семи пар или выбери ручной анализ:"
        )
    elif command == "/scanall":
        start_all_pairs_scan(chat_id)
    elif command == "/stop":
        with state_lock:
            existed_single = subscriptions.pop(chat_id, None)
            existed_all = all_pairs_subscriptions.pop(chat_id, None)
        existed = existed_single or existed_all
        telegram_send(chat_id, "⏹ Наблюдение остановлено." if existed else "Наблюдение не активно.", main_menu())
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
    elif command in ("/trades", "/demotrades"):
        telegram_send(chat_id, demo_trades_text(chat_id), main_menu())
    elif command in ("/stats", "/performance"):
        telegram_send(chat_id, stats_text())
    elif command == "/api":
        telegram_send(chat_id, api_usage_text())
    elif command == "/status":
        with state_lock:
            all_scan = all_pairs_subscriptions.get(chat_id)
            sub = subscriptions.get(chat_id)
        if all_scan:
            telegram_send(chat_id, "🟢 Сканер активен: все 7 пар / анализ 1 минута / подтверждение 5 минут / экспирация 15 минут.", main_menu())
        elif sub:
            telegram_send(chat_id, f"🟢 Наблюдение активно: {sub['symbol']} / "
                           f"{TIMEFRAMES[sub['timeframe']]['label']} / "
                           f"экспирация {EXPIRATIONS.get(str(sub.get('expiration', '1')), '1 минута')}",
                           observation_menu())
        else:
            telegram_send(chat_id, "Наблюдение не активно.", pair_menu())
    else:
        telegram_send(chat_id, "Команды: /start, /menu, /signal, /stop, /status, /trades, /stats, /performance, /api")
    return "ok", 200


init_db()
start_scheduler_once()

if __name__ == "__main__":
    port = int(os.getenv("PORT", "10000"))
    app.run(host="0.0.0.0", port=port)
