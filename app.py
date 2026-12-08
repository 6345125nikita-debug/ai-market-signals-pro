import os
import time
import logging
import threading
from collections import deque, defaultdict
from datetime import datetime
from zoneinfo import ZoneInfo

import requests
from flask import Flask, request

# ============================================================
# AI Market Signals PRO v7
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
SIGNAL_SCORE_MINIMUM = int(os.getenv("SIGNAL_SCORE_MINIMUM", "65"))
ALERT_COOLDOWN_SECONDS = int(os.getenv("ALERT_COOLDOWN_SECONDS", "0"))
RESULT_HORIZON_CANDLES = 3
ENTRY_WAIT_CANDLES = max(3, int(os.getenv("ENTRY_WAIT_CANDLES", "6")))
ENTRY_MAX_WAIT_SECONDS = int(os.getenv("ENTRY_MAX_WAIT_SECONDS", "0"))  # 0 = timeframe * wait candles
ENTRY_PROXIMITY_PCT = float(os.getenv("ENTRY_PROXIMITY_PCT", "0.0008"))
ENTRY_ALERT_COOLDOWN = int(os.getenv("ENTRY_ALERT_COOLDOWN", "300"))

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


def evaluate(symbol, timeframe):
    main_candles = fetch_candles(symbol, TIMEFRAMES[timeframe]["api"], 150)
    confirm_candles = fetch_candles(symbol, CONFIRMATION_INTERVAL[timeframe], 100)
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

    signal = direction if direction in ("CALL", "PUT") and score >= SIGNAL_SCORE_MINIMUM else "NO SIGNAL"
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


def entry_mode_menu():
    return {"inline_keyboard": [
        [{"text": "🎯 После сигнала CALL/PUT", "callback_data": "mode:signal"}],
        [{"text": "🤖 Автономный поиск точки входа", "callback_data": "mode:auto"}],
        [{"text": "⬅️ К выбору пары", "callback_data": "back_pairs"}]
    ]}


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
        "📈 СТАТИСТИКА AI MARKET SIGNALS PRO",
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


def start_observation(chat_id, symbol, timeframe, mode="signal"):
    with state_lock:
        subscriptions[chat_id] = {
            "symbol": symbol,
            "timeframe": timeframe,
            "next_run": 0,
            "last_candle": None,
            "last_signal": None,
            "last_alert_time": 0,
            "mode": mode,
            "pending_entry": None,
            "last_entry_key": None,
            "last_entry_direction": None,
        }
    telegram_send(
        chat_id,
        "✅ Наблюдение включено.\n"
        f"Пара: {symbol}\nТаймфрейм: {TIMEFRAMES[timeframe]['label']}\n"
        f"Режим: {'после сигнала' if mode == 'signal' else 'автономный поиск'}.\n"
        "Бот будет ждать откат и подтверждение перед уведомлением о точке входа.\n"
        "Остановка: кнопка ниже или команда /stop.\n\n"
        "На бесплатном Render наблюдение может прерываться во время сна или перезапуска.",
        observation_menu()
    )
    run_subscription(chat_id, force=True)


def entry_wait_limit(timeframe):
    configured = ENTRY_MAX_WAIT_SECONDS
    return configured if configured > 0 else TIMEFRAMES[timeframe]["seconds"] * ENTRY_WAIT_CANDLES


def detect_entry_setup(result, direction):
    """Conservative pullback + resumption check using already-fetched candles."""
    candles = result["candles"]
    if len(candles) < 4:
        return False, "недостаточно свечей для подтверждения"
    main = result["main"]
    last, prev, before = candles[-1], candles[-2], candles[-3]
    price, ema9 = main["price"], main["ema9"]
    distance = abs(price - ema9) / max(abs(ema9), 1e-12)
    near_ema = distance <= ENTRY_PROXIMITY_PCT
    if direction == "CALL":
        pullback = prev["close"] <= before["close"] or prev["low"] <= ema9 * (1 + ENTRY_PROXIMITY_PCT)
        resumed = last["close"] > last["open"] and last["close"] > prev["close"] and price > ema9
    else:
        pullback = prev["close"] >= before["close"] or prev["high"] >= ema9 * (1 - ENTRY_PROXIMITY_PCT)
        resumed = last["close"] < last["open"] and last["close"] < prev["close"] and price < ema9
    if pullback and resumed and near_ema:
        return True, "цена протестировала область EMA 9 и свеча подтвердила возобновление движения"
    if not near_ema:
        return False, "ожидание отката к EMA 9"
    return False, "откат есть, но свечного подтверждения возобновления пока нет"


def entry_alert_text(result, direction, quality, reason, entry_price):
    return (
        "🎯 ВОЗМОЖНАЯ ТОЧКА ВХОДА\n\n"
        f"Пара: {result['symbol']}\nНаправление: {direction}\n"
        f"Таймфрейм: {TIMEFRAMES[result['timeframe']]['label']}\n"
        f"Текущая цена: {price_format(result['symbol'], result['main']['price'])}\n"
        f"Предполагаемая цена входа: {price_format(result['symbol'], entry_price)}\n"
        f"Качество условий: {quality}/100\n"
        f"Время (Москва): {fmt_time()}\n"
        f"Причина: {reason}\n\n"
        "Оценка отражает согласованность технических условий, а не вероятность прибыли. "
        "Это не гарантия результата; учитывай спред, задержку котировок и риск."
    )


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
        now = time.time()
        with state_lock:
            current = subscriptions.get(chat_id)
            if current is None:
                return
            current["last_candle"] = candle_time
            current["next_run"] = now + max(WATCHER_MIN_INTERVAL, TIMEFRAMES[timeframe]["seconds"])
            mode = current.get("mode", "signal")
            pending = current.get("pending_entry")
            previous_direction = current.get("last_signal")
            last_entry_direction = current.get("last_entry_direction")

        direction = result["signal"]
        suppress_rearm = False
        if pending:
            if direction != pending["direction"]:
                with state_lock:
                    current = subscriptions.get(chat_id)
                    if current:
                        current["pending_entry"] = None
                        current["last_signal"] = direction if direction in ("CALL", "PUT") else None
                telegram_send(chat_id, "⚠️ Ожидание точки входа отменено: исходный сигнал ослаб или изменился.", observation_menu())
                pending = None
                suppress_rearm = True
            elif now - pending["started"] > entry_wait_limit(timeframe):
                with state_lock:
                    current = subscriptions.get(chat_id)
                    if current:
                        current["pending_entry"] = None
                telegram_send(chat_id, "⌛ Поиск точки входа отменён: за отведённое время подходящий откат не сформировался.", observation_menu())
                pending = None
                suppress_rearm = True

        if direction in ("CALL", "PUT") and pending is None:
            is_new_signal = direction != previous_direction
            should_arm = not suppress_rearm and (is_new_signal or
                         (mode == "auto" and last_entry_direction != direction))
            if should_arm:
                with state_lock:
                    current = subscriptions.get(chat_id)
                    if current:
                        current["pending_entry"] = {"direction": direction, "started": now,
                                                    "signal_time": candle_time, "score": result["score"]}
                        current["last_signal"] = direction
                record_signal(result)
                telegram_send(chat_id,
                    f"🔎 Найдено направление {direction} по {symbol}.\n"
                    "Не входим сразу: ожидаю откат и подтверждение возобновления движения.",
                    observation_menu())
                pending = {"direction": direction, "started": now, "score": result["score"]}
        elif direction == "NO SIGNAL":
            with state_lock:
                current = subscriptions.get(chat_id)
                if current:
                    current["last_signal"] = None

        if pending and direction == pending["direction"]:
            ready, reason = detect_entry_setup(result, direction)
            if ready:
                with state_lock:
                    current = subscriptions.get(chat_id)
                    if current is None:
                        return
                    key = (symbol, timeframe, direction, candle_time)
                    duplicate = current.get("last_entry_key") == key
                    cooldown_ok = now - current.get("last_alert_time", 0) >= ENTRY_ALERT_COOLDOWN
                    if not duplicate and cooldown_ok:
                        current["last_entry_key"] = key
                        current["last_entry_direction"] = direction
                        current["last_alert_time"] = now
                        current["pending_entry"] = None
                if not duplicate and cooldown_ok:
                    telegram_send(chat_id, entry_alert_text(result, direction, result["score"], reason,
                                                             result["main"]["price"]), observation_menu())
        elif force:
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
def health():
    return {
        "status": "ok",
        "service": "AI Market Signals PRO",
        "version": "7",
        "source": "Twelve Data",
        "timezone": "Europe/Moscow",
        "pairs": PAIRS,
        "timeframes": list(TIMEFRAMES.keys()),
        "observation": "in-process; may pause on Render Free sleep/restart",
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
            answer_callback(callback_id, "Выбери режим поиска")
            pending_pair[chat_id] = {"symbol": symbol, "timeframe": timeframe}
            telegram_send(chat_id, "Выбери режим поиска точки входа:", entry_mode_menu())
            return "ok", 200

        if data.startswith("mode:"):
            mode = data.split(":", 1)[1]
            selection = pending_pair.get(chat_id)
            if mode not in ("signal", "auto") or not isinstance(selection, dict):
                answer_callback(callback_id, "Сначала выбери пару и таймфрейм")
                send_pair_menu(chat_id)
                return "ok", 200
            answer_callback(callback_id, "Запускаю поиск точки входа")
            threading.Thread(target=start_observation,
                             args=(chat_id, selection["symbol"], selection["timeframe"], mode),
                             daemon=True).start()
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
        send_pair_menu(
            chat_id,
            "AI Market Signals PRO v7\nВыбери валютную пару для анализа и наблюдения:"
        )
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
        telegram_send(chat_id, stats_text())
    elif command == "/api":
        telegram_send(chat_id, api_usage_text())
    elif command == "/status":
        with state_lock:
            sub = subscriptions.get(chat_id)
        if sub:
            telegram_send(chat_id, f"🟢 Наблюдение активно: {sub['symbol']} / "
                           f"{TIMEFRAMES[sub['timeframe']]['label']}", observation_menu())
        else:
            telegram_send(chat_id, "Наблюдение не активно.", pair_menu())
    else:
        telegram_send(chat_id, "Команды: /start, /menu, /signal, /stop, /status, /stats, /api")
    return "ok", 200


start_scheduler_once()

if __name__ == "__main__":
    port = int(os.getenv("PORT", "10000"))
    app.run(host="0.0.0.0", port=port)
