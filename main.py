from __future__ import annotations

import asyncio
import json
import math
import os
import statistics
import time
import socket
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any
from urllib.parse import quote
from zoneinfo import ZoneInfo

import aiohttp


APP_NAME = "Ahmed Pro Ultimate Signals v2.0 FINAL STABLE"
INTERVALS = ("15m", "1h", "4h", "1d", "1w")
HISTORY_LIMIT = 260
RIYADH = ZoneInfo("Asia/Riyadh")

REST_BASE = os.getenv("BINANCE_FUTURES_REST", "https://fapi.binance.com").rstrip("/")
WS_BASE = os.getenv("BINANCE_FUTURES_WS", "wss://fstream.binance.com/ws").rstrip("/")

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()

REST_CONCURRENCY = int(os.getenv("REST_CONCURRENCY", "16"))
REST_RPS = float(os.getenv("REST_RPS", "10"))
WS_STREAMS_PER_CONNECTION = int(os.getenv("WS_STREAMS_PER_CONNECTION", "180"))
TELEGRAM_MIN_INTERVAL = float(os.getenv("TELEGRAM_MIN_INTERVAL", "1.15"))
HEARTBEAT_SECONDS = int(os.getenv("HEARTBEAT_SECONDS", "300"))
TELEGRAM_STARTUP_TEST = os.getenv("TELEGRAM_STARTUP_TEST", "true").lower() == "true"
TELEGRAM_READY_MESSAGE = os.getenv("TELEGRAM_READY_MESSAGE", "true").lower() == "true"
MAX_ALERT_AGE_SECONDS = int(os.getenv("MAX_ALERT_AGE_SECONDS", "180"))

TOUCH_WINDOW = 3
COOLDOWN_BARS = 8
MIN_PRESSURE = 52.0
MIN_MOMENTUM_SCORE = 65.0
MIN_GOLD_SCORE = 78.0
BREAKOUT_LOOKBACK = 10
VOLUME_MULT = 1.5
BODY_ATR_MULT = 0.6


def require_env() -> None:
    if not TELEGRAM_BOT_TOKEN:
        raise RuntimeError("TELEGRAM_BOT_TOKEN غير موجود")
    if not TELEGRAM_CHAT_ID:
        raise RuntimeError("TELEGRAM_CHAT_ID غير موجود")


def clamp(value: float, low: float, high: float) -> float:
    return max(low, min(high, value))


def fmt_price(value: float) -> str:
    if value >= 1000:
        return f"{value:,.2f}"
    if value >= 1:
        return f"{value:.6f}".rstrip("0").rstrip(".")
    return f"{value:.10f}".rstrip("0").rstrip(".")


def saudi_time(ms: int | None = None) -> str:
    dt = datetime.now(timezone.utc) if ms is None else datetime.fromtimestamp(ms / 1000, tz=timezone.utc)
    return dt.astimezone(RIYADH).strftime("%d-%m-%Y %H:%M:%S")


def ema(values: list[float], length: int) -> list[float]:
    if not values:
        return []
    alpha = 2.0 / (length + 1.0)
    out = [values[0]]
    for value in values[1:]:
        out.append(alpha * value + (1.0 - alpha) * out[-1])
    return out


def sma(values: list[float], length: int) -> float:
    if len(values) < length:
        return math.nan
    return statistics.fmean(values[-length:])


def rsi(values: list[float], length: int = 14) -> float:
    if len(values) <= length:
        return math.nan
    gains = []
    losses = []
    for i in range(1, len(values)):
        change = values[i] - values[i - 1]
        gains.append(max(change, 0.0))
        losses.append(max(-change, 0.0))
    avg_gain = statistics.fmean(gains[:length])
    avg_loss = statistics.fmean(losses[:length])
    for i in range(length, len(gains)):
        avg_gain = (avg_gain * (length - 1) + gains[i]) / length
        avg_loss = (avg_loss * (length - 1) + losses[i]) / length
    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    return 100.0 - 100.0 / (1.0 + rs)


def true_ranges(highs: list[float], lows: list[float], closes: list[float]) -> list[float]:
    out = []
    for i in range(len(closes)):
        if i == 0:
            out.append(highs[i] - lows[i])
        else:
            out.append(max(highs[i] - lows[i], abs(highs[i] - closes[i - 1]), abs(lows[i] - closes[i - 1])))
    return out


def atr(highs: list[float], lows: list[float], closes: list[float], length: int = 14) -> float:
    tr = true_ranges(highs, lows, closes)
    if len(tr) < length:
        return math.nan
    value = statistics.fmean(tr[:length])
    for item in tr[length:]:
        value = (value * (length - 1) + item) / length
    return value


def macd(values: list[float], fast: int = 12, slow: int = 26, signal: int = 9) -> tuple[list[float], list[float], list[float]]:
    fast_series = ema(values, fast)
    slow_series = ema(values, slow)
    line = [a - b for a, b in zip(fast_series, slow_series)]
    signal_series = ema(line, signal)
    hist = [a - b for a, b in zip(line, signal_series)]
    return line, signal_series, hist


def bollinger(values: list[float], length: int = 20, mult: float = 2.0) -> tuple[float, float, float]:
    window = values[-length:]
    basis = statistics.fmean(window)
    dev = statistics.pstdev(window)
    return basis, basis + mult * dev, basis - mult * dev


@dataclass
class Bar:
    open_time: int
    open: float
    high: float
    low: float
    close: float
    volume: float
    closed: bool = True


@dataclass
class EvalResult:
    bull_score: float
    bear_score: float
    trend_score: float
    buy_pct: float
    sell_pct: float
    vol_ratio: float
    body_ratio: float
    bull_breakout: bool
    bear_breakout: bool
    touch_upper: bool
    touch_lower: bool
    macd_bull_cross: bool
    macd_bear_cross: bool
    macd_bull: bool
    macd_bear: bool
    ema200_bull: bool
    ema200_bear: bool
    volume_high: bool
    trend_bull: bool
    trend_bear: bool


@dataclass
class MarketState:
    bars: deque[Bar] = field(default_factory=lambda: deque(maxlen=HISTORY_LIMIT))
    current: Bar | None = None
    sent: set[tuple[int, str]] = field(default_factory=set)
    last_buy_index: int = -10_000
    last_sell_index: int = -10_000
    touch_lower_indices: deque[int] = field(default_factory=lambda: deque(maxlen=30))
    touch_upper_indices: deque[int] = field(default_factory=lambda: deque(maxlen=30))
    active_events: set[str] = field(default_factory=set)
    initial_live_seeded: bool = False

    def bar_index(self) -> int:
        return len(self.bars)

    def mark_once(self, open_time: int, event: str) -> bool:
        key = (open_time, event)
        if key in self.sent:
            return False
        self.sent.add(key)
        # تنظيف ذاكرة الأحداث القديمة
        if len(self.sent) > 300:
            keep_after = open_time - 14 * 24 * 60 * 60 * 1000
            self.sent = {item for item in self.sent if item[0] >= keep_after}
        return True


class RateLimiter:
    def __init__(self, rps: float):
        self.interval = 1.0 / max(rps, 0.1)
        self.lock = asyncio.Lock()
        self.last = 0.0

    async def wait(self) -> None:
        async with self.lock:
            delay = self.interval - (time.monotonic() - self.last)
            if delay > 0:
                await asyncio.sleep(delay)
            self.last = time.monotonic()


class TelegramQueue:
    """مرسل Telegram ثابت وبسيط، مبني على بنية بوت Bollinger الناجحة."""

    def __init__(self, session: aiohttp.ClientSession):
        self.session = session
        self.queue: asyncio.Queue[tuple[str, float]] = asyncio.Queue()
        self.last_send = 0.0
        self.sent = 0
        self.retries = 0
        self.dropped_stale = 0

    async def enqueue(self, text: str, priority: int = 5) -> None:
        # FIFO للحفاظ على ترتيب الأحداث الحقيقي.
        await self.queue.put((text, time.time()))
        print(f"[QUEUE] added size={self.queue.qsize()}", flush=True)

    async def run(self) -> None:
        while True:
            text, queued_at = await self.queue.get()
            try:
                age = time.time() - queued_at
                if age > MAX_ALERT_AGE_SECONDS:
                    self.dropped_stale += 1
                    print(
                        f"[QUEUE] stale_dropped age={age:.1f}s "
                        f"total={self.dropped_stale}",
                        flush=True,
                    )
                    continue
                await self._send_with_retry(text)
            finally:
                self.queue.task_done()

    async def _send_with_retry(self, text: str) -> None:
        url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
        payload = {
            "chat_id": TELEGRAM_CHAT_ID,
            "text": text,
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        }

        attempt = 0
        while True:
            attempt += 1
            gap = TELEGRAM_MIN_INTERVAL - (time.monotonic() - self.last_send)
            if gap > 0:
                await asyncio.sleep(gap)

            try:
                timeout = aiohttp.ClientTimeout(
                    total=45, connect=15, sock_connect=15, sock_read=30
                )
                async with self.session.post(
                    url, json=payload, timeout=timeout
                ) as resp:
                    data = await resp.json(content_type=None)
                    self.last_send = time.monotonic()

                    if resp.status == 200 and data.get("ok") is True:
                        self.sent += 1
                        message_id = data.get("result", {}).get("message_id")
                        print(
                            f"[Telegram] delivered message_id={message_id} "
                            f"queue={self.queue.qsize()} sent={self.sent}",
                            flush=True,
                        )
                        return

                    retry_after = int(
                        data.get("parameters", {}).get("retry_after", 0) or 0
                    )
                    if resp.status == 429 or retry_after:
                        self.retries += 1
                        wait_for = max(retry_after, 2)
                        print(
                            f"[Telegram 429] retry_after={wait_for}s "
                            f"retries={self.retries}",
                            flush=True,
                        )
                        await asyncio.sleep(wait_for + 1)
                        continue

                    print(
                        f"[Telegram error] status={resp.status} body={data} "
                        f"attempt={attempt}",
                        flush=True,
                    )

            except (aiohttp.ClientError, asyncio.TimeoutError, TimeoutError) as exc:
                self.retries += 1
                print(
                    f"[Telegram retry] {type(exc).__name__} "
                    f"attempt={attempt} retries={self.retries}",
                    flush=True,
                )

            await asyncio.sleep(min(2 ** min(attempt, 6), 60))


class Scanner:
    def __init__(self, session: aiohttp.ClientSession, telegram_session: aiohttp.ClientSession | None = None):
        self.session = session
        self.telegram = TelegramQueue(telegram_session or session)
        self.rest_limiter = RateLimiter(REST_RPS)
        self.rest_sem = asyncio.Semaphore(REST_CONCURRENCY)
        self.symbols: list[str] = []
        self.states: dict[tuple[str, str], MarketState] = {}
        self.ws_messages = 0
        self.alerts = 0

    async def rest_json(self, path: str, params: dict[str, Any] | None = None) -> Any:
        url = f"{REST_BASE}{path}"
        for attempt in range(1, 9):
            await self.rest_limiter.wait()
            try:
                async with self.session.get(url, params=params, timeout=30) as resp:
                    body = await resp.text()
                    if resp.status == 200:
                        return json.loads(body)
                    if resp.status in (418, 429):
                        wait_for = max(int(resp.headers.get("Retry-After", "0") or 0), min(attempt * 5, 60))
                        print(f"[REST {resp.status}] wait={wait_for}s", flush=True)
                        await asyncio.sleep(wait_for)
                        continue
                    if resp.status == 451:
                        raise RuntimeError("Binance Futures أعاد HTTP 451. غيّر Region في Railway. لا يوجد انتقال إلى Spot.")
                    print(f"[REST error] {resp.status} {path} {body[:160]}", flush=True)
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                print(f"[REST network] {path} {exc!r}", flush=True)
            await asyncio.sleep(min(2 ** attempt, 30))
        raise RuntimeError(f"فشل طلب {path}")

    async def load_symbols(self) -> None:
        info = await self.rest_json("/fapi/v1/exchangeInfo")
        self.symbols = sorted(
            item["symbol"]
            for item in info.get("symbols", [])
            if item.get("status") == "TRADING"
            and item.get("contractType") == "PERPETUAL"
            and item.get("quoteAsset") == "USDT"
            and item.get("symbol", "").endswith("USDT")
        )
        if not self.symbols:
            raise RuntimeError("لا توجد عقود Futures نشطة")

    async def bootstrap_one(self, symbol: str, interval: str) -> None:
        async with self.rest_sem:
            rows = await self.rest_json("/fapi/v1/klines", {"symbol": symbol, "interval": interval, "limit": HISTORY_LIMIT})
        state = MarketState()
        for row in rows[:-1]:
            state.bars.append(Bar(int(row[0]), float(row[1]), float(row[2]), float(row[3]), float(row[4]), float(row[5]), True))
        row = rows[-1]
        state.current = Bar(int(row[0]), float(row[1]), float(row[2]), float(row[3]), float(row[4]), float(row[5]), False)
        # تهيئة حالات اللمس بدون إرسال تاريخ قديم
        result = self.evaluate(state)
        idx = state.bar_index()
        if result:
            if result.touch_lower:
                state.touch_lower_indices.append(idx)
            if result.touch_upper:
                state.touch_upper_indices.append(idx)
        self.states[(symbol, interval)] = state

    async def bootstrap_all(self) -> None:
        total = len(self.symbols) * len(INTERVALS)
        done = 0
        failures = 0

        async def one(symbol: str, interval: str) -> None:
            nonlocal done, failures
            try:
                await self.bootstrap_one(symbol, interval)
            except Exception as exc:
                failures += 1
                print(f"[Bootstrap failed] {symbol} {interval}: {exc}", flush=True)
            finally:
                done += 1
                if done % 100 == 0 or done == total:
                    print(f"[Bootstrap] {done}/{total}", flush=True)

        await asyncio.gather(*(one(s, tf) for s in self.symbols for tf in INTERVALS))
        if len(self.states) < total * 0.90:
            raise RuntimeError(f"فشل تحميل عدد كبير: {len(self.states)}/{total}")
        print(f"[Bootstrap complete] states={len(self.states)} failures={failures}", flush=True)

    def series(self, state: MarketState) -> list[Bar]:
        return [*state.bars, state.current] if state.current else [*state.bars]

    def evaluate(self, state: MarketState) -> EvalResult | None:
        bars = self.series(state)
        if len(bars) < 210:
            return None
        opens = [b.open for b in bars]
        highs = [b.high for b in bars]
        lows = [b.low for b in bars]
        closes = [b.close for b in bars]
        volumes = [b.volume for b in bars]

        ma25 = ema(closes, 25)[-1]
        ma50 = ema(closes, 50)[-1]
        ma200 = ema(closes, 200)[-1]
        ema20 = ema(closes, 20)[-1]
        line, sig, hist = macd(closes)
        current = bars[-1]
        candle_range = max(current.high - current.low, 1e-12)
        close_pos = clamp((current.close - current.low) / candle_range, 0.0, 1.0)
        buy_pct = close_pos * 100.0
        sell_pct = 100.0 - buy_pct
        avg_vol = sma(volumes, 20)
        vol_ratio = current.volume / avg_vol if avg_vol and not math.isnan(avg_vol) else 1.0
        atr14 = atr(highs, lows, closes, 14)
        body_ratio = abs(current.close - current.open) / atr14 if atr14 and not math.isnan(atr14) else 0.0
        prev_high = max(highs[-(BREAKOUT_LOOKBACK + 1):-1])
        prev_low = min(lows[-(BREAKOUT_LOOKBACK + 1):-1])
        bull_breakout = current.close > prev_high and current.close > current.open
        bear_breakout = current.close < prev_low and current.close < current.open
        _, upper, lower = bollinger(closes)
        touch_upper = current.high >= upper
        touch_lower = current.low <= lower
        macd_bull_cross = line[-1] > sig[-1] and line[-2] <= sig[-2]
        macd_bear_cross = line[-1] < sig[-1] and line[-2] >= sig[-2]

        bull = 0.0
        bull += 8 if current.close > current.open else 0
        bull += 7 if close_pos >= 0.75 else 4 if close_pos >= 0.60 else 0
        bull += 13 if vol_ratio >= 2.0 else 10 if vol_ratio >= VOLUME_MULT else 5 if vol_ratio >= 1.2 else 0
        bull += 10 if body_ratio >= 1.0 else 7 if body_ratio >= BODY_ATR_MULT else 0
        bull += 8 if line[-1] > sig[-1] else 0
        bull += 7 if hist[-1] > 0 else 0
        bull += 5 if hist[-1] > hist[-2] else 0
        bull += 5 if current.close > ma25 else 0
        bull += 6 if current.close > ma50 else 0
        bull += 7 if current.close > ma200 else 0
        bull += 4 if ma25 > ma50 else 0
        bull += 5 if ma50 > ma200 else 0
        bull += 8 if buy_pct >= 70 else 5 if buy_pct >= 60 else 3 if buy_pct >= 55 else 0
        bull += 7 if bull_breakout else 0

        bear = 0.0
        bear += 8 if current.close < current.open else 0
        bear += 7 if close_pos <= 0.25 else 4 if close_pos <= 0.40 else 0
        bear += 13 if vol_ratio >= 2.0 else 10 if vol_ratio >= VOLUME_MULT else 5 if vol_ratio >= 1.2 else 0
        bear += 10 if body_ratio >= 1.0 else 7 if body_ratio >= BODY_ATR_MULT else 0
        bear += 8 if line[-1] < sig[-1] else 0
        bear += 7 if hist[-1] < 0 else 0
        bear += 5 if hist[-1] < hist[-2] else 0
        bear += 5 if current.close < ma25 else 0
        bear += 6 if current.close < ma50 else 0
        bear += 7 if current.close < ma200 else 0
        bear += 4 if ma25 < ma50 else 0
        bear += 5 if ma50 < ma200 else 0
        bear += 8 if sell_pct >= 70 else 5 if sell_pct >= 60 else 3 if sell_pct >= 55 else 0
        bear += 7 if bear_breakout else 0

        score_rsi = rsi(closes, 14)
        trend = 50.0
        trend += 7 if current.close > ema20 else -7
        trend += 8 if ema20 > ma50 else -8
        trend += 10 if ma50 > ma200 else -10
        trend += 6 if current.close > ma200 else -6
        trend += 7 if line[-1] > sig[-1] else -7
        trend += 5 if hist[-1] > 0 else -5
        trend += 4 if hist[-1] > hist[-2] else -4
        trend += 5 if score_rsi > 55 else -5 if score_rsi < 45 else 0
        trend += 4 if current.close > current.open and vol_ratio >= 1.2 else -4 if current.close < current.open and vol_ratio >= 1.2 else 0
        trend += 3 if current.close > current.open and body_ratio >= 0.6 else -3 if current.close < current.open and body_ratio >= 0.6 else 0
        trend += 3 if close_pos >= 0.7 else -3 if close_pos <= 0.3 else 0

        return EvalResult(
            bull_score=min(100.0, bull), bear_score=min(100.0, bear), trend_score=clamp(trend, 0, 100),
            buy_pct=buy_pct, sell_pct=sell_pct, vol_ratio=vol_ratio, body_ratio=body_ratio,
            bull_breakout=bull_breakout, bear_breakout=bear_breakout,
            touch_upper=touch_upper, touch_lower=touch_lower,
            macd_bull_cross=macd_bull_cross, macd_bear_cross=macd_bear_cross,
            macd_bull=line[-1] > sig[-1], macd_bear=line[-1] < sig[-1],
            ema200_bull=current.close > ma200, ema200_bear=current.close < ma200,
            volume_high=vol_ratio >= 1.2,
            trend_bull=ma25 > ma50 > ma200,
            trend_bear=ma25 < ma50 < ma200,
        )

    def mtf_count(self, symbol: str, bullish: bool) -> int:
        count = 0
        for tf in INTERVALS:
            state = self.states.get((symbol, tf))
            if not state:
                continue
            result = self.evaluate(state)
            if not result:
                continue
            if bullish and result.trend_score >= 58:
                count += 1
            if not bullish and result.trend_score <= 42:
                count += 1
        return count

    def strength_label(self, score: float) -> str:
        if score >= 98:
            return "احترافية"
        if score >= 90:
            return "قوية جدًا"
        if score >= 75:
            return "قوية"
        if score >= 60:
            return "متوسطة"
        return "ضعيفة"

    def links(self, symbol: str, interval: str) -> str:
        tv_map = {"15m": "15", "1h": "60", "4h": "240", "1d": "D", "1w": "W"}
        encoded = quote(symbol)
        binance = f"https://www.binance.com/en/futures/{encoded}"
        tv = f"https://www.tradingview.com/chart/?symbol=BINANCE%3A{encoded}.P&interval={tv_map[interval]}"
        return f'🔗 <a href="{binance}">Binance Futures</a> | <a href="{tv}">TradingView</a>'

    def header(self, title: str, symbol: str, interval: str, price: float, score: float, event_ms: int) -> str:
        return (
            f"{title}\n\n"
            f"💰 العملة: <b>#{symbol}.P</b>\n"
            f"⏰ الفريم: <b>{interval}</b>\n"
            f"💲 السعر: <b>{fmt_price(price)}</b>\n\n"
        )

    def footer(self, score: float, event_ms: int, symbol: str, interval: str) -> str:
        return (
            f"\n🔥 قوة الإشارة: <b>{self.strength_label(score)} — {score:.0f}%</b>\n\n"
            f"🕒 {saudi_time(event_ms)} (السعودية)\n\n"
            f"{self.links(symbol, interval)}\n\n🤖 Ahmed Pro Ultimate Signals"
        )

    async def emit(self, state: MarketState, event: str, title: str, symbol: str, interval: str, result: EvalResult, event_ms: int, details: list[str], score: float, priority: int = 5) -> None:
        current = state.current
        if not current or not state.mark_once(current.open_time, event):
            return
        text = self.header(title, symbol, interval, current.close, score, event_ms)
        if details:
            text += "\n".join(details) + "\n"
        text += self.footer(score, event_ms, symbol, interval)
        self.alerts += 1
        print(f"[ALERT] {event} {symbol} {interval} score={score:.0f}", flush=True)
        await self.telegram.enqueue(text, priority)

    async def evaluate_events(
        self,
        symbol: str,
        interval: str,
        state: MarketState,
        result: EvalResult,
        event_ms: int,
        closed_now: bool,
        new_candle: bool,
    ) -> None:
        idx = state.bar_index()

        if result.touch_lower and (
            not state.touch_lower_indices or state.touch_lower_indices[-1] != idx
        ):
            state.touch_lower_indices.append(idx)
        if result.touch_upper and (
            not state.touch_upper_indices or state.touch_upper_indices[-1] != idx
        ):
            state.touch_upper_indices.append(idx)

        recent_lower = bool(
            state.touch_lower_indices
            and idx - state.touch_lower_indices[-1] <= TOUCH_WINDOW
        )
        recent_upper = bool(
            state.touch_upper_indices
            and idx - state.touch_upper_indices[-1] <= TOUCH_WINDOW
        )
        bull_mtf = self.mtf_count(symbol, True)
        bear_mtf = self.mtf_count(symbol, False)

        gold_bull = (
            result.bull_score >= MIN_GOLD_SCORE
            and result.bull_score > result.bear_score
            and bull_mtf >= 3
            and result.bull_breakout
        )
        gold_bear = (
            result.bear_score >= MIN_GOLD_SCORE
            and result.bear_score > result.bull_score
            and bear_mtf >= 3
            and result.bear_breakout
        )
        momentum_bull = (
            result.bull_score >= MIN_MOMENTUM_SCORE
            and result.bull_score > result.bear_score
        )
        momentum_bear = (
            result.bear_score >= MIN_MOMENTUM_SCORE
            and result.bear_score > result.bull_score
        )

        buy_live = (
            recent_lower
            and result.macd_bull_cross
            and result.buy_pct >= MIN_PRESSURE
            and result.ema200_bull
        )
        sell_live = (
            recent_upper
            and result.macd_bear_cross
            and result.sell_pct >= MIN_PRESSURE
            and result.ema200_bear
        )

        strong_buy = (
            recent_lower
            and result.macd_bull
            and result.ema200_bull
            and result.volume_high
            and gold_bull
        )
        strong_sell = (
            recent_upper
            and result.macd_bear
            and result.ema200_bear
            and result.volume_high
            and gold_bear
        )

        ultimate_buy = (
            strong_buy
            and result.trend_bull
            and momentum_bull
            and result.buy_pct >= 60
            and bull_mtf >= 4
        )
        ultimate_sell = (
            strong_sell
            and result.trend_bear
            and momentum_bear
            and result.sell_pct >= 60
            and bear_mtf >= 4
        )

        conditions = {
            "gold_bull_live": gold_bull,
            "gold_bear_live": gold_bear,
            "gold_bull_momentum": (
                gold_bull
                and momentum_bull
                and result.vol_ratio >= VOLUME_MULT
                and result.body_ratio >= BODY_ATR_MULT
            ),
            "gold_bear_momentum": (
                gold_bear
                and momentum_bear
                and result.vol_ratio >= VOLUME_MULT
                and result.body_ratio >= BODY_ATR_MULT
            ),
            "buy": buy_live and idx - state.last_buy_index > COOLDOWN_BARS,
            "sell": sell_live and idx - state.last_sell_index > COOLDOWN_BARS,
            "strong_buy": strong_buy,
            "strong_sell": strong_sell,
            "ultimate_buy": ultimate_buy,
            "ultimate_sell": ultimate_sell,
        }
        current_active = {name for name, active in conditions.items() if active}

        # نفس فكرة upper_sent/lower_sent في بوت Bollinger:
        # أول تحديث بعد التشغيل يعرّف الحالة الموجودة فقط ولا يرسلها كتاريخ قديم.
        if not state.initial_live_seeded:
            state.active_events = current_active
            state.initial_live_seeded = True
            print(
                f"[STATE SEEDED] {symbol} {interval} active={len(current_active)}",
                flush=True,
            )
        else:
            newly_activated = current_active - state.active_events

            if "gold_bull_live" in newly_activated:
                await self.emit(
                    state, "gold_bull_live", "🟡 GOLDEN BULLISH — LIVE",
                    symbol, interval, result, event_ms,
                    ["✅ شمعة ذهبية صاعدة", "⏳ الشمعة ما زالت قيد التكوين"],
                    result.bull_score, 3,
                )
            if "gold_bear_live" in newly_activated:
                await self.emit(
                    state, "gold_bear_live", "🟡 GOLDEN BEARISH — LIVE",
                    symbol, interval, result, event_ms,
                    ["✅ شمعة ذهبية هابطة", "⏳ الشمعة ما زالت قيد التكوين"],
                    result.bear_score, 3,
                )
            if "gold_bull_momentum" in newly_activated:
                await self.emit(
                    state, "gold_bull_momentum",
                    "🚀 GOLDEN BULLISH + HIGH MOMENTUM",
                    symbol, interval, result, event_ms,
                    ["✅ شمعة ذهبية صاعدة", "✅ زخم شرائي قوي"],
                    result.bull_score, 2,
                )
            if "gold_bear_momentum" in newly_activated:
                await self.emit(
                    state, "gold_bear_momentum",
                    "🚨 GOLDEN BEARISH + HIGH MOMENTUM",
                    symbol, interval, result, event_ms,
                    ["✅ شمعة ذهبية هابطة", "✅ زخم بيعي قوي"],
                    result.bear_score, 2,
                )
            if "buy" in newly_activated:
                state.last_buy_index = idx
                await self.emit(
                    state, "buy", "🟢 BUY SIGNAL — LIVE",
                    symbol, interval, result, event_ms,
                    [
                        "✅ لمس الحد السفلي للبولينجر",
                        "✅ تقاطع MACD إيجابي",
                        "✅ السعر فوق EMA200",
                        f"✅ ضغط شراء {result.buy_pct:.1f}%",
                    ],
                    result.bull_score, 3,
                )
            if "sell" in newly_activated:
                state.last_sell_index = idx
                await self.emit(
                    state, "sell", "🔴 SELL SIGNAL — LIVE",
                    symbol, interval, result, event_ms,
                    [
                        "✅ لمس الحد العلوي للبولينجر",
                        "✅ تقاطع MACD سلبي",
                        "✅ السعر تحت EMA200",
                        f"✅ ضغط بيع {result.sell_pct:.1f}%",
                    ],
                    result.bear_score, 3,
                )
            if "strong_buy" in newly_activated:
                await self.emit(
                    state, "strong_buy", "🚀 STRONG BUY",
                    symbol, interval, result, event_ms,
                    ["✅ Bollinger", "✅ MACD", "✅ EMA200",
                     "✅ Volume", "✅ Golden Candle"],
                    result.bull_score, 1,
                )
            if "strong_sell" in newly_activated:
                await self.emit(
                    state, "strong_sell", "🚨 STRONG SELL",
                    symbol, interval, result, event_ms,
                    ["✅ Bollinger", "✅ MACD", "✅ EMA200",
                     "✅ Volume", "✅ Golden Candle"],
                    result.bear_score, 1,
                )
            if "ultimate_buy" in newly_activated:
                await self.emit(
                    state, "ultimate_buy",
                    "🏆 إشارة قوية — تحققت جميع شروط الصعود",
                    symbol, interval, result, event_ms,
                    ["✅ Bollinger", "✅ MACD", "✅ EMA200", "✅ Volume",
                     "✅ Golden Candle", "✅ اتجاه صاعد قوي",
                     "✅ زخم قوي", "✅ توافق الفريمات"],
                    max(result.bull_score, 98), 0,
                )
            if "ultimate_sell" in newly_activated:
                await self.emit(
                    state, "ultimate_sell",
                    "🏆 إشارة قوية — تحققت جميع شروط الهبوط",
                    symbol, interval, result, event_ms,
                    ["✅ Bollinger", "✅ MACD", "✅ EMA200", "✅ Volume",
                     "✅ Golden Candle", "✅ اتجاه هابط قوي",
                     "✅ زخم قوي", "✅ توافق الفريمات"],
                    max(result.bear_score, 98), 0,
                )

            state.active_events = current_active

        # تأكيد الإغلاق يبقى حدثًا منفصلًا كما طلب المستخدم.
        if closed_now and gold_bull:
            await self.emit(
                state, "gold_bull_confirmed",
                "✅ GOLDEN BULLISH — CONFIRMED",
                symbol, interval, result, event_ms,
                ["✅ تم تأكيد الشمعة الذهبية الصاعدة بعد الإغلاق"],
                result.bull_score, 2,
            )
        if closed_now and gold_bear:
            await self.emit(
                state, "gold_bear_confirmed",
                "✅ GOLDEN BEARISH — CONFIRMED",
                symbol, interval, result, event_ms,
                ["✅ تم تأكيد الشمعة الذهبية الهابطة بعد الإغلاق"],
                result.bear_score, 2,
            )

    async def process_kline(self, payload: dict[str, Any]) -> None:
        data = payload.get("data", payload)
        if data.get("e") != "kline":
            return
        symbol = data.get("s")
        k = data.get("k", {})
        interval = k.get("i")
        state = self.states.get((symbol, interval))
        if not state:
            return

        new_bar = Bar(int(k["t"]), float(k["o"]), float(k["h"]), float(k["l"]), float(k["c"]), float(k["v"]), bool(k["x"]))
        closed_now = False
        new_candle = False

        if state.current is None:
            state.current = new_bar
        elif new_bar.open_time != state.current.open_time:
            # تأكيد الإغلاق للشمعة السابقة إذا وصل تحديث الإغلاق
            if state.current.closed:
                state.bars.append(state.current)
            else:
                state.current.closed = True
                state.bars.append(state.current)
            state.current = new_bar
            new_candle = True
            state.active_events.clear()
            # الشمعة الجديدة ليست تاريخًا قديمًا؛ نسمح بإشاراتها من أول تحديث.
            state.initial_live_seeded = True
        else:
            state.current = new_bar
            closed_now = new_bar.closed

        result = self.evaluate(state)
        if result:
            await self.evaluate_events(
                symbol, interval, state, result,
                int(data.get("E") or time.time() * 1000),
                closed_now, new_candle,
            )

        if closed_now and state.current:
            # لا نضيفها هنا كي لا تتكرر؛ تضاف عند وصول أول تحديث للشمعة التالية.
            pass

    async def ws_worker(self, worker_id: int, streams: list[str]) -> None:
        backoff = 2
        while True:
            try:
                async with self.session.ws_connect(WS_BASE, heartbeat=20, receive_timeout=90) as ws:
                    req_id = worker_id
                    await ws.send_json({"method": "SUBSCRIBE", "params": streams, "id": req_id})
                    print(f"[WS {worker_id}] connected streams={len(streams)}", flush=True)
                    backoff = 2
                    async for msg in ws:
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            payload = json.loads(msg.data)
                            if payload.get("id") == req_id:
                                continue
                            self.ws_messages += 1
                            try:
                                await self.process_kline(payload)
                            except Exception as exc:
                                print(f"[Process error] {exc!r}", flush=True)
                        elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                            break
            except Exception as exc:
                print(f"[WS {worker_id}] disconnected {exc!r}; retry={backoff}", flush=True)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)

    async def heartbeat(self) -> None:
        previous = 0
        while True:
            await asyncio.sleep(HEARTBEAT_SECONDS)
            delta = self.ws_messages - previous
            previous = self.ws_messages
            print(f"[HEARTBEAT] ws_total={self.ws_messages} ws_last={delta} alerts={self.alerts} sent={self.telegram.sent} queue={self.telegram.queue.qsize()} states={len(self.states)}", flush=True)

    async def run(self) -> None:
        print(APP_NAME, flush=True)
        telegram_task = asyncio.create_task(self.telegram.run())
        await self.telegram.enqueue(
            "✅ <b>Ahmed Pro Ultimate Signals v1.4 بدأ التشغيل</b>\n\n"
            "الفريمات: 15m, 1h, 4h, 1d, 1w\n"
            "المصدر: Binance USDⓈ-M Futures\n"
            "التنبيهات: Golden, BUY/SELL, Momentum, STRONG, ULTIMATE\n❌ لا توجد تنبيهات Bollinger Touch منفردة",
            0,
        )
        await self.telegram.queue.join()

        await self.load_symbols()
        print(f"[Symbols] {len(self.symbols)}", flush=True)
        await self.bootstrap_all()

        if TELEGRAM_READY_MESSAGE:
            await self.telegram.enqueue(
                "✅ <b>Ahmed Pro Ultimate Signals v2.0 جاهز</b>\n\n"
                f"العقود: {len(self.symbols)}\n"
                f"الحالات: {len(self.states)}\n"
                "بدأت المراقبة الفعلية الآن.\n"
                "لن تُرسل حالات قديمة سبقت تشغيل البوت.",
                0,
            )
            await self.telegram.queue.join()
            print("[READY] Telegram delivery completed", flush=True)

        streams = [f"{s.lower()}@kline_{tf}" for s in self.symbols for tf in INTERVALS]
        chunks = [streams[i:i + WS_STREAMS_PER_CONNECTION] for i in range(0, len(streams), WS_STREAMS_PER_CONNECTION)]
        print(f"[WebSocket] connections={len(chunks)} streams={len(streams)}", flush=True)
        tasks = [asyncio.create_task(self.ws_worker(i + 1, chunk)) for i, chunk in enumerate(chunks)]
        tasks.append(asyncio.create_task(self.heartbeat()))
        await asyncio.gather(*tasks)
        telegram_task.cancel()


async def main() -> None:
    require_env()

    # Binance: جلسة مستقلة لاتصالات REST وWebSocket.
    market_timeout = aiohttp.ClientTimeout(total=None, connect=30, sock_read=120)
    market_connector = aiohttp.TCPConnector(
        limit=160, ttl_dns_cache=300, enable_cleanup_closed=True
    )

    # Telegram: جلسة مستقلة وإجبار IPv4 لتجنب Timeout الناتج عن IPv6/DNS
    # في بعض مناطق Railway. force_close يمنع بقاء اتصال تالف وإعادة استخدامه.
    telegram_timeout = aiohttp.ClientTimeout(
        total=90, connect=30, sock_connect=30, sock_read=60
    )
    telegram_connector = aiohttp.TCPConnector(
        family=socket.AF_INET,
        limit=4,
        force_close=True,
        ttl_dns_cache=60,
        enable_cleanup_closed=True,
    )

    async with aiohttp.ClientSession(
        timeout=market_timeout, connector=market_connector
    ) as market_session, aiohttp.ClientSession(
        timeout=telegram_timeout, connector=telegram_connector
    ) as telegram_session:
        await Scanner(market_session, telegram_session).run()


if __name__ == "__main__":
    asyncio.run(main())
