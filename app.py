from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from datetime import datetime, time as dt_time
import logging
import math
import os
from pathlib import Path
import time
from typing import Any
from zoneinfo import ZoneInfo

from cachetools import TTLCache
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
import httpx
import yfinance as yf

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("stock-dashboard")

BASE_DIR = Path(__file__).resolve().parent
INDEX_HTML = BASE_DIR / "static" / "index.html"

TZ_TW = ZoneInfo("Asia/Taipei")
TZ_US = ZoneInfo("America/New_York")

MIS_QUOTE_URL = "https://mis.twse.com.tw/stock/api/getStockInfo.jsp"
MIS_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Referer": "https://mis.twse.com.tw/stock/",
    "Accept": "application/json, text/javascript, */*; q=0.01",
}
MIS_LAST_TRADE_CACHE: TTLCache[str, float] = TTLCache(maxsize=2000, ttl=43200)

# Known exchange hints (dynamically expanded & cached as tickers are queried)
TW_EXCHANGE_CACHE: TTLCache[str, str] = TTLCache(maxsize=2000, ttl=86400)
TW_NAME_CACHE: TTLCache[str, str] = TTLCache(maxsize=2000, ttl=86400)
for _code, _ex, _name in [
    ("2330", "tse", "台積電"),
    ("0050", "tse", "元大台灣50"),
    ("2454", "tse", "聯發科"),
    ("2317", "tse", "鴻海"),
    ("2308", "tse", "台達電"),
    ("2881", "tse", "富邦金"),
    ("2882", "tse", "國泰金"),
    ("0056", "tse", "元大高股息"),
    ("00878", "tse", "國泰永續高股息"),
    ("00919", "tse", "群益台灣精選高息"),
    ("6488", "otc", "環球晶"),
    ("8069", "otc", "元太"),
]:
    TW_EXCHANGE_CACHE[_code] = _ex
    TW_NAME_CACHE[_code] = _name

# Short-lived caches (6s quotes, 45s sparklines, 30s/120s charts)
QUOTE_CACHE: TTLCache[str, dict[str, Any]] = TTLCache(maxsize=1000, ttl=6)
SPARKLINE_CACHE: TTLCache[str, list[float]] = TTLCache(maxsize=1000, ttl=45)
CHART_CACHE: TTLCache[str, dict[str, Any]] = TTLCache(maxsize=500, ttl=30)
CHART_DAILY_CACHE: TTLCache[str, dict[str, Any]] = TTLCache(maxsize=500, ttl=120)
US_META_CACHE: TTLCache[str, dict[str, Any]] = TTLCache(maxsize=1000, ttl=3600)

EXECUTOR = ThreadPoolExecutor(max_workers=10)
_quote_locks: dict[str, asyncio.Lock] = {}
_mis_client: httpx.AsyncClient | None = None
_mis_cookie_ts: float = 0.0
_mis_lock = asyncio.Lock()


def _get_lock(key: str) -> asyncio.Lock:
    lock = _quote_locks.get(key)
    if lock is None:
        lock = asyncio.Lock()
        _quote_locks[key] = lock
    return lock


def _safe_float(val: Any) -> float | None:
    if val is None:
        return None
    if isinstance(val, (int, float)):
        if math.isnan(val) or math.isinf(val):
            return None
        return float(val)
    s = str(val).strip().replace(",", "")
    if not s or s in ("-", "--", "N/A", "null", "None"):
        return None
    try:
        num = float(s)
        if math.isnan(num) or math.isinf(num):
            return None
        return num
    except ValueError:
        return None


def _round_price(val: float | None, digits: int = 2) -> float | None:
    if val is None:
        return None
    return round(val, digits)


async def _get_mis_client() -> httpx.AsyncClient:
    global _mis_client
    async with _mis_lock:
        if _mis_client is None or _mis_client.is_closed:
            _mis_client = httpx.AsyncClient(
                headers=MIS_HEADERS,
                timeout=httpx.Timeout(6.0, connect=4.0),
                follow_redirects=True,
            )
        return _mis_client


def get_market_status() -> dict[str, Any]:
    """Compute real market session status for TWSE and US exchanges."""
    now_tw = datetime.now(TZ_TW)
    now_us = datetime.now(TZ_US)

    # Taiwan market (Mon-Fri)
    tw_t = now_tw.time()
    if now_tw.weekday() >= 5:
        tw_state = {"status": "CLOSED", "label": "休市", "is_open": False}
    elif dt_time(8, 30) <= tw_t < dt_time(9, 0):
        tw_state = {"status": "PRE", "label": "盤前試撮", "is_open": False}
    elif dt_time(9, 0) <= tw_t <= dt_time(13, 30):
        tw_state = {"status": "OPEN", "label": "盤中", "is_open": True}
    else:
        tw_state = {"status": "CLOSED", "label": "盤後", "is_open": False}
    tw_state["time"] = now_tw.strftime("%H:%M:%S")
    tw_state["date"] = now_tw.strftime("%Y-%m-%d")

    # US market (Mon-Fri ET)
    us_t = now_us.time()
    if now_us.weekday() >= 5:
        us_state = {"status": "CLOSED", "label": "休市", "is_open": False}
    elif dt_time(4, 0) <= us_t < dt_time(9, 30):
        us_state = {"status": "PRE", "label": "盤前", "is_open": False}
    elif dt_time(9, 30) <= us_t < dt_time(16, 0):
        us_state = {"status": "OPEN", "label": "盤中", "is_open": True}
    elif dt_time(16, 0) <= us_t < dt_time(20, 0):
        us_state = {"status": "POST", "label": "盤後", "is_open": False}
    else:
        us_state = {"status": "CLOSED", "label": "休市", "is_open": False}
    us_state["time"] = now_us.strftime("%H:%M:%S")
    us_state["date"] = now_us.strftime("%Y-%m-%d")

    return {
        "tw": tw_state,
        "us": us_state,
        "server_time": now_tw.isoformat(),
    }


def _tw_yf_symbol(code: str, ex: str | None = None) -> str:
    resolved = ex or TW_EXCHANGE_CACHE.get(code)
    if resolved == "otc":
        return f"{code}.TWO"
    return f"{code}.TW"


def _fetch_sparkline_sync(yf_symbols: list[str]) -> list[float]:
    """Fetch intraday price series for the latest trading day via yfinance."""
    for sym in yf_symbols:
        try:
            tk = yf.Ticker(sym)
            hist = tk.history(period="5d", interval="15m", prepost=False)
            if hist is None or hist.empty:
                hist = tk.history(period="5d", interval="30m", prepost=False)
            if hist is None or hist.empty:
                continue
            closes = hist["Close"].dropna()
            if closes.empty:
                continue
            last_date = closes.index[-1].date()
            day_series = closes[closes.index.date == last_date]
            if len(day_series) < 2:
                day_series = closes.tail(26)
            return [round(float(v), 2) for v in day_series.tolist()]
        except Exception as exc:
            logger.debug("Sparkline fetch failed for %s: %s", sym, exc)
    return []


async def _get_sparkline(cache_key: str, yf_symbols: list[str], live_price: float | None) -> list[float]:
    points = SPARKLINE_CACHE.get(cache_key)
    if points is None:
        loop = asyncio.get_running_loop()
        points = await loop.run_in_executor(EXECUTOR, _fetch_sparkline_sync, yf_symbols)
        if points:
            SPARKLINE_CACHE[cache_key] = points
    if not points:
        return [live_price] if live_price is not None else []
    if live_price is not None and abs(points[-1] - live_price) > 1e-6:
        return [*points, round(live_price, 2)]
    return list(points)


def _fetch_tw_yfinance_sync(code: str, preferred_ex: str | None = None, known_name: str | None = None) -> dict[str, Any] | None:
    """Fallback quote fetcher for TWSE/TPEx stocks via yfinance."""
    candidates: list[tuple[str, str]] = []
    if preferred_ex == "otc":
        candidates = [(f"{code}.TWO", "otc"), (f"{code}.TW", "tse")]
    elif preferred_ex == "tse":
        candidates = [(f"{code}.TW", "tse"), (f"{code}.TWO", "otc")]
    else:
        candidates = [(f"{code}.TW", "tse"), (f"{code}.TWO", "otc")]

    for yf_sym, ex in candidates:
        try:
            tk = yf.Ticker(yf_sym)
            hist = tk.history(period="5d", interval="1d", auto_adjust=False)
            if hist is None or hist.empty:
                continue
            hist = hist.dropna(subset=["Close"])
            if hist.empty:
                continue

            last_row = hist.iloc[-1]
            price = _safe_float(last_row.get("Close"))
            open_p = _safe_float(last_row.get("Open"))
            high_p = _safe_float(last_row.get("High"))
            low_p = _safe_float(last_row.get("Low"))
            vol_shares = _safe_float(last_row.get("Volume")) or 0.0
            vol_lots = round(vol_shares / 1000.0, 1)

            prev_close = None
            if len(hist) >= 2:
                prev_close = _safe_float(hist.iloc[-2].get("Close"))

            if price is None:
                continue

            if prev_close is None:
                prev_close = open_p or price

            change = round(price - prev_close, 2) if prev_close else 0.0
            change_pct = round((change / prev_close) * 100.0, 2) if prev_close else 0.0

            name = known_name or TW_NAME_CACHE.get(code)
            if not name:
                try:
                    info = tk.info or {}
                    name = info.get("shortName") or info.get("longName") or code
                except Exception:
                    name = code

            TW_EXCHANGE_CACHE[code] = ex
            TW_NAME_CACHE[code] = name

            last_ts = hist.index[-1]
            updated_at = last_ts.strftime("%Y-%m-%d")
            if hasattr(last_ts, "hour") and (last_ts.hour != 0 or last_ts.minute != 0):
                updated_at = last_ts.strftime("%H:%M:%S")

            return {
                "symbol": code,
                "market": "tw",
                "exchange": ex,
                "name": name,
                "price": _round_price(price),
                "prev_close": _round_price(prev_close),
                "open": _round_price(open_p),
                "high": _round_price(high_p),
                "low": _round_price(low_p),
                "volume": vol_lots,
                "volume_unit": "張",
                "change": change,
                "change_pct": change_pct,
                "updated_at": updated_at,
                "source": "yfinance",
                "yf_symbol": yf_sym,
            }
        except Exception as exc:
            logger.debug("TW yfinance fallback error for %s: %s", yf_sym, exc)
    return None


async def _fetch_tw_mis_batch(codes: list[str]) -> dict[str, dict[str, Any]]:
    """Query TWSE MIS API for a batch of Taiwan stock codes (tse_ and otc_)."""
    if not codes:
        return {}

    channels: list[str] = []
    for code in codes:
        ex = TW_EXCHANGE_CACHE.get(code)
        if ex in ("tse", "otc"):
            channels.append(f"{ex}_{code}.tw")
        else:
            channels.append(f"tse_{code}.tw")
            channels.append(f"otc_{code}.tw")

    results: dict[str, dict[str, Any]] = {}
    client = await _get_mis_client()
    params = {
        "ex_ch": "|".join(channels),
        "json": "1",
        "delay": "0",
        "_": str(int(time.time() * 1000)),
    }

    try:
        resp = await client.get(MIS_QUOTE_URL, params=params)
        if resp.status_code != 200:
            logger.warning("MIS HTTP %s", resp.status_code)
            return {}
        data = resp.json()
    except Exception as exc:
        logger.warning("MIS request failed: %s", exc)
        return {}

    msg_array = data.get("msgArray") or []
    for item in msg_array:
        code = str(item.get("c") or "").strip()
        ex = str(item.get("ex") or "").strip().lower()
        name = str(item.get("n") or "").strip()
        if not code or ex not in ("tse", "otc"):
            continue
        # MIS returns empty/placeholder record when ex doesn't match the stock
        if not name and _safe_float(item.get("y")) is None:
            continue

        TW_EXCHANGE_CACHE[code] = ex
        if name:
            TW_NAME_CACHE[code] = name

        trade_obj = item.get("trade") if isinstance(item.get("trade"), dict) else {}
        price = (
            _safe_float(item.get("z"))
            or _safe_float(trade_obj.get("z"))
            or _safe_float(item.get("pz"))
        )
        if price is not None:
            MIS_LAST_TRADE_CACHE[code] = price
        elif _safe_float(item.get("o")) is not None:
            # During active trading day, reuse last observed MIS trade if bid/ask tick omitted z
            price = MIS_LAST_TRADE_CACHE.get(code)
        prev_close = _safe_float(item.get("y"))
        open_p = _safe_float(item.get("o"))
        high_p = _safe_float(item.get("h"))
        low_p = _safe_float(item.get("l"))
        vol_lots = _safe_float(item.get("v"))
        t_str = str(item.get("t") or "").strip()
        tlong = item.get("tlong")

        updated_at = t_str or datetime.now(TZ_TW).strftime("%H:%M:%S")
        if tlong and str(tlong).isdigit():
            try:
                dt = datetime.fromtimestamp(int(tlong) / 1000.0, tz=TZ_TW)
                updated_at = dt.strftime("%H:%M:%S")
            except Exception:
                pass

        # If z is '-' (after-hours / pre-open / unmatched tick), record metadata & trigger fallback
        if price is None:
            results[code] = {
                "_needs_fallback": True,
                "exchange": ex,
                "name": name or TW_NAME_CACHE.get(code) or code,
                "prev_close": prev_close,
                "open": open_p,
                "high": high_p,
                "low": low_p,
                "volume": vol_lots,
                "updated_at": updated_at,
            }
            continue

        if prev_close is None:
            prev_close = open_p or price
        change = round(price - prev_close, 2) if prev_close else 0.0
        change_pct = round((change / prev_close) * 100.0, 2) if prev_close else 0.0

        results[code] = {
            "symbol": code,
            "market": "tw",
            "exchange": ex,
            "name": name or code,
            "price": _round_price(price),
            "prev_close": _round_price(prev_close),
            "open": _round_price(open_p),
            "high": _round_price(high_p),
            "low": _round_price(low_p),
            "volume": round(vol_lots, 1) if vol_lots is not None else 0.0,
            "volume_unit": "張",
            "change": change,
            "change_pct": change_pct,
            "updated_at": updated_at,
            "source": "TWSE MIS",
            "yf_symbol": f"{code}.TWO" if ex == "otc" else f"{code}.TW",
        }

    return results


async def get_tw_quotes(codes: list[str]) -> list[dict[str, Any]]:
    """Fetch TW quotes using 6s cache -> TWSE MIS API -> yfinance fallback."""
    clean_codes = [c.strip().upper() for c in codes if c.strip()]
    if not clean_codes:
        return []

    cached_map: dict[str, dict[str, Any]] = {}
    missing: list[str] = []
    for code in clean_codes:
        hit = QUOTE_CACHE.get(f"TW:{code}")
        if hit is not None:
            cached_map[code] = hit
        else:
            missing.append(code)

    if missing:
        mis_data = await _fetch_tw_mis_batch(missing)
        loop = asyncio.get_running_loop()

        async def _resolve_one(code: str) -> None:
            lock = _get_lock(f"TW:{code}")
            async with lock:
                hit = QUOTE_CACHE.get(f"TW:{code}")
                if hit is not None:
                    cached_map[code] = hit
                    return

                item = mis_data.get(code)
                if item and not item.get("_needs_fallback"):
                    spark = await _get_sparkline(
                        f"TW:{code}",
                        [item["yf_symbol"]],
                        item.get("price"),
                    )
                    item["sparkline"] = spark
                    QUOTE_CACHE[f"TW:{code}"] = item
                    cached_map[code] = item
                    return

                # Fallback to yfinance
                pref_ex = item.get("exchange") if item else TW_EXCHANGE_CACHE.get(code)
                known_name = item.get("name") if item else TW_NAME_CACHE.get(code)
                fb = await loop.run_in_executor(
                    EXECUTOR, _fetch_tw_yfinance_sync, code, pref_ex, known_name
                )
                if fb:
                    # Preserve MIS prev_close/OHLCV if MIS had today's info while z was '-'
                    if item and item.get("prev_close") and not fb.get("prev_close"):
                        fb["prev_close"] = item["prev_close"]
                    spark = await _get_sparkline(
                        f"TW:{code}",
                        [fb["yf_symbol"]],
                        fb.get("price"),
                    )
                    fb["sparkline"] = spark
                    QUOTE_CACHE[f"TW:{code}"] = fb
                    cached_map[code] = fb
                else:
                    cached_map[code] = {
                        "symbol": code,
                        "market": "tw",
                        "name": known_name or code,
                        "error": "查無報價資料",
                    }

        await asyncio.gather(*(_resolve_one(c) for c in missing))

    return [cached_map[c] for c in clean_codes if c in cached_map]


def _fetch_us_quote_sync(symbol: str) -> dict[str, Any]:
    """Fetch US quote with regular + pre/post-market price via yfinance."""
    sym = symbol.strip().upper()
    try:
        tk = yf.Ticker(sym)
        info = tk.info or {}

        meta = US_META_CACHE.get(sym)
        if not meta:
            name = info.get("shortName") or info.get("longName") or sym
            meta = {"name": name}
            if name != sym:
                US_META_CACHE[sym] = meta
        name = meta["name"]

        price = _safe_float(info.get("regularMarketPrice") or info.get("currentPrice"))
        prev_close = _safe_float(
            info.get("regularMarketPreviousClose") or info.get("previousClose")
        )
        open_p = _safe_float(info.get("regularMarketOpen") or info.get("open"))
        high_p = _safe_float(info.get("regularMarketDayHigh") or info.get("dayHigh"))
        low_p = _safe_float(info.get("regularMarketDayLow") or info.get("dayLow"))
        volume = _safe_float(info.get("regularMarketVolume") or info.get("volume"))

        # Fallback to fast_info / history if info is sparse
        if price is None or prev_close is None:
            hist = tk.history(period="5d", interval="1d", auto_adjust=False)
            if hist is not None and not hist.empty:
                hist = hist.dropna(subset=["Close"])
                if not hist.empty:
                    last_row = hist.iloc[-1]
                    price = price or _safe_float(last_row.get("Close"))
                    open_p = open_p or _safe_float(last_row.get("Open"))
                    high_p = high_p or _safe_float(last_row.get("High"))
                    low_p = low_p or _safe_float(last_row.get("Low"))
                    volume = volume or _safe_float(last_row.get("Volume"))
                    if prev_close is None and len(hist) >= 2:
                        prev_close = _safe_float(hist.iloc[-2].get("Close"))

        if price is None:
            return {"symbol": sym, "market": "us", "name": name, "error": "查無報價資料"}

        if prev_close is None:
            prev_close = open_p or price

        change = round(price - prev_close, 2) if prev_close else 0.0
        change_pct = round((change / prev_close) * 100.0, 2) if prev_close else 0.0

        # Pre-market & Post-market
        market_state = str(info.get("marketState") or "").upper()
        pre_price = _safe_float(info.get("preMarketPrice"))
        pre_change = _safe_float(info.get("preMarketChange"))
        pre_pct = _safe_float(info.get("preMarketChangePercent"))
        post_price = _safe_float(info.get("postMarketPrice"))
        post_change = _safe_float(info.get("postMarketChange"))
        post_pct = _safe_float(info.get("postMarketChangePercent"))

        ext_info = None
        if market_state in ("PRE", "PREPRE") and pre_price is not None:
            calc_chg = round(pre_price - price, 2)
            calc_pct = round((calc_chg / price) * 100.0, 2) if price else 0.0
            ext_info = {
                "session": "PRE",
                "label": "盤前",
                "price": _round_price(pre_price),
                "change": calc_chg,
                "change_pct": calc_pct,
            }
        elif post_price is not None and market_state in ("POST", "POSTPOST", "CLOSED"):
            calc_chg = round(post_price - price, 2)
            calc_pct = round((calc_chg / price) * 100.0, 2) if price else 0.0
            ext_info = {
                "session": "POST",
                "label": "盤後",
                "price": _round_price(post_price),
                "change": calc_chg,
                "change_pct": calc_pct,
            }
        elif pre_price is not None and market_state != "REGULAR":
            calc_chg = round(pre_price - price, 2)
            calc_pct = round((calc_chg / price) * 100.0, 2) if price else 0.0
            ext_info = {
                "session": "PRE",
                "label": "盤前",
                "price": _round_price(pre_price),
                "change": calc_chg,
                "change_pct": calc_pct,
            }

        reg_time = info.get("regularMarketTime")
        if reg_time and isinstance(reg_time, (int, float)):
            dt_et = datetime.fromtimestamp(int(reg_time), tz=TZ_US)
            updated_at = dt_et.strftime("%m/%d %H:%M ET")
        else:
            updated_at = datetime.now(TZ_US).strftime("%m/%d %H:%M ET")

        return {
            "symbol": sym,
            "market": "us",
            "exchange": info.get("exchange") or "US",
            "name": name,
            "price": _round_price(price),
            "prev_close": _round_price(prev_close),
            "open": _round_price(open_p),
            "high": _round_price(high_p),
            "low": _round_price(low_p),
            "volume": int(volume) if volume is not None else 0,
            "volume_unit": "股",
            "change": change,
            "change_pct": change_pct,
            "extended": ext_info,
            "market_state": market_state,
            "updated_at": updated_at,
            "source": "yfinance",
            "yf_symbol": sym,
        }
    except Exception as exc:
        logger.warning("US yfinance quote failed for %s: %s", sym, exc)
        return {"symbol": sym, "market": "us", "name": sym, "error": "報價暫時無法取得"}


async def get_us_quotes(symbols: list[str]) -> list[dict[str, Any]]:
    clean_syms = [s.strip().upper() for s in symbols if s.strip()]
    if not clean_syms:
        return []

    loop = asyncio.get_running_loop()

    async def _fetch_one(sym: str) -> dict[str, Any]:
        key = f"US:{sym}"
        hit = QUOTE_CACHE.get(key)
        if hit is not None:
            return hit
        lock = _get_lock(key)
        async with lock:
            hit = QUOTE_CACHE.get(key)
            if hit is not None:
                return hit
            data = await loop.run_in_executor(EXECUTOR, _fetch_us_quote_sync, sym)
            if not data.get("error"):
                spark = await _get_sparkline(key, [sym], data.get("price"))
                data["sparkline"] = spark
                QUOTE_CACHE[key] = data
            return data

    results = await asyncio.gather(*(_fetch_one(s) for s in clean_syms))
    return list(results)


def _fetch_chart_sync(market: str, symbol: str, chart_range: str) -> dict[str, Any]:
    sym = symbol.strip().upper()
    if market == "tw":
        ex = TW_EXCHANGE_CACHE.get(sym)
        candidates = [f"{sym}.TWO", f"{sym}.TW"] if ex == "otc" else [f"{sym}.TW", f"{sym}.TWO"]
        tz = TZ_TW
    else:
        candidates = [sym]
        tz = TZ_US

    for yf_sym in candidates:
        try:
            tk = yf.Ticker(yf_sym)
            if chart_range in ("1d", "5d"):
                interval = "2m" if chart_range == "1d" else "15m"
                hist = tk.history(period="5d", interval=interval, prepost=False)
                if hist is None or hist.empty:
                    hist = tk.history(period="5d", interval="5m", prepost=False)
                if hist is None or hist.empty:
                    continue
                hist = hist.dropna(subset=["Close"])
                if hist.empty:
                    continue

                if chart_range == "1d":
                    # Filter to latest trading session in market timezone
                    local_idx = hist.index.tz_convert(tz) if hist.index.tz is not None else hist.index.tz_localize(tz)
                    latest_date = local_idx[-1].date()
                    mask = local_idx.date == latest_date
                    session_df = hist[mask]
                    if len(session_df) < 2:
                        session_df = hist.tail(60)
                    # Determine previous close from prior session if available
                    prev_df = hist[~mask]
                    prev_close = _safe_float(prev_df["Close"].iloc[-1]) if not prev_df.empty else None
                else:
                    session_df = hist
                    prev_close = _safe_float(hist["Open"].iloc[0])

                if prev_close is None:
                    prev_close = _safe_float(session_df["Close"].iloc[0])

                # Chart timestamps in Lightweight Charts use UTC epoch seconds;
                # shift by local tz offset so x-axis displays market local time cleanly.
                points = []
                seen_ts: set[int] = set()
                for ts, row in session_df.iterrows():
                    dt_local = ts.tz_convert(tz) if ts.tzinfo is not None else ts.tz_localize(tz)
                    offset_sec = int(dt_local.utcoffset().total_seconds()) if dt_local.utcoffset() else 0
                    unix_ts = int(dt_local.timestamp()) + offset_sec
                    if unix_ts in seen_ts:
                        continue
                    seen_ts.add(unix_ts)
                    vol_raw = _safe_float(row.get("Volume")) or 0.0
                    vol_val = round(vol_raw / 1000.0, 1) if market == "tw" else int(vol_raw)
                    points.append({
                        "time": unix_ts,
                        "value": round(float(row["Close"]), 2),
                        "open": round(float(row["Open"]), 2),
                        "high": round(float(row["High"]), 2),
                        "low": round(float(row["Low"]), 2),
                        "volume": vol_val,
                    })

                if market == "tw" and ".TWO" in yf_sym:
                    TW_EXCHANGE_CACHE[sym] = "otc"
                elif market == "tw":
                    TW_EXCHANGE_CACHE[sym] = "tse"

                return {
                    "symbol": sym,
                    "market": market,
                    "range": chart_range,
                    "mode": "intraday",
                    "prev_close": _round_price(prev_close),
                    "points": points,
                }

            else:
                yf_period = "1mo" if chart_range == "1mo" else "3mo"
                hist = tk.history(period=yf_period, interval="1d", auto_adjust=False)
                if hist is None or hist.empty:
                    continue
                hist = hist.dropna(subset=["Open", "High", "Low", "Close"])
                if hist.empty:
                    continue

                candles = []
                seen_dates: set[str] = set()
                for ts, row in hist.iterrows():
                    date_str = ts.strftime("%Y-%m-%d")
                    if date_str in seen_dates:
                        continue
                    seen_dates.add(date_str)
                    vol_raw = _safe_float(row.get("Volume")) or 0.0
                    vol_val = round(vol_raw / 1000.0, 1) if market == "tw" else int(vol_raw)
                    candles.append({
                        "time": date_str,
                        "open": round(float(row["Open"]), 2),
                        "high": round(float(row["High"]), 2),
                        "low": round(float(row["Low"]), 2),
                        "close": round(float(row["Close"]), 2),
                        "volume": vol_val,
                    })

                if market == "tw" and ".TWO" in yf_sym:
                    TW_EXCHANGE_CACHE[sym] = "otc"
                elif market == "tw":
                    TW_EXCHANGE_CACHE[sym] = "tse"

                return {
                    "symbol": sym,
                    "market": market,
                    "range": chart_range,
                    "mode": "candles",
                    "candles": candles,
                }
        except Exception as exc:
            logger.debug("Chart fetch failed for %s (%s): %s", yf_sym, chart_range, exc)

    return {"symbol": sym, "market": market, "range": chart_range, "mode": "intraday", "points": [], "candles": []}


@asynccontextmanager
async def lifespan(_app: FastAPI):
    yield
    if _mis_client is not None and not _mis_client.is_closed:
        await _mis_client.aclose()
    EXECUTOR.shutdown(wait=False)


app = FastAPI(title="台股 + 美股即時看盤系統", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/")
async def root() -> FileResponse:
    if not INDEX_HTML.exists():
        raise HTTPException(status_code=404, detail="index.html not found")
    return FileResponse(INDEX_HTML, headers={"Cache-Control": "no-cache"})


@app.get("/api/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/api/market-status")
async def market_status() -> dict[str, Any]:
    return get_market_status()


@app.get("/api/quotes")
async def quotes(
    tw: str = Query(default="", description="Comma-separated TW stock codes"),
    us: str = Query(default="", description="Comma-separated US tickers"),
) -> dict[str, Any]:
    tw_codes = [x.strip() for x in tw.split(",") if x.strip()]
    us_syms = [x.strip() for x in us.split(",") if x.strip()]

    tw_res, us_res = await asyncio.gather(
        get_tw_quotes(tw_codes),
        get_us_quotes(us_syms),
    )

    return {
        "tw": tw_res,
        "us": us_res,
        "market_status": get_market_status(),
        "fetched_at": datetime.now(TZ_TW).strftime("%H:%M:%S"),
    }


@app.get("/api/chart/{market}/{symbol}")
async def chart_data(
    market: str,
    symbol: str,
    range: str = Query(default="1d", pattern="^(1d|5d|1mo|3mo)$"),
) -> dict[str, Any]:
    mkt = market.lower()
    if mkt not in ("tw", "us"):
        raise HTTPException(status_code=400, detail="market must be tw or us")
    sym = symbol.strip().upper()
    cache = CHART_CACHE if range in ("1d", "5d") else CHART_DAILY_CACHE
    cache_key = f"{mkt}:{sym}:{range}"
    hit = cache.get(cache_key)
    if hit is not None:
        return hit

    loop = asyncio.get_running_loop()
    data = await loop.run_in_executor(EXECUTOR, _fetch_chart_sync, mkt, sym, range)

    if range == "1d" and data.get("points"):
        q_list = await (get_tw_quotes([sym]) if mkt == "tw" else get_us_quotes([sym]))
        q = q_list[0] if q_list and not q_list[0].get("error") else None
        if q:
            if q.get("prev_close") is not None:
                data["prev_close"] = q["prev_close"]
            live_price = q.get("price")
            if live_price is not None:
                pts = data["points"]
                last_pt = pts[-1]
                # Append live price tick if market is currently open or newer
                now_tz = datetime.now(TZ_TW if mkt == "tw" else TZ_US)
                offset_sec = int(now_tz.utcoffset().total_seconds()) if now_tz.utcoffset() else 0
                now_shifted = int(now_tz.timestamp()) + offset_sec
                if abs(last_pt["value"] - live_price) > 1e-6 and now_shifted > last_pt["time"] and (now_shifted - last_pt["time"]) < 3600:
                    pts.append({
                        "time": now_shifted,
                        "value": live_price,
                        "open": last_pt["value"],
                        "high": max(last_pt["value"], live_price),
                        "low": min(last_pt["value"], live_price),
                        "volume": 0,
                    })

    if data.get("points") or data.get("candles"):
        cache[cache_key] = data
    return data


@app.get("/api/validate")
async def validate_ticker(
    market: str = Query(..., pattern="^(tw|us)$"),
    symbol: str = Query(..., min_length=1, max_length=16),
) -> JSONResponse:
    sym = symbol.strip().upper()
    # Allow user to paste e.g. 2330.TW or 2330.TWO into TW input
    if market == "tw":
        if sym.endswith(".TWO"):
            sym = sym[:-4]
            TW_EXCHANGE_CACHE[sym] = "otc"
        elif sym.endswith(".TW"):
            sym = sym[:-3]
            TW_EXCHANGE_CACHE[sym] = "tse"
        res = await get_tw_quotes([sym])
    else:
        res = await get_us_quotes([sym])

    if not res or res[0].get("error"):
        return JSONResponse(
            status_code=404,
            content={"ok": False, "error": f"找不到 {sym} 的真實報價，請確認代碼是否正確"},
        )
    return JSONResponse(status_code=200, content={"ok": True, "quote": res[0]})


if __name__ == "__main__":
    import uvicorn

    port = int(os.environ.get("PORT", "8000"))
    uvicorn.run("app:app", host="0.0.0.0", port=port)

