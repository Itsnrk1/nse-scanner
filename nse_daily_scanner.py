# =============================================================================
# NSE DAILY MOMENTUM VALIDATION SCANNER — frozen January research rules
# =============================================================================
# Three SHORT-only experiments and a separate original LONG/SHORT baseline.
# Latest completed session only; no morning or preceding-day conditions.
# Entry: next real exchange session's exact 09:15 open; exit: exact 15:27 open.
# Research period ended 31 Dec 2026. Rolling replay is exploratory, not live.
# The first 20 completed exchange sessions following the first eligible
# pre-open snapshot are the forward experiment. Persist momentum_forward_state.json
# between GitHub runs; keep the file with index.html and historical_signals.csv.
# No trading or live tracker. NSE candles only; full EQ universe.
# Install: pip install pandas numpy requests
# Run: python nse_daily_scanner.py ; --rules ; --check UJINPHARMA
# =============================================================================


# DATA-ACCURACY SAFEGUARDS
#   * Before a scan, NSE's candle times are VERIFIED against the known session
#     shape: on a liquid reference stock a full session must start at 09:15 and
#     end at 15:29. If it does not, the scan stops instead of guessing.
#   * Whether NSE stamps a candle with its start or its end is detected from the
#     data (a day with a 09:15 stamp and no 15:30 stamp = start stamps).
#   * Prices are rounded to 2 decimals.
#   * Zero-volume and corrupt candles (price <= 0, close/open outside the
#     high-low range) are dropped and treated as MISSING.
#   * Every row in the report shows each candle's open -> close and volume, so
#     any signal can be checked against a chart in seconds.
#   * Verify loaded rules (no data downloads): python nse_daily_scanner.py --rules
#   * Single-stock audit:   python nse_daily_scanner.py --check RELIANCE TCS
#   * Raw feed diagnostics: python nse_daily_scanner.py --nse-debug RELIANCE
#
# INSTALL:
#   python -m pip install pandas requests
#
# =============================================================================

import base64
import csv
import datetime
import html
import gzip
import zipfile
import json
import math
import os
import random
import statistics
import sys
import threading
import time
import warnings

from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed, wait, FIRST_COMPLETED
from io import BytesIO, StringIO, TextIOWrapper

import pandas as pd
import numpy as np
import requests

warnings.filterwarnings("ignore")


# =============================================================================
# CONFIGURATION
# =============================================================================

# Worker threads. NSE requests are throttled separately (NSE_MAX_CONNECTIONS /
# NSE_MIN_INTERVAL below), so more workers than connections only wait in line.
MAX_WORKERS = 6

# Attempts per request (only rate limits / network errors are retried).
MAX_RETRIES = 3

REQUEST_TIMEOUT = 20
ARCHIVE_WORKERS = 3
# Exact official identities can avoid a redundant symbol-search request.
USE_VERIFIED_DATED_TOKEN = True
# Progress is shown even when individual network requests take a long time.
PROGRESS_HEARTBEAT_SECONDS = 30

# Original source quality threshold (retained for compatibility).
# the report shows a "data looks incomplete" warning. Kept low because
# illiquid stocks often have a no-trade candle.
SESSION_COMPLETE_SHARE = 0.20

# A short description of the rules, shown at the top of every report and in the
# console so a result can always be tied to the rule set that produced it.
SCANNER_REVISION = "2027-01-01-FROZEN-MOMENTUM-V1"

STRATEGY_RULES = (
    "High frequency: bearish 3m + 5m seconds with higher second-last volumes, "
    "1m final volume > second-last volume, bearish net 15:00–15:30. "
    "Balanced: high frequency + bearish 15m second-last with higher volume. "
    "Higher accuracy: bearish 3m + 5m + 15m seconds with higher volumes, "
    "1m final volume > second-last, bearish 14:45 15m candle; no 30m net requirement. "
    "Experimental groups are SHORT-only; 1m colour unrestricted. Original baseline "
    "requires all four seconds aligned and second-last volume > last on all four."
)


NSE_FEED_NOTE = (
    "All candles use NSE minute data. Native gaps require verified no-trade evidence or verified "
    "NSE half-minute recovery, otherwise the affected rule remains unresolved. "
    "NSE closing-volume estimates are labelled and used; an incomplete candle is never invented. "
    "Only the candles required by each individual strategy affect its verdict."
)




# No stock may be lost to a technical failure. After the main scan, stocks that
# ERRORED are retried (waiting first, with fewer workers).
RETRY_ROUNDS = 3
RETRY_WAIT_SECONDS = (30, 60, 120)
RETRY_WORKERS = 3

# Recheck only unresolved candidates after the main scan, not settled no-trade windows.
RECHECK_UNRESOLVED = True
RECHECK_DELAY_SECONDS = 15

# Lookback for discovering the latest completed session, including after long weekends.
NSE_HISTORY_DAYS = 8

# NSE moved its websites from nseindia.com to nseindia.in in November 2026
# (the old hosts answer with a 301 redirect, which silently drops the session
# cookies). A redirect is refused with a message naming the new host: if NSE
# moves again, change these two lines.
NSE_WWW_HOST = "https://www.nseindia.in"
NSE_CHARTING_HOST = "https://charting.nseindia.in"

# Manual correction (minutes) added to every NSE candle time. Leave at 0 unless
# the time check at the start of a run fails AND `--nse-debug` shows a constant
# offset (e.g. the day's first candle stamped 09:16 instead of 09:15 -> -1).
NSE_TIME_SHIFT_MINUTES = 0

# Stock -> NSE chart token, saved between runs so each symbol is looked up once.
NSE_TOKEN_CACHE_FILE = "nse_token_cache.json"

# NSE answers a burst of requests with HTTP 403/429, so requests are spaced out
# and only a few run at once, however many worker threads there are:
NSE_MAX_CONNECTIONS = 3

# Minimum gap (seconds) between any two NSE requests, all threads together.
NSE_MIN_INTERVAL = 0.4

# If NSE refuses this many requests in a row, it is PAUSED: every worker waits
# NSE_COOLDOWN_SECONDS and then carries on. Each further pause without a success
# in between doubles the wait (up to NSE_COOLDOWN_MAX). After NSE_MAX_COOLDOWNS
# such pauses in a row, the rest of the main scan is skipped (those stocks are
# marked ERROR) and the retry rounds try them again after a longer wait.
NSE_REFUSALS_BEFORE_COOLDOWN = 4
NSE_COOLDOWN_SECONDS = 45
NSE_COOLDOWN_MAX = 600
NSE_MAX_COOLDOWNS = 4

# If NSE has served NOTHING usable after this many stocks, stop for the run
# (it is not working from this network / the API changed).
NSE_GIVE_UP_AFTER = 40

# Direction follows the common second-last candle colour.
STRATEGIES = {
    "high_frequency": "A · High frequency (SHORT)",
    "balanced": "B · Balanced (SHORT)",
    "higher_accuracy": "C · Higher accuracy (SHORT)",
    "baseline": "Original baseline (LONG / SHORT) — comparison only",
}
FORWARD_STATE_FILE = "momentum_forward_state.json"
FORWARD_LIMIT = 20
RESEARCH_CUTOFF = "2026-12-31"
# Frozen strategy identity: don't silently reuse an incompatible saved ledger.
FORWARD_RULE_ID = "2027-01-01-momentum-v1"
_FORWARD = {}
_FORWARD_BY_SYMBOL = {}


# Exit time shown in the report.
EXIT_TIMES = ("15:27",)
EXIT_TIME_LABEL = EXIT_TIMES[-1]
ROUND_TRIP_COST_PCT = 0.10

# NSE session times in minutes after midnight (IST).
MARKET_OPEN_MINUTES = 9 * 60 + 15
MARKET_CLOSE_MINUTES = 15 * 60 + 30

# After the 15:30 close, NSE needs a few minutes to publish the final candles.
# Today's session is only treated as complete this many minutes after the close
# (default 15:50); before that the scanner still reads yesterday.
DATA_READY_BUFFER_MINUTES = 20


# =============================================================================
# HISTORICAL SIGNALS / BACKTEST
# =============================================================================

# Daily scan and historical replay share one NSE download per stock by default.
# --scan-only requests only the latest completed signal session for each stock.
SEARCH_HISTORY = True

# Calendar days of 1-minute history requested from NSE when SEARCH_HISTORY is
# on. NSE keeps about 30 (about 20 sessions). A bigger window means a larger
# download per stock (about 375 rows per session), so scans are slower.
HISTORY_LOOKBACK_DAYS = 30

# All matching historical signals in the available window.
HISTORY_MAX_SIGNALS_PER_STOCK = None

# Historical replays require the exact open at 09:15 and at each exit.
EXIT_PRICE = "open"

# Past signals are saved here (written only when there are some).
HISTORY_CSV_FILE = "historical_signals.csv"

# Shown with the backtest results.
HISTORY_NOTE = (
    "All confirmed historical matches per stock in the available rolling NSE window; "
    "not limited to one. Overlapping groups are evaluated separately. Historical "
    "matches are not prospectively recorded signals. Exact 09:15 and 15:27 opens "
    "only; missing exits are not losses. Net returns subtract 0.10 percentage points; "
    "no leverage, actual broker charges, short availability or execution guarantees."
)


def history_days():
    """Calendar days of history requested from NSE."""

    if SEARCH_HISTORY:
        return max(NSE_HISTORY_DAYS, HISTORY_LOOKBACK_DAYS)

    return NSE_HISTORY_DAYS


# =============================================================================
# STOCK UNIVERSE
# =============================================================================

# All normal daily and historical scans use every EQ symbol in the official file.
# The three locations serve the same NSE publication. The minimum is a guard
# against obviously partial downloads; every EQ row above it is included.
NSE_EQUITY_URLS = (
    "https://nsearchives.nseindia.in/content/equities/EQUITY_L.csv",
    "https://nsearchives.nseindia.com/content/equities/EQUITY_L.csv",
    "https://archives.nseindia.com/content/equities/EQUITY_L.csv",
)
MIN_EXPECTED_EQ_SYMBOLS = 1800


# =============================================================================
# REQUIRED CANDLES
# =============================================================================

# All required windows use the NSE 09:15 grid.
CLOSING_PAIRS = {"1m": (1528, 1529), "3m": (1524, 1527), "5m": (1520, 1525), "15m": (1500, 1515)}
SLOTS = [(tf, hm) for tf, pair in CLOSING_PAIRS.items() for hm in pair] + [("15m", 1445), ("30m", 1500)]
SLOT_KEYS = [f"{tf}_{hm:04d}" for tf, hm in SLOTS]
SESSION_FIELDS = (("Latest", "previous_day", "candles"),)
SESSION_TIMEFRAMES = {"Latest": tuple(CLOSING_PAIRS) + ("30m",)}


# =============================================================================
# HTTP HEADERS
# =============================================================================

NSE_HEADERS = {
    "User-Agent":
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0 Safari/537.36",
    "Accept":
        "text/csv,text/html,application/xhtml+xml,"
        "application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": NSE_WWW_HOST + "/",
}


# =============================================================================
# UNIVERSE LOADING
# =============================================================================

def get_stock_universe():
    """Load all EQ symbols from NSE's equity roster, or fail before scanning."""
    failures = []
    with requests.Session() as session:
        session.headers.update(NSE_HEADERS)
        try:
            session.get(NSE_WWW_HOST + "/", timeout=15)
        except requests.RequestException:
            pass

        for url in NSE_EQUITY_URLS:
            try:
                response = session.get(url, timeout=30)
                response.raise_for_status()
                frame = pd.read_csv(StringIO(response.content.decode("utf-8-sig")),
                                    dtype=str, keep_default_na=False)
                frame.columns = frame.columns.str.strip().str.upper()
                required = {"SYMBOL", "SERIES", "ISIN NUMBER"}
                if not required.issubset(frame.columns):
                    raise ValueError("Missing equity-list columns: " + ", ".join(sorted(required - set(frame.columns))))
                series = frame["SERIES"].str.strip().str.upper()
                if series.eq("").any():
                    raise ValueError("A security has no series in the equity file")
                eq = frame.loc[series.eq("EQ")]
                symbols = eq["SYMBOL"].str.strip().str.upper()
                if symbols.eq("").any() or symbols.duplicated().any():
                    raise ValueError("An EQ symbol is blank or duplicated")
                if not eq["ISIN NUMBER"].str.strip().str.fullmatch(r"[A-Z0-9]{12}").all():
                    raise ValueError("An EQ security has an incomplete or malformed ISIN")
                if len(symbols) < MIN_EXPECTED_EQ_SYMBOLS:
                    raise ValueError(f"Equity roster appears truncated: {len(symbols)} EQ symbols")
                _roster_isins.clear()
                _roster_isins.update(zip(symbols, eq["ISIN NUMBER"].str.strip()))
                return symbols.tolist(), f"NSE official equity list (all EQ) | {url}"
            except (requests.RequestException, ValueError) as exc:
                failures.append(f"{url}: {exc}")
    raise RuntimeError("Full NSE EQ list unavailable. Scan stopped. " + " | ".join(failures))


# =============================================================================
# CLEAN CANDLE DATA
# =============================================================================

def clean_candle_data(df):
    """A frame indexed by candle start time (IST) with Open/High/Low/Close/
    Volume -> a tidy frame (date, hm, open, high, low, close, volume) holding
    only regular-session candles that can be trusted."""

    if df is None or df.empty:
        return None

    ledger = df.attrs.get("volume_ledger", {})
    df = plain_rows(df).reset_index()

    timestamp_column = None
    for candidate in ("Datetime", "Date", "datetime", "date", "index"):
        if candidate in df.columns:
            timestamp_column = candidate
            break

    if timestamp_column is None:
        return None

    ts = pd.to_datetime(df[timestamp_column], errors="coerce", utc=False)

    valid = ts.notna()
    if not valid.any():
        return None

    df = df.loc[valid].copy()
    ts = ts.loc[valid]

    if ts.dt.tz is not None:
        ts = ts.dt.tz_convert("Asia/Kolkata")
    else:
        ts = ts.dt.tz_localize("Asia/Kolkata")

    if not all(c in df.columns for c in ("Open", "High", "Low", "Close", "Volume")):
        return None

    out = pd.DataFrame({
        "date": ts.dt.strftime("%Y-%m-%d").values,
        "hm": (ts.dt.hour * 100 + ts.dt.minute).values,
        "open": pd.to_numeric(df["Open"], errors="coerce").values,
        "high": pd.to_numeric(df["High"], errors="coerce").values,
        "low": pd.to_numeric(df["Low"], errors="coerce").values,
        "close": pd.to_numeric(df["Close"], errors="coerce").values,
        "volume": pd.to_numeric(df["Volume"], errors="coerce").values,
        "est": (
            df["Estimated"].astype(bool).values if "Estimated" in df.columns else False
        ),
    })

    # Regular NSE session only (09:15 - 15:29; the last 1-minute candle is 15:29).
    out = out[out["hm"].between(915, 1529)]

    # Keep evidence of genuine zero prints distinct from rejected prices or volume estimates.
    observed = {day:set(group["hm"]) for day,group in out.groupby("date",sort=False)}
    flat_zero = (out["volume"].eq(0) & ~out["est"] & out["open"].gt(0)
                 & out["open"].eq(out["close"]) & out["open"].eq(out["high"])
                 & out["open"].eq(out["low"]))
    zero = {day:set() for day in observed}
    for day, group in out.loc[flat_zero, ["date","hm"]].groupby("date",sort=False):
        zero[day] = set(group["hm"])
    out = out.dropna(subset=["open", "high", "low", "close", "volume"])

    # NSE ticks are 0.01 or larger, so 2 decimals keep every real price and
    # remove any float noise.
    for column in ("open", "high", "low", "close"):
        out[column] = out[column].round(2)

    # Drop candles that cannot be trusted; they then count as MISSING, which
    # can only block a signal, never create one:
    #   - volume 0: nothing traded, so there is no real candle;
    #   - a price <= 0, or open/close outside the high-low range: corrupt data.
    tolerance = 0.011
    body_high = out[["open", "close"]].max(axis=1)
    body_low = out[["open", "close"]].min(axis=1)

    sane = (
        (out["volume"] > 0)
        & (out[["open", "high", "low", "close"]].min(axis=1) > 0)
        & (out["high"] + tolerance >= body_high)
        & (out["low"] - tolerance <= body_low)
        & (out["high"] + tolerance >= out["low"])
    )

    out = out[sane]

    out = out.drop_duplicates(subset=["date", "hm"], keep="last")

    if out.empty:
        return None

    out.attrs.update(volume_ledger=ledger, observed=observed, zero_minutes=zero)
    return out


# =============================================================================
# NSE CHARTING SOURCE   (the only data source)
# =============================================================================
#
# NSE's own chart site serves candles through two JSON endpoints, both called
# with plain GET requests (parameters in the URL query string) on the
# charting host (see NSE_CHARTING_HOST):
#   1) symbolsDynamic       : symbol -> scripcode (token)
#   2) symbolHistoricalData : token + time range + interval -> candles
# What NSE's chart page sends, and what this code copies (as of Nov 2026):
#   * the session cookies are collected from the main site (NSE_WWW_HOST) and
#     sent as a Cookie header;
#   * the history "token" is base64("<scripcode>-<DDMMYYYY>") with today's IST
#     date. A bare scripcode is answered with {"status": true, "data": []};
#   * intraday timeInterval is in SECONDS (60 = one minute), and fromDate /
#     toDate are IST-shifted Unix seconds (real time + 5h30m); history is cut
#     by whole sessions, so the range starts at an IST midnight;
#   * each candle's time is IST-shifted epoch milliseconds, so it reads as
#     India clock time. Older days are stamped at the minute's last trade
#     (09:15:55), the latest day at the minute's start (09:15:00): every stamp
#     is floored to its minute, exact repeats are dropped and other rows of the
#     same minute are merged;
#   * daily reconciliation includes post-close prints. Each final candle includes the 15:29 minute.
# It is unofficial and undocumented, so it can change or be blocked.
#
# Regular candles are requested at one-minute resolution;
# 3-minute candles are built from them on the 09:15 grid.
# Before a scan starts, the day shape is checked on liquid reference stocks
# (see nse_preflight).

NSE_SEARCH_URL = NSE_CHARTING_HOST + "/v1/exchanges/symbolsDynamic"
NSE_HISTORY_URL = NSE_CHARTING_HOST + "/v1/charts/symbolHistoricalData"
NSE_HOME_URL = NSE_WWW_HOST
NSE_WARMUP_URL = NSE_WWW_HOST + "/get-quote/equity/RELIANCE/Reliance-Industries-Limited"

# NSE's chart timestamps and dates are IST-shifted: real Unix time + 5h30m.
IST_OFFSET_SECONDS = 5 * 3600 + 30 * 60

# Liquid stocks used (in order) for the one-time check of NSE's candle times.
# Liquid NSE ETFs trade through the regular cash close. These are clock references only.
NSE_REFERENCE_SYMBOLS = ("NIFTYBEES", "BANKBEES", "GOLDBEES")

NSE_CHART_HEADERS = {
    "User-Agent":
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/134.0.0.0 Safari/537.36",
    "Accept": "application/json, text/javascript, */*; q=0.01",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": NSE_WWW_HOST + "/",
    "X-Requested-With": "XMLHttpRequest",
}

NSE_PAGE_HEADERS = {
    "User-Agent": NSE_CHART_HEADERS["User-Agent"],
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}

_nse_local = threading.local()
_nse_lock = threading.Lock()
_nse_slots = threading.BoundedSemaphore(NSE_MAX_CONNECTIONS)
_nse_tokens = {}
_nse_state = {
    "failures": 0, "blocked": False, "attempts": 0, "successes": 0,
    "pause_until": 0.0, "cooldowns": 0, "cooldown_s": NSE_COOLDOWN_SECONDS,
    "pauses": 0, "paused_seconds": 0.0,
}
_nse_rate_lock = threading.Lock()
_nse_next = [0.0]
_nse_misses = {}
_daily_volumes = {}
_session_masters = {}
_traded_issues = {}
_roster_isins = {}

_nse_calibration = {"done": False, "ok": None, "shift": NSE_TIME_SHIFT_MINUTES, "detail": ""}


class NseNoData(Exception):
    """NSE answered, but has no usable data for this stock."""


def is_no_data(info):
    """True for "NO_DATA" and "NO_DATA: <detail>" (a stock with no data, as
    opposed to a real error)."""

    return str(info).startswith("NO_DATA")


def snippet(value, limit=200):
    """A short, single-line preview of a reply for error messages."""

    try:
        text = value if isinstance(value, str) else json.dumps(value, default=str)
    except Exception:
        text = repr(value)

    text = " ".join(str(text).split())

    return text if len(text) <= limit else text[:limit] + "..."


def nse_throttle():
    """Space NSE requests at least NSE_MIN_INTERVAL seconds apart, across all
    worker threads."""

    with _nse_rate_lock:
        now = time.monotonic()
        wait = _nse_next[0] - now
        _nse_next[0] = max(now, _nse_next[0]) + NSE_MIN_INTERVAL

    if wait > 0:
        time.sleep(wait)


def nse_session(refresh=False):
    """One requests session per worker thread. The session cookies NSE sets on
    its main site are collected once and then sent as an explicit Cookie header
    on every API call (the way NSE's chart page does), because the API lives on
    another host (charting.*) where a cookie jar would not send them."""

    session = getattr(_nse_local, "session", None)

    if session is None or refresh:
        session = requests.Session()
        session.headers.update(NSE_CHART_HEADERS)

        for page in (NSE_HOME_URL + "/", NSE_WARMUP_URL):
            try:
                nse_throttle()
                response = session.get(
                    page, headers=NSE_PAGE_HEADERS, timeout=REQUEST_TIMEOUT,
                    allow_redirects=False,
                )

                if response.status_code in (301, 302, 303, 307, 308):
                    _nse_local.moved = response.headers.get("Location", "?")
            except Exception:
                pass

        _nse_local.cookie_header = "; ".join(
            f"{cookie.name}={cookie.value}" for cookie in session.cookies
        )
        session.cookies.clear()
        _nse_local.session = session

    return session


def nse_get(url, params=None):
    """GET a JSON reply from NSE's chart API (parameters go in the query
    string, session cookies in a Cookie header). Requests are throttled; rate
    limits and blocks are retried after a wait. A redirect is never followed
    (NSE moved hosts in Nov 2026 and a followed redirect loses the cookies): it
    raises at once, naming the new host. Raises RuntimeError with a readable
    reason if every attempt fails."""

    last_error = "NSE request failed"
    refresh = False

    for attempt in range(MAX_RETRIES):

        try:
            nse_wait_if_paused()
            if _nse_state["blocked"]:
                raise RuntimeError("NSE circuit breaker paused this run")

            with _nse_slots:
                session = nse_session(refresh)
                cookie_header = getattr(_nse_local, "cookie_header", "")
                moved = getattr(_nse_local, "moved", None)

                nse_throttle()
                response = session.get(
                    url, params=params,
                    headers={"Cookie": cookie_header} if cookie_header else None,
                    timeout=REQUEST_TIMEOUT, allow_redirects=False,
                )

            refresh = False
            status = response.status_code

            if status in (301, 302, 303, 307, 308):
                where = response.headers.get("Location", moved or "?")
                raise RuntimeError(
                    f"NSE redirected the request to {where}: NSE has moved hosts - "
                    f"update NSE_WWW_HOST / NSE_CHARTING_HOST in the CONFIGURATION section"
                )

            if status in (401, 403):
                n_cookies = len([c for c in cookie_header.split(";") if c.strip()])
                last_error = (
                    f"NSE refused the request (HTTP {status}, {n_cookies} session cookies); "
                    f"NSE is probably rate-limiting or blocking this network"
                )
                # One fresh session at most per call: opening many new sessions
                # while NSE is refusing us only makes the block worse.
                refresh = attempt == 0
                time.sleep(3.0 * (attempt + 1))
            elif status == 429:
                last_error = "NSE rate limit (HTTP 429)"
                time.sleep(4.0 * (2 ** attempt))
            elif status >= 400:
                last_error = f"NSE HTTP {status}"
            else:
                try:
                    return response.json()
                except ValueError:
                    last_error = "NSE returned a non-JSON reply (probably a block page)"
                    refresh = attempt == 0

        except requests.RequestException as e:
            last_error = f"NSE network error: {type(e).__name__}"
            # Do not spend two extra warm-up requests after an ordinary timeout.
            refresh = False

        if attempt < MAX_RETRIES - 1:
            time.sleep(1.0 * (2 ** attempt) + random.uniform(0.2, 1.0))

    raise RuntimeError(last_error)


def nse_search(symbol):
    """Search NSE's chart site for a symbol: (reply, items). All segments are
    searched; the exact-match check in nse_lookup then picks the equity."""

    result = nse_get(NSE_SEARCH_URL, {"segment": "", "symbol": symbol.upper()})

    if isinstance(result, list):
        return result, result

    if isinstance(result, dict) and isinstance(result.get("data"), list):
        return result, result["data"]

    return result, []


def nse_lookup(symbol):
    """(token, chart_symbol, symbol_type) for an equity. Raises NseNoData with a
    reason if NSE has no exact match (a stock is never guessed from a partial
    match) and RuntimeError if NSE's reply is not understood."""

    with _nse_lock:
        if symbol in _nse_tokens and _nse_tokens[symbol]:
            return _nse_tokens[symbol]

        if symbol in _nse_misses:
            raise NseNoData(_nse_misses[symbol])

    result, items = nse_search(symbol)

    if items:
        pass
    elif isinstance(result, dict) and result.get("status") is False:
        detail = f"NSE symbol search said status=false | e.g. {symbol}: {snippet(result)}"

        with _nse_lock:
            _nse_misses[symbol] = detail

        raise NseNoData(detail)
    elif not isinstance(result, (dict, list)):
        raise RuntimeError(
            f"NSE symbol search gave an unexpected reply | e.g. {symbol}: {snippet(result)}"
        )

    if not items:
        detail = f"NSE symbol search returned no results | e.g. {symbol}: {snippet(result)}"

        with _nse_lock:
            _nse_misses[symbol] = detail

        raise NseNoData(detail)

    wanted = {symbol.upper(), f"{symbol.upper()}-EQ"}
    matches = [
        i for i in items
        if isinstance(i, dict) and str(i.get("symbol", "")).upper() in wanted
    ]

    # Prefer a real equity over anything else that happens to share the name.
    matches.sort(key=lambda i: str(i.get("type", "")).lower() != "equity")

    if matches:
        item = matches[0]

        try:
            found = (
                str(item["scripcode"]), str(item["symbol"]),
                str(item.get("type") or "Equity"),
            )
        except KeyError as e:
            raise RuntimeError(
                f"NSE search result lacks field {e} | e.g. {symbol}: {snippet(item)}"
            )

        with _nse_lock:
            _nse_tokens[symbol] = found

        return found

    other_series = [
        str(i.get("symbol")) for i in items
        if isinstance(i, dict)
        and str(i.get("symbol", "")).upper().startswith(symbol.upper() + "-")
        and not str(i.get("symbol", "")).upper().endswith("-EQ")
    ]

    if other_series:
        detail = (
            f"not an EQ-series stock (NSE lists it as {other_series[:2]}) "
            f"| e.g. {symbol}"
        )

        with _nse_lock:
            _nse_misses[symbol] = detail

        raise NseNoData(detail)

    first = items[0] if isinstance(items[0], dict) else {}
    names = [str(i.get("symbol")) for i in items[:4] if isinstance(i, dict)]
    detail = (
        f"NSE symbol search returned results but no exact match | e.g. "
        f"{symbol} -> {names}, fields {sorted(first)[:8]}"
    )

    with _nse_lock:
        _nse_misses[symbol] = detail

    raise NseNoData(detail)


def nse_chart_token(scripcode, now=None):
    """The `token` NSE's history endpoint takes: base64("<scripcode>-<DDMMYYYY>")
    with today's IST date, the way NSE's chart page sends it. A bare scripcode is
    answered with {"status": true, "data": []} and no candles."""

    now = time.time() if now is None else now
    ist_date = datetime.datetime.fromtimestamp(
        now + IST_OFFSET_SECONDS, datetime.timezone.utc
    ).strftime("%d%m%Y")

    return base64.b64encode(f"{scripcode}-{ist_date}".encode()).decode()


def session_security(symbol, day):
    """Identify one active EQ entry in the dated security file or the daily trading report."""
    by_symbol, by_isin = _session_masters.get(day, ({}, {}))
    isin = _roster_isins.get(symbol)
    entry = by_isin.get(isin) if isin else by_symbol.get(symbol)
    if entry:
        return entry
    issue = _traded_issues.get(day, {}).get(isin)
    if issue:
        return (isin, issue[0], issue[1], False)
    return None


def load_session_master(day):
    date = datetime.date.fromisoformat(day)
    filename = f"NSE_CM_security_{date:%d%m%Y}.csv.gz"
    for host in ("nsearchives.nseindia.in", "nsearchives.nseindia.com"):
        try:
            nse_throttle()
            response = requests.get(f"https://{host}/content/cm/{filename}",
                                    headers=NSE_HEADERS, timeout=REQUEST_TIMEOUT)
            response.raise_for_status()
            data = gzip.decompress(response.content).decode("utf-8-sig")
            entries = []
            for row in csv.DictReader(StringIO(data)):
                if row["SctySrs"].strip() != "EQ" or row["DelFlg"].strip() != "N":
                    continue
                isin, ticker, token = (row[k].strip() for k in ("ISIN", "TckrSymb", "FinInstrmId"))
                if len(isin) != 12 or not ticker or not token.isdigit():
                    continue
                # NSE/CMTR/68176: indicator 4 is the periodic call auction (CA2).
                auction = row["CallAuctnInd"].strip() == "4" and row["ElgbltyNrmlMkt"].strip() == "0"
                entries.append((isin, ticker, token, auction))
            isins = Counter(e[0] for e in entries)
            symbols = Counter(e[1] for e in entries)
            distinct = [e for e in entries if isins[e[0]] == symbols[e[1]] == 1]
            if distinct:
                return {e[1]: e for e in distinct}, {e[0]: e for e in distinct}
        except (requests.RequestException, OSError, EOFError, ValueError, KeyError, csv.Error):
            continue
    return {}, {}


def read_traded_issues(payload, day):
    """Exact EQ identifiers and quantities in NSE's dated common bhavcopy."""
    expected = f"BhavCopy_NSE_CM_0_0_0_{day.replace('-', '')}_F_0000.csv"
    with zipfile.ZipFile(BytesIO(payload)) as archive:
        with archive.open(expected) as stream:
            records = csv.DictReader(TextIOWrapper(stream, encoding="utf-8-sig"))
            issues, quantities = {}, {}
            for record in records:
                if record["TradDt"] != day:
                    raise ValueError("Unexpected NSE trading date")
                if record["Sgmt"].strip() != "CM" or record["SctySrs"].strip() != "EQ":
                    continue
                isin, ticker, token = (record[k].strip() for k in ("ISIN", "TckrSymb", "FinInstrmId"))
                qty = int(record["TtlTradgVol"])
                if len(isin) != 12 or not ticker or not token.isdigit() or qty < 0 or ticker in quantities or isin in issues:
                    raise ValueError("Ambiguous or malformed dated equity identity")
                quantities[ticker] = qty
                issues[isin] = (ticker, token)
    return issues, quantities


def official_quantity(symbol, day):
    """On a rename, use the quantity of the same ISIN on the signal date."""
    security = session_security(symbol, day)
    if security:
        issue = _traded_issues.get(day, {}).get(security[0])
        if issue and issue[1] == security[2]:
            return _daily_volumes.get(day, {}).get(issue[0])
    return _daily_volumes.get(day, {}).get(symbol)


def load_daily_volumes(day):
    """Read dated NSE EQ quantities and, when provided, the matching instrument identifiers."""
    date = datetime.date.fromisoformat(day)
    zip_name = f"BhavCopy_NSE_CM_0_0_0_{date:%Y%m%d}_F_0000.csv.zip"
    for host in ("nsearchives.nseindia.in", "nsearchives.nseindia.com"):
        try:
            nse_throttle()
            response = requests.get(f"https://{host}/content/cm/{zip_name}", headers=NSE_HEADERS,
                                    timeout=REQUEST_TIMEOUT)
            response.raise_for_status()
            issues, quantities = read_traded_issues(response.content, day)
            if quantities:
                _traded_issues[day] = issues
                return quantities
        except (requests.RequestException, OSError, zipfile.BadZipFile, KeyError, ValueError, csv.Error):
            continue

    filename = f"sec_bhavdata_full_{date:%d%m%Y}.csv"
    for host in ("nsearchives.nseindia.in", "nsearchives.nseindia.com"):
        try:
            nse_throttle()
            response = requests.get(f"https://{host}/products/content/{filename}",
                                    headers=NSE_HEADERS, timeout=REQUEST_TIMEOUT)
            response.raise_for_status()
            rows = csv.DictReader(StringIO(response.content.decode("utf-8-sig")),
                                  skipinitialspace=True)
            quantities = {}
            for row in rows:
                if datetime.datetime.strptime(row["DATE1"].strip(), "%d-%b-%Y").date() != date:
                    raise ValueError("Unexpected bhavcopy session")
                if row["SERIES"].strip() != "EQ":
                    continue
                symbol = row["SYMBOL"].strip()
                qty = int(row["TTL_TRD_QNTY"])
                if not symbol or qty < 0 or symbol in quantities:
                    raise ValueError("Invalid EQ row")
                quantities[symbol] = qty
            if quantities:
                return quantities
        except (requests.RequestException, KeyError, TypeError, ValueError, csv.Error):
            continue
    return {}


def nse_fix_day_total(frame, symbol=None):
    """Retain the original day-total correction and proof ledger, with compact array operations."""
    frame=frame.reset_index(drop=True)
    ledger={}
    qty=frame["Volume"].to_numpy(copy=False)
    hm=(frame["minute"].dt.hour*100+frame["minute"].dt.minute).to_numpy()
    groups=frame.groupby(frame["minute"].dt.date,sort=False).indices
    corrections=[]
    for date,index in groups.items():
        day=date.isoformat()
        total=official_quantity(symbol,day)
        q=qty[index]
        valid=np.isfinite(q).all() and (q>=0).all() and (q%1==0).all()
        if not valid:
            continue
        reported=int(q.sum())
        if total is not None:
            ledger[day]=(reported,total)
            if reported==total:
                continue
        regular=index[hm[index]<1530]
        if len(regular)<3:
            continue
        rv=qty[regular]
        peak_offset=int(np.argmax(rv))
        peak=int(regular[peak_offset])
        if hm[peak] not in (1528,1529):
            continue
        volume=rv[peak_offset]
        others=np.delete(rv,peak_offset)
        if total is not None and volume==total:
            remainder=total-(reported-int(volume))
        elif (total is None or reported>total) and (
                volume>=0.5*others.sum() and volume>3*others.max()):
            remainder=float("nan")
        else:
            continue
        if remainder<0:
            remainder=float("nan")
        corrections.append((peak,remainder))
    # Do not modify the source array while determining original quantities.
    for peak,remainder in corrections:
        frame.loc[peak,["Volume","Estimated"]]=[remainder,True]
    frame.attrs["volume_ledger"]=ledger
    return frame


def nse_candles_to_frame(data, shift=0, symbol=None):
    """NSE 1-minute rows -> a frame (Datetime index = the minute the candle
    STARTS, in IST; Open/High/Low/Close/Volume/Estimated) that clean_candle_data
    understands. Every stamp is floored to its minute, exact repeats are
    dropped, other rows of the same minute are merged, rows from 15:30 on are
    dropped and the day-total row is corrected (nse_fix_day_total). `shift`
    (minutes) is a manual correction (NSE_TIME_SHIFT_MINUTES). Raises
    ValueError when the times cannot be read."""

    df = pd.DataFrame(data)

    needed = ("time", "open", "high", "low", "close", "volume")
    absent = [c for c in needed if c not in df.columns]

    if absent:
        raise ValueError(f"unexpected NSE candle columns (missing {absent})")

    raw = pd.to_numeric(df["time"], errors="coerce")
    keep = raw.notna()
    df = df.loc[keep].reset_index(drop=True)
    raw = raw.loc[keep].reset_index(drop=True)

    if raw.empty:
        return None

    unit = "ms" if raw.abs().median() > 1e11 else "s"
    stamp = pd.to_datetime(raw, unit=unit)

    def in_session(values):
        minute_of_day = values.dt.hour * 60 + values.dt.minute
        return ((minute_of_day >= 9 * 60) & (minute_of_day <= 15 * 60 + 35)).mean()

    # NSE writes India clock time as if it were UTC. If the stamps only look
    # like trading hours after +05:30, they are real UTC.
    if in_session(stamp) < 0.5 and in_session(stamp + pd.Timedelta(hours=5, minutes=30)) >= 0.9:
        stamp = stamp + pd.Timedelta(hours=5, minutes=30)
    elif in_session(stamp) < 0.9:
        raise ValueError(
            f"NSE candle times do not fall inside trading hours | e.g. raw times "
            f"{raw.head(3).tolist()} ... {raw.tail(1).tolist()}, unit {unit}, "
            f"first {stamp.iloc[0]}, last {stamp.iloc[-1]}"
        )

    frame = pd.DataFrame({
        "minute": stamp.dt.floor("min"),
        "Open": pd.to_numeric(df["open"], errors="coerce"),
        "High": pd.to_numeric(df["high"], errors="coerce"),
        "Low": pd.to_numeric(df["low"], errors="coerce"),
        "Close": pd.to_numeric(df["close"], errors="coerce"),
        "Volume": pd.to_numeric(df["volume"], errors="coerce"),
    })

    # One bar per minute: exact repeats dropped, any other rows of the same
    # minute folded together (first open, highest high, lowest low, last close,
    # summed volume).
    frame = frame.sort_values("minute", kind="stable").drop_duplicates()
    invalid_volume = frame["Volume"].isna() | frame["Volume"].lt(0) | frame["Volume"].mod(1).ne(0)
    invalid_minutes = frame.loc[invalid_volume, "minute"]
    frame = (
        frame.groupby("minute", sort=True)
        .agg(Open=("Open", "first"), High=("High", "max"), Low=("Low", "min"),
             Close=("Close", "last"), Volume=("Volume", "sum"))
        .reset_index()
    )

    frame.loc[frame["minute"].isin(invalid_minutes), "Volume"] = float("nan")
    frame["Estimated"] = False
    frame = nse_fix_day_total(frame, symbol)
    ledger = frame.attrs["volume_ledger"]
    frame = plain_rows(frame)
    minute_of_day = frame["minute"].dt.hour * 60 + frame["minute"].dt.minute
    frame = frame[minute_of_day < MARKET_CLOSE_MINUTES].copy()
    if frame.empty:
        return None

    index = pd.DatetimeIndex(
        frame["minute"] + pd.Timedelta(minutes=shift)
    ).tz_localize("Asia/Kolkata")
    index.name = "Datetime"

    out = frame[["Open", "High", "Low", "Close", "Volume", "Estimated"]].copy()
    out.index = index
    out.attrs["volume_ledger"] = ledger

    return out


def nse_extract_candles(result):
    """NSE's history reply -> (candles, rest). candles is a list of dicts with
    time/open/high/low/close/volume (empty when the reply holds none); rest is
    the reply's other fields (e.g. {"status": true}). Understands a list of
    candles, {"data": [...]}, and the column format {"t": [...], "o": [...], ...}."""

    keys = ("t", "o", "h", "l", "c", "v")
    rest, data = {}, None

    if isinstance(result, list):
        data = result
    elif isinstance(result, dict):
        data = result.get("data")
        rest = {k: v for k, v in result.items() if k != "data"}

        if data is None and all(isinstance(result.get(k), list) for k in keys):
            data = {k: result[k] for k in keys}
            rest = {k: v for k, v in result.items() if k not in keys}
    else:
        raise RuntimeError(f"NSE history gave an unexpected reply: {snippet(result)}")

    if isinstance(data, dict) and all(isinstance(data.get(k), list) for k in keys):
        data = [
            {"time": t, "open": o, "high": h, "low": l, "close": c, "volume": v}
            for t, o, h, l, c, v in zip(*(data[k] for k in keys))
        ]
    elif isinstance(data, list) and data and isinstance(data[0], (list, tuple)) and len(data[0]) >= 6:
        names = ("time", "open", "high", "low", "close", "volume")
        data = [dict(zip(names, row[:6])) for row in data]

    return (data if isinstance(data, list) else []), rest


def request_chart_bars(identity, interval, first_day, last):
    token, chart_symbol, symbol_type = identity
    result = nse_get(NSE_HISTORY_URL, {
        "chartType": "I",
        "fromDate": first_day,
        "symbol": chart_symbol,
        "symbolType": symbol_type,
        "timeInterval": interval,
        "toDate": last,
        "token": nse_chart_token(token),
    })

    data, rest = nse_extract_candles(result)

    if not data or rest.get("status") is False:
        raise NseNoData(
            f"NSE history returned no candles | e.g. {chart_symbol}: {snippet(rest)}"
        )

    return data


def chart_bars(symbol, interval, first_day, last):
    """Fetch the range, using the dated EQ identity for the latest verified session."""
    targets = []
    for day in (_nse_calibration.get("verified_day"),):
        if not day:
            continue
        midnight = int(pd.Timestamp(day, tz="UTC").timestamp())
        start, end = max(first_day, midnight), min(last, midnight + 86399)
        if start <= end:
            targets.append((day, start, end, session_security(symbol, day)))
    attempted = None
    direct_attempted = None
    if USE_VERIFIED_DATED_TOKEN and targets and _roster_isins.get(symbol):
        identities = [security for _, _, _, security in targets]
        if all(identities) and all(i[:3] == identities[0][:3] for i in identities):
            isin, ticker, token, _ = identities[0]
            if isin == _roster_isins[symbol] and ticker.upper() == symbol.upper():
                direct_identity = (str(token), f"{ticker}-EQ", "Equity")
                with _nse_lock:
                    cached = _nse_tokens.get(symbol)
                # Prefer a previously verified chart identity if one exists.
                if not cached:
                    direct_attempted = direct_identity
                    try:
                        data = request_chart_bars(direct_attempted, interval, first_day, last)
                        with _nse_lock:
                            _nse_tokens[symbol] = direct_attempted
                        return data
                    except NseNoData:
                        # The chart's symbol naming may differ; fall back to
                        # the original verified search, never guess data.
                        pass
    try:
        attempted = nse_lookup(symbol)
        if any(security and str(attempted[0]) != security[2] for _, _, _, security in targets):
            raise NseNoData(f"Chart identity changed for {symbol} on a required session")
        if attempted == direct_attempted:
            raise NseNoData(f"Verified chart identity returned no candles for {symbol}")
        return request_chart_bars(attempted, interval, first_day, last)
    except NseNoData as exc:
        original = exc
    recovered = []
    for day, start, end, security in targets:
        if not security:
            continue
        isin, ticker, token, _ = security
        if targets[0][3] and isin != targets[0][3][0]:
            continue
        dated = _traded_issues.get(day, {}).get(isin)
        names = [ticker, symbol]
        if dated and dated[1] == token:
            names.append(dated[0])
        for name in dict.fromkeys(names):
            identity = (token, f"{name}-EQ", "Equity")
            if identity in (attempted, direct_attempted) and start == first_day and end == last:
                continue
            try:
                recovered.extend(request_chart_bars(identity, interval, start, end))
                break
            except NseNoData:
                pass
    if recovered:
        return recovered
    raise original


def nse_raw_minutes(symbol, shift):
    now_shifted = int(time.time()) + IST_OFFSET_SECONDS
    first_day = ((now_shifted - history_days() * 86400) // 86400) * 86400
    # In scan-only mode request just the latest completed exchange session.
    # Replay requests the full configured range.
    day = _nse_calibration.get("verified_day")
    if day:
        if not SEARCH_HISTORY:
            first_day = int(pd.Timestamp(day, tz="UTC").timestamp())
        now_shifted = min(now_shifted, int(pd.Timestamp(day, tz="UTC").timestamp()) + 86399)
    data = chart_bars(symbol, 60, first_day, now_shifted)
    frame = nse_candles_to_frame(data, shift, symbol)

    if frame is None:
        raise NseNoData(f"NSE history had no usable timestamps | e.g. {symbol}")

    return frame


def nse_fetch_minutes(symbol, shift):
    """1-minute candles for one stock from NSE: (rows, info). rows is a cleaned
    DataFrame (start-labelled minutes), or None with info "NO_DATA: <reason>"
    (NSE answered but has nothing for this stock) or an error message. Every
    failure carries a specific reason."""

    try:
        frame = nse_raw_minutes(symbol, shift)
        cleaned = clean_candle_data(frame)

        if cleaned is None or cleaned.empty:
            index = frame.index
            minute_of_day = index.hour * 60 + index.minute
            outside = int(((minute_of_day < 555) | (minute_of_day > 929)).sum())
            zero_volume = int((frame["Volume"].fillna(0) <= 0).sum())

            # Nothing traded at all in the whole window: no data, not an error.
            if zero_volume == len(frame):
                raise NseNoData(f"no traded candles in the last {history_days()} days | e.g. {symbol}")

            raise RuntimeError(
                f"all NSE candles were dropped by cleaning | e.g. {symbol}: "
                f"{len(frame)} candles, {zero_volume} with zero volume, "
                f"{outside} outside 09:15-15:29, first start "
                f"{index[0].strftime('%Y-%m-%d %H:%M')}, last start "
                f"{index[-1].strftime('%Y-%m-%d %H:%M')}"
            )

        return cleaned, "OK"

    except NseNoData as e:
        return None, f"NO_DATA: {e}"[:300]

    except Exception as e:
        return None, f"{type(e).__name__}: {e}"[:300]


def load_nse_token_cache():
    try:
        with open(NSE_TOKEN_CACHE_FILE, encoding="utf-8") as file:
            saved = json.load(file)

        with _nse_lock:
            for symbol, value in saved.items():
                if isinstance(value, list) and len(value) == 3:
                    _nse_tokens[symbol] = tuple(value)
    except Exception:
        pass


def save_nse_token_cache():
    with _nse_lock:
        saved = {k: list(v) for k, v in _nse_tokens.items() if v}

    if not saved:
        return

    try:
        with open(NSE_TOKEN_CACHE_FILE, "w", encoding="utf-8") as file:
            json.dump(saved, file)
    except Exception:
        pass


def plain_rows(rows):
    """Use a read-only pandas view without heavyweight evidence attrs.

    pandas 2.2+ deep-copies DataFrame.attrs during slicing/column access. The
    evidence stays on the original frame; all price-only operations use this
    metadata-free view. Never mutate the underlying rows through this view.
    """
    view = pd.DataFrame(rows, copy=False)
    view.attrs = {}
    return view


def day_structure(rows):
    """[(date, candle_count, first_hm, last_hm), ...] per session, oldest first."""

    return [
        (date, len(group), int(group["hm"].min()), int(group["hm"].max()))
        for date, group in plain_rows(rows).groupby("date", sort=True)
    ]


def nse_preflight():
    """Verify the latest clock and collect shared exchange dates for optional history."""
    if _nse_calibration["done"]:
        return bool(_nse_calibration["ok"])

    _nse_calibration["done"] = True
    shift = _nse_calibration["shift"]
    problems = []

    print()
    print("Checking NSE candle times against the 09:15-15:29 session shape...")

    # Merge dates across reference symbols. Do not substitute an older complete
    # date if the latest trading session is truncated.
    seen = set()
    verified = {}
    for symbol in NSE_REFERENCE_SYMBOLS:
        print(f"Clock reference: {symbol} ...", flush=True)
        rows, info = nse_fetch_minutes(symbol, shift)
        if rows is None:
            problems.append(f"{symbol}: {info}"[:220])
            continue
        sessions = [item for item in day_structure(rows) if session_is_complete(item[0])]
        if not sessions:
            problems.append(f"{symbol}: no completed reference session")
            continue
        seen.update(item[0] for item in sessions)
        refresh = False
        for date, count, first, last in sessions[-1:]:
            if date not in _daily_volumes:
                print(f"Reconciling latest NSE volume file for {date}...", flush=True)
                _daily_volumes[date] = load_daily_volumes(date)
                if first == 915 and last < 1529 and symbol in _daily_volumes[date]:
                    refresh = True
        if refresh:
            rechecked, _ = nse_fetch_minutes(symbol, shift)
            if rechecked is not None:
                sessions = [item for item in day_structure(rechecked) if session_is_complete(item[0])]
                seen.update(item[0] for item in sessions)
        for date, count, first, last in sessions[-1:]:
            if count >= 300 and first == 915 and last == 1529:
                verified.setdefault(date, (symbol, count))
            else:
                problems.append(f"{symbol}: {date} has {count} usable candles from "
                                f"{hm_text(first)} to {hm_text(last)}")

    calendar = sorted(seen)
    required = calendar[-1:]
    if len(required) == 1 and required[0] in verified:
        day = required[0]
        evidence = ", ".join(f"{date} on {verified[date][0]} ({verified[date][1]} bars)"
                             for date in required)
        _nse_calibration.update(
            ok=True, verified_day=day, days=calendar,
            detail=f"NSE clock verified from 09:15 to 15:29 for {evidence}. "
                   f"Manual shift {shift:+d} min."
        )
        required = [day]


        pending_dates = [date for date in (calendar if SEARCH_HISTORY else required)
                         if date not in _daily_volumes]
        if pending_dates:
            print(f"Loading NSE daily volume reconciliation for {len(pending_dates)} more sessions "
                  f"({ARCHIVE_WORKERS} archive workers)...", flush=True)
            with ThreadPoolExecutor(max_workers=ARCHIVE_WORKERS) as pool:
                jobs = {pool.submit(load_daily_volumes, date): date for date in pending_dates}
                for completed, job in enumerate(as_completed(jobs), 1):
                    date = jobs[job]
                    _daily_volumes[date] = job.result()
                    print(f"Archive {completed}/{len(jobs)}: {date}, "
                          f"{len(_daily_volumes[date])} EQ totals", flush=True)
        for date in required:
            print(f"Loading dated NSE equity identity file for {date}...", flush=True)
            _session_masters[date] = load_session_master(date)
            count_eq = len(_daily_volumes[date])
            print(f"NSE daily volume reconciliation: {count_eq} EQ totals for {date}."
                  if count_eq else f"NSE daily volume file unavailable for {date}.")
        print("NSE CHECK:", _nse_calibration["detail"])
        return True

    problems.insert(0, "Could not verify latest completed reference session: "
                    + (", ".join(required) or "none"))
    detail = "; ".join(problems)[:600]

    _nse_calibration.update(
        ok=False,
        detail="NSE candle times could not be verified: " + detail,
    )

    print()
    print("NSE CHECK FAILED - the scan will not run.")
    print("  " + detail)
    print("  Run python nse_daily_scanner.py --nse-debug NIFTYBEES to inspect the clock reference.")
    print("  Check the reference dates and timestamps before applying a manual time shift.")

    return False


def nse_wait_if_paused():
    """Block while NSE is cooling down after refusals (every worker waits)."""

    while True:
        with _nse_lock:
            remaining = _nse_state["pause_until"] - time.time()
            blocked = _nse_state["blocked"]

        if blocked or remaining <= 0:
            return

        time.sleep(min(remaining, 5.0))


def nse_record(outcome):
    """Rate-limit handling. outcome: "ok"; "soft" (NSE answered but had no data
    for that stock); "hard" (an error, e.g. HTTP 403). NSE_REFUSALS_BEFORE_COOLDOWN
    hard failures in a row pause NSE for a while; repeated pauses with no success
    in between stop the main scan (the retry rounds pick those stocks up
    again). The scan also stops if NSE has served nothing at all after
    NSE_GIVE_UP_AFTER stocks."""

    message = None

    with _nse_lock:
        state = _nse_state
        state["attempts"] += 1

        if outcome == "ok":
            state["successes"] += 1
            state["failures"] = 0
            state["cooldowns"] = 0
            state["cooldown_s"] = NSE_COOLDOWN_SECONDS
            return

        if state["blocked"]:
            return

        if outcome == "hard" and time.time() >= state["pause_until"]:
            state["failures"] += 1

            if state["failures"] >= NSE_REFUSALS_BEFORE_COOLDOWN:
                state["failures"] = 0
                state["cooldowns"] += 1

                if state["cooldowns"] > NSE_MAX_COOLDOWNS:
                    state["blocked"] = True
                    message = (
                        f"NSE kept refusing requests after {NSE_MAX_COOLDOWNS} pauses "
                        f"- pausing the main scan; the remaining stocks are retried later."
                    )
                else:
                    pause = state["cooldown_s"]
                    state["cooldown_s"] = min(pause * 2, NSE_COOLDOWN_MAX)
                    state["pause_until"] = time.time() + pause
                    state["pauses"] += 1
                    state["paused_seconds"] += pause
                    message = (
                        f"NSE refused {NSE_REFUSALS_BEFORE_COOLDOWN} requests in a row "
                        f"(rate limit) - pausing NSE for {pause:.0f}s, then carrying on."
                    )

        if (
            message is None
            and state["successes"] == 0
            and state["attempts"] >= NSE_GIVE_UP_AFTER
        ):
            state["blocked"] = True
            message = (
                f"NSE gave nothing usable for the first {state['attempts']} stocks "
                f"- stopping the main scan."
            )

    if message:
        print()
        print("NOTE:", message)


# =============================================================================
# STRATEGY HELPERS
# =============================================================================

def candle_direction(open_price, close_price):

    if open_price is None or close_price is None:
        return 0

    if close_price > open_price:
        return 1

    if close_price < open_price:
        return -1

    return 0


def entry_session_day(today_str):
    """First weekday on or after the given date (a weekend rolls forward to
    Monday). Exchange holidays are not modelled - there is no holiday
    calendar to check them against."""

    day = pd.Timestamp(today_str)

    while day.weekday() >= 5:
        day += pd.Timedelta(days=1)

    return day.strftime("%Y-%m-%d")


_RUN_CONTEXT = None


def build_run_context(now=None):
    """Decide ONCE per run which session is read and which day is the entry.

    today_complete is True on a weekday once the market has closed and NSE
    has had DATA_READY_BUFFER_MINUTES to publish the final candles. Then
    today's own session is the latest completed one, and the entry day is the
    next trading day. Otherwise today is excluded (not started, in progress, or
    not yet final) and today (or the next weekday) is the entry day.
    Returns a dict: today, today_complete, entry, note."""

    now = now if now is not None else pd.Timestamp.now(tz="Asia/Kolkata")
    today = now.strftime("%Y-%m-%d")
    minutes = now.hour * 60 + now.minute
    weekday = now.weekday() < 5
    ready_at = MARKET_CLOSE_MINUTES + DATA_READY_BUFFER_MINUTES

    today_complete = weekday and minutes >= ready_at

    if today_complete:
        tomorrow = (now + pd.Timedelta(days=1)).strftime("%Y-%m-%d")
        entry = entry_session_day(tomorrow)
        note = (
            f"The market has closed, so today's session ({fmt_day(today)}) is "
            f"used as the latest completed session. Entry is the next trading "
            f"day, {fmt_day(entry)}."
        )
    else:
        entry = entry_session_day(today)
        note = None

        if weekday and MARKET_OPEN_MINUTES <= minutes < MARKET_CLOSE_MINUTES:
            note = (
                "The market is open, so today's session is not complete yet. "
                "The last completed session is used, and today's 09:15 entry "
                "price has already passed."
            )
        elif weekday and MARKET_CLOSE_MINUTES <= minutes < ready_at:
            note = (
                "The market has just closed and the closing candles are not "
                "final yet, so the previous session is used. Run again after "
                f"{hm_text((ready_at // 60) * 100 + ready_at % 60)} to use today's session."
            )

    return {
        "today": today,
        "today_complete": today_complete,
        "entry": entry,
        "note": note,
    }


def get_run_context():
    """The run context, built once and shared by every worker thread so that
    all symbols read the same session even if the scan crosses the cutoff."""

    global _RUN_CONTEXT

    if _RUN_CONTEXT is None:
        _RUN_CONTEXT = build_run_context()

    return _RUN_CONTEXT


def slot_label(key):
    """'3m_1524' -> '3m 15:24' (used in missing notes)."""

    tf, hm = key.split("_")

    return f"{tf} {hm_text(int(hm))}"


def window_minutes(start_hm, minutes):
    """Start times of the 1-minute candles inside the candle that starts at
    start_hm, e.g. (1524, 3) -> [1524, 1525, 1526]."""

    start = (start_hm // 100) * 60 + start_hm % 100

    return [((start + k) // 60) * 100 + (start + k) % 60 for k in range(minutes)]


# Each timeframe has its own span. A minute that belongs to several windows
# is downloaded or repaired once and included once in each applicable bar.
WINDOWS = {f"{tf}_{hm:04d}": tuple(window_minutes(hm, int(tf[:-1]))) for tf, hm in SLOTS}
REQUIRED_MINUTES = frozenset(hm for span in WINDOWS.values() for hm in span)
SESSION_WINDOWS = {
    session: {key: span for key, span in WINDOWS.items() if key.split("_")[0] in frames}
    for session, frames in SESSION_TIMEFRAMES.items()
}
SESSION_REQUIRED_MINUTES = {
    session: frozenset(hm for span in windows.values() for hm in span)
    for session, windows in SESSION_WINDOWS.items()
}


def pair_keys(tf):
    earlier, later = CLOSING_PAIRS[tf]
    return f"{tf}_{earlier:04d}", f"{tf}_{later:04d}"


def bar_trend(bar):
    return candle_direction(bar["open"], bar["close"]) if bar else 0


def matches_colour(reference, *bars):
    """None denotes missing evidence. Flat candles never align."""
    if not reference or not all(bars):
        return None
    target = bar_trend(reference)
    return target != 0 and all(bar_trend(bar) == target for bar in bars)


RULES_BY_MODE = {
    "high_frequency": ("3m_bear", "3m_volume", "5m_bear", "5m_volume", "reverse_1m", "30m_bear"),
    "balanced": ("3m_bear", "3m_volume", "5m_bear", "5m_volume", "reverse_1m", "30m_bear", "15m_bear", "15m_volume"),
    "higher_accuracy": ("3m_bear", "3m_volume", "5m_bear", "5m_volume", "reverse_1m", "15m_bear", "15m_volume", "14_45_bear"),
    "baseline": ("1m_volume", "3m_volume", "5m_volume", "15m_volume", "alignment"),
}
RULE_LABELS = {
    "1m_volume": "1m 15:28 volume > 15:29",
    "3m_volume": "3m 15:24 volume > 15:27",
    "5m_volume": "5m 15:20 volume > 15:25",
    "15m_volume": "15m 15:00 volume > 15:15",
    "reverse_1m": "1m 15:29 volume > 15:28",
    "3m_bear": "3m 15:24 bearish",
    "5m_bear": "5m 15:20 bearish",
    "15m_bear": "15m 15:00 bearish",
    "30m_bear": "Net 15:00–15:30 bearish",
    "14_45_bear": "15m 14:45 bearish",
    "alignment": "All four second-last candles share one non-flat trend",
}
MODE_CANDLE_KEYS = {
    "high_frequency": ("1m_1528","1m_1529","3m_1524","3m_1527","5m_1520","5m_1525","30m_1500"),
    "balanced": ("1m_1528","1m_1529","3m_1524","3m_1527","5m_1520","5m_1525","15m_1500","15m_1515","30m_1500"),
    "higher_accuracy": ("1m_1528","1m_1529","3m_1524","3m_1527","5m_1520","5m_1525","15m_1500","15m_1515","15m_1445"),
    "baseline": tuple(f"{tf}_{hm:04d}" for tf, pair in CLOSING_PAIRS.items() for hm in pair),
}
def check_labels(mode=None):
    keys=RULES_BY_MODE[mode] if mode is not None else RULE_LABELS
    for key in keys:
        yield key, RULE_LABELS[key]


def mode_status(r, mode):
    return r.get("group_statuses", {}).get(mode, r.get("status"))


def trade_direction(bar):
    # Flat cannot pass the common alignment gate.
    return {1: "LONG", -1: "SHORT"}.get(bar_trend(bar), "NO DIRECTION")


def evaluate_rows(rows):
    """Apply the same latest verified session to every symbol."""
    if rows is None or rows.empty:
        return {"status": "NO_DATA"}
    day = _nse_calibration.get("verified_day")
    if not day:
        return {"status": "ERROR", "error": "Latest completed NSE session has not been verified"}
    return evaluate_session(rows, day, get_run_context()["entry"])


def minute_tapes(rows):
    """One pass over the last 45 minutes per date; full-day rows stay available for exits."""
    view=plain_rows(rows)
    selected=view.loc[view["hm"].isin(REQUIRED_MINUTES)]
    tapes={}
    for row in selected.itertuples(index=False):
        tapes.setdefault(row.date,{})[int(row.hm)]=row
    return tapes


def read_session_candles(rows, day, day_rows=None, *, session="Latest", tape=None):
    """Build only the closing bars required for this session role."""
    if tape is None:
        tape_view=plain_rows(rows) if day_rows is None else plain_rows(day_rows)
        selected=tape_view.loc[tape_view["date"].eq(day)&tape_view["hm"].isin(SESSION_REQUIRED_MINUTES[session])]
        tape={int(row.hm):row for row in selected.itertuples(index=False)}
    observed=rows.attrs.get("observed",{}).get(day,set())
    zeros=rows.attrs.get("zero_minutes",{}).get(day,set())
    ledger=rows.attrs.get("volume_ledger",{}).get(day)
    reconciled=ledger is not None and ledger[0]==ledger[1]
    # Restrict set operations to the small candle spans, not hundreds of irrelevant minutes.
    candles={}
    for key,span in SESSION_WINDOWS[session].items():
        trades=[tape[hm] for hm in span if hm in tape]
        rejected=any(hm in observed and hm not in tape and hm not in zeros for hm in span)
        if (not trades or rejected or
                (not reconciled and any(hm not in tape and hm not in zeros for hm in span))):
            candles[key]=None
            continue
        candles[key]={
            "open":float(trades[0].open),"close":float(trades[-1].close),
            "volume":int(round(sum(t.volume for t in trades))),
            "est":any(bool(getattr(t,"est",False)) for t in trades),
        }
    return candles


def evaluate_session(rows, previous_day, entry, *, day_rows=None, tapes=None):
    """Same exact bars and data safeguards as the original, independently gated."""
    tape=tapes.get(previous_day,{}) if tapes is not None else None
    if tape is None:
        view=plain_rows(rows) if day_rows is None else plain_rows(day_rows)
        selected=view.loc[view["date"].eq(previous_day)&view["hm"].isin(REQUIRED_MINUTES)]
        tape={int(row.hm):row for row in selected.itertuples(index=False)}
    candles=read_session_candles(rows,previous_day,session="Latest",tape=tape)
    observed=rows.attrs.get("observed",{}).get(previous_day,set())
    zeros=rows.attrs.get("zero_minutes",{}).get(previous_day,set())
    ledger=rows.attrs.get("volume_ledger",{}).get(previous_day)
    reconciled=ledger is not None and ledger[0]==ledger[1]
    native=set(tape)
    checks={}
    def no_print(key):
        span=set(WINDOWS[key])
        known_zero=(set(zeros)-native) | (span-set(observed)-native if reconciled else set())
        return span<=known_zero
    def compare(a,b):
        first,final=candles[a],candles[b]
        if first is not None and final is not None: return first["volume"]>final["volume"]
        if (first is None and no_print(a)) or (final is None and no_print(b)): return False
        return None
    def bear(key):
        bar=candles[key]
        return bar_trend(bar)==-1 if bar else False if no_print(key) else None
    for tf in CLOSING_PAIRS:
        a,b=pair_keys(tf)
        checks[tf+"_volume"]=compare(a,b)
        if tf!="1m": checks[tf+"_bear"]=bear(a)
    checks["reverse_1m"]=compare("1m_1529","1m_1528")
    checks["30m_bear"]=bear("30m_1500")
    checks["14_45_bear"]=bear("15m_1445")
    seconds=[candles[pair_keys(tf)[0]] for tf in CLOSING_PAIRS]
    present=[bar_trend(b) for b in seconds if b is not None]
    checks["alignment"]=False if 0 in present or len(set(present))>1 else None if len(present)!=4 else True
    group_statuses={}
    for mode,keys in RULES_BY_MODE.items():
        values=[checks[k] for k in keys]
        group_statuses[mode]="FAIL" if False in values else "INCOMPLETE" if None in values else "PASS"
    directions={m:("SHORT" if m!="baseline" else trade_direction(seconds[0]))
                for m,status in group_statuses.items() if status=="PASS"}
    group_estimated={m:any(candles[k] and candles[k]["est"] for k in keys)
                     for m,keys in MODE_CANDLE_KEYS.items()}
    status="PASS" if directions else "INCOMPLETE" if "INCOMPLETE" in group_statuses.values() else "FAIL"
    missing=[slot_label(k) for k,bar in candles.items() if not bar]
    estimated=[slot_label(k) for k,bar in candles.items() if bar and bar["est"]]
    return {
        "status":status,"group_statuses":group_statuses,"group_directions":directions,
        "group_estimated":group_estimated,"date":previous_day,"previous_day":previous_day,
        "entry_day":entry,"direction":next(iter(directions.values()),None),
        "checks":checks,"missing":missing,"latest_missing":missing,
        "candles":candles,"estimated":estimated,"vol_estimated":bool(estimated),
    }


# =============================================================================
# HISTORICAL SIGNALS AND TRADE REPLAY
# =============================================================================

def session_is_complete(day):
    """True once a trading day is finished and its candles are final."""

    ctx = get_run_context()

    return day < ctx["today"] or (day == ctx["today"] and ctx["today_complete"])


def market_calendar(rows):
    """Use shared exchange sessions so a stock's absence cannot change the next entry date."""
    days = _nse_calibration.get("days") or []
    return sorted({day for day in days if session_is_complete(day)})


def trade_outcome(groups, calendar, day, direction, exit_time=EXIT_TIME_LABEL):
    """Replay the trade for a signal on `day`: entry = the 09:15 open of the next
    trading day, exit = the price at EXIT_TIME_LABEL (EXIT_PRICE). Returns a dict:
    state (WIN / LOSS / FLAT / PENDING / NO_DATA), entry_day, entry and exit
    times and prices, move_pct (the stock's change), trade_pct (the change in the
    signal's direction), best_pct / worst_pct (the best and worst point reached on
    the way, in the signal's direction) and a note."""

    result = {"state": "PENDING", "entry_day": None, "note": ""}
    later = [d for d in calendar if d > day]

    if not later:
        result["note"] = "entry day is not in the data yet"
        return result

    entry_day = later[0]
    result["entry_day"] = entry_day

    if direction not in ("LONG", "SHORT"):
        result.update(state="NO_DIRECTION", note="No directional trade")
        return result

    if not session_is_complete(entry_day):
        result["note"] = "entry session is not finished yet"
        return result

    session = groups.get(entry_day)

    if session is None or session.empty:
        result.update(state="NO_DATA", note="no candles on the entry day")
        return result

    session = plain_rows(session).sort_values("hm")
    entry_hm = 915
    exit_hm = int(exit_time.replace(":", ""))
    opens = session.set_index("hm")["open"]
    if entry_hm not in opens.index or exit_hm not in opens.index:
        result.update(state="NO_DATA", note=f"Missing exact 09:15 entry or {exit_time} exit open")
        return result
    entry_price = float(opens.loc[entry_hm])
    exit_price = float(opens.loc[exit_hm])
    last_hm = exit_hm - 1
    path = session[(session["hm"] >= entry_hm) & (session["hm"] <= last_hm)]

    side = 1 if direction == "LONG" else -1
    move_pct = (exit_price / entry_price - 1.0) * 100.0
    trade_pct = round(move_pct * side - ROUND_TRIP_COST_PCT, 10)

    if path.empty:
        best_pct = worst_pct = move_pct * side
    elif side == 1:
        best_pct = (float(path["high"].max()) / entry_price - 1.0) * 100.0
        worst_pct = (float(path["low"].min()) / entry_price - 1.0) * 100.0
    else:
        best_pct = (1.0 - float(path["low"].min()) / entry_price) * 100.0
        worst_pct = (1.0 - float(path["high"].max()) / entry_price) * 100.0

    gross_pct = move_pct * side
    best_pct, worst_pct = max(best_pct, gross_pct), min(worst_pct, gross_pct)
    rounded = trade_pct

    result.update(
        state="WIN" if rounded > 0 else "LOSS" if rounded < 0 else "FLAT",
        entry_hm=entry_hm, entry_price=entry_price,
        exit_hm=exit_hm, exit_price=exit_price,
        move_pct=move_pct, trade_pct=trade_pct,
        best_pct=best_pct, worst_pct=worst_pct,
        note="",
    )

    return result


def find_historical_signals(rows, coverage=None):
    """Every historical signal in the rolling window, all four groups independently."""
    calendar=market_calendar(rows)
    if len(calendar)<2: return []
    view=plain_rows(rows)
    tapes=minute_tapes(rows)
    found=[]
    for day,entry_day in zip(calendar[:-1],calendar[1:]):
        result=evaluate_session(rows,day,entry_day,tapes=tapes)
        for mode in STRATEGIES:
            status=mode_status(result,mode)
            if coverage is not None: coverage[(mode,status)]+=1
        if not result["group_directions"]: continue
        groups={entry_day:view.loc[view["date"].eq(entry_day)]}
        outcomes={}
        for mode,direction in result["group_directions"].items():
            if direction not in outcomes:
                outcomes[direction]=trade_outcome(groups,calendar,day,direction,EXIT_TIME_LABEL)
            outcome=outcomes[direction]
            found.append({"strategy":mode,"exit_outcomes":{EXIT_TIME_LABEL:outcome},
                "signal_day":day,"entry_day":entry_day,"direction":direction,
                "vol_estimated":bool(result["group_estimated"][mode]),"outcome":outcome})
    return found


def history_signals(results, mode=None):
    """Every past signal found, newest first: [{symbol, signal_day, ...}]."""

    items = [
        {"symbol": r["symbol"], **h}
        for r in results for h in (r.get("history") or []) if mode is None or h["strategy"] == mode
    ]

    items.sort(key=lambda x: (x["signal_day"], x["symbol"]), reverse=True)

    return items


def backtest_stats(items):
    """Summary of the replayed past signals that have a finished outcome, or
    None when there are none."""

    done = [x for x in items if x["outcome"]["state"] in ("WIN", "LOSS", "FLAT")]

    if not done:
        return None

    def group(subset):
        returns = [x["outcome"]["trade_pct"] for x in subset]
        wins = [r for r in returns if r > 0]
        losses = [r for r in returns if r < 0]

        return {
            "n": len(subset),
            "wins": len(wins),
            "losses": len(losses),
            "flats": len(subset) - len(wins) - len(losses),
            "win_rate": 100.0 * len(wins) / len(subset) if subset else 0.0,
            "avg": sum(returns) / len(returns) if returns else 0.0,
            "median": statistics.median(returns) if returns else 0.0,
            "total": sum(returns),
            "avg_win": sum(wins) / len(wins) if wins else 0.0,
            "avg_loss": sum(losses) / len(losses) if losses else 0.0,
            "profit_factor": (sum(wins) / -sum(losses)) if losses else None,
        }

    stats = group(done)
    best = max(done, key=lambda x: x["outcome"]["trade_pct"])
    worst = min(done, key=lambda x: x["outcome"]["trade_pct"])

    stats.update(
        best=(best["symbol"], best["outcome"]["trade_pct"]),
        worst=(worst["symbol"], worst["outcome"]["trade_pct"]),
        avg_drawdown=sum(x["outcome"]["worst_pct"] for x in done) / len(done),
        long=group([x for x in done if x["direction"] == "LONG"]),
        short=group([x for x in done if x["direction"] == "SHORT"]),
        pending=sum(1 for x in items if x["outcome"]["state"] == "PENDING"),
        no_data=sum(1 for x in items if x["outcome"]["state"] == "NO_DATA"),
    )

    return stats


def pct_text(value):
    return "-" if value is None else f"{value:+.2f}%"


def exit_comparison(items):
    """Display all four win rates on the identical set of fully priced trades."""
    paired = [item["exit_outcomes"] for item in items if item.get("exit_outcomes")
              and all(item["exit_outcomes"][t]["state"] in ("WIN", "LOSS", "FLAT") for t in EXIT_TIMES)]
    lines = [f"Exact-open exit comparison: {len(paired)} of {len(items)} signals have all four exits."]
    if not paired:
        lines.append("No common fully priced trades; four-exit win rates unavailable.")
    if paired:
        for label in EXIT_TIMES:
            returns = [x[label]["trade_pct"] for x in paired]
            wins = sum(r > 0 for r in returns)
            lines.append(f"{label}: {wins}/{len(returns)} wins ({100*wins/len(returns):.2f}%), "
                         f"mean net {statistics.mean(returns):+.3f}%; median absolute movement "
                         f"{statistics.median(abs(x[label]['move_pct']) for x in paired):.3f}%; "
                         f"{100*sum(abs(x[label]['move_pct'])>=0.5 for x in paired)/len(paired):.1f}% moved ≥0.5% either way")
    return lines


def history_console(items):
    """Plain-text version of the past signals and the backtest summary."""

    if not items:
        return "  No past signals were found."

    lines = []

    for x in items:
        o = x["outcome"]

        if o["state"] in ("WIN", "LOSS", "FLAT"):
            detail = (
                f"entry {o['entry_day']} {hm_text(o['entry_hm'])} @ {o['entry_price']:.2f}, "
                f"exit {hm_text(o['exit_hm'])} @ {o['exit_price']:.2f}: stock {pct_text(o['move_pct'])}, "
                f"trade {pct_text(o['trade_pct'])}  [{o['state']}]"
            )
        else:
            detail = f"[{o['state']}] {o['note']}"

        lines.append(
            f"  {x['symbol']:<14}{x['direction']:<6}signal {x['signal_day']}   {detail}"
        )

    lines.extend(["", *exit_comparison(items)])
    stats = backtest_stats(items)

    if stats:
        factor = f"{stats['profit_factor']:.2f}" if stats["profit_factor"] is not None else "n/a"
        lines += [
            "",
            f"  BACKTEST over {stats['n']} past signals: {stats['wins']} wins / {stats['losses']} losses / "
            f"{stats['flats']} flat, win rate {stats['win_rate']:.1f}%",
            f"  average trade {pct_text(stats['avg'])}, median {pct_text(stats['median'])}, "
            f"total {pct_text(stats['total'])}, profit factor {factor}",
            f"  average win {pct_text(stats['avg_win'])}, average loss {pct_text(stats['avg_loss'])}, "
            f"average worst point on the way {pct_text(stats['avg_drawdown'])}",
            f"  best {stats['best'][0]} {pct_text(stats['best'][1])}, worst {stats['worst'][0]} {pct_text(stats['worst'][1])}",
        ]

        for name in ("long", "short"):
            g = stats[name]

            if g["n"]:
                lines.append(
                    f"  {name.upper():<5}: {g['n']} trades, win rate {g['win_rate']:.1f}%, "
                    f"average {pct_text(g['avg'])}"
                )

    return "\n".join(lines)


def write_history_csv(items):
    """Save the past signals to HISTORY_CSV_FILE (nothing is written when there
    are none)."""

    columns = [
        "symbol", "direction", "signal_day", "entry_day", "entry_time", "entry_price",
        "exit_time", "exit_price", "stock_move_pct", "trade_return_pct",
        "max_gain_pct", "max_drawdown_pct", "result", "volume_estimated", "note",
        *["net_pct_" + label.replace(":", "") for label in EXIT_TIMES], "strategy",
    ]

    try:
        with open(HISTORY_CSV_FILE, "w", newline="", encoding="utf-8") as file:
            writer = csv.writer(file)
            writer.writerow(columns)

            for x in items:
                o = x["outcome"]
                finished = o["state"] in ("WIN", "LOSS", "FLAT")

                writer.writerow([
                    x["symbol"], x["direction"], x["signal_day"], o.get("entry_day") or "",
                    hm_text(o["entry_hm"]) if finished else "",
                    f"{o['entry_price']:.2f}" if finished else "",
                    hm_text(o["exit_hm"]) if finished else "",
                    f"{o['exit_price']:.2f}" if finished else "",
                    f"{o['move_pct']:.3f}" if finished else "",
                    f"{o['trade_pct']:.3f}" if finished else "",
                    f"{o['best_pct']:.3f}" if finished else "",
                    f"{o['worst_pct']:.3f}" if finished else "",
                    o["state"], "yes" if x.get("vol_estimated") else "", o.get("note", ""),
                    *[x["exit_outcomes"][label].get("trade_pct", "") for label in EXIT_TIMES],
                    x["strategy"],
                ])
    except OSError as e:
        print(f"Could not write {HISTORY_CSV_FILE}: {e}")


# =============================================================================
# SCAN ONE SYMBOL
# =============================================================================

def recover_half_minutes(symbol, rows, day, capacity, *, session="Latest"):
    """Recover missing native minutes using a dated, reconciled NSE 30-second tape."""
    midnight = int(pd.Timestamp(day, tz="UTC").timestamp())
    data = chart_bars(symbol, 30, midnight, midnight + 86399)
    half = pd.DataFrame(data)
    cols = ["open", "high", "low", "close", "volume"]
    if not {"time", *cols}.issubset(half):
        return [], "NSE half-minute fields unavailable"
    raw_time = pd.to_numeric(half["time"], errors="coerce")
    unit = "ms" if raw_time.abs().median() > 1e11 else "s"
    times = pd.to_datetime(raw_time, unit=unit, utc=True, errors="coerce")
    if times.isna().any():
        return [], "Invalid NSE half-minute timestamps"
    half = half[cols].apply(pd.to_numeric, errors="coerce").set_axis(times)
    half = half.loc[half.index.strftime("%Y-%m-%d") == day].sort_index()
    if half.empty or half.index.has_duplicates or not (
            half.index.second.isin([0, 30]).all() and (half.index.second == 30).any()
            and (half.index.microsecond == 0).all() and (half.index.nanosecond == 0).all()):
        return [], "Half-minute timestamps are missing, duplicated or off-grid"
    qty = half["volume"]
    prices = half[cols[:4]]
    sane = (prices.gt(0).all(axis=1) & prices.max(axis=1).le(half["high"])
            & prices.min(axis=1).ge(half["low"]))
    numeric = half.apply(lambda col: col.map(math.isfinite)).all().all()
    if (not numeric or not sane.all() or qty.lt(0).any() or qty.mod(1).ne(0).any()
            or int(qty.sum()) != official_quantity(symbol, day)):
        return [], "Half-minute tape does not reconcile to the NSE daily quantity"
    if ((qty == 0) & prices.nunique(axis=1).gt(1)).any():
        return [], "A zero-volume half-minute contains conflicting prices"
    half.index += pd.Timedelta(minutes=NSE_TIME_SHIFT_MINUTES)
    half = half.between_time("09:15", "15:29:59")
    size = half.groupby(half.index.floor("min")).size()
    trades = half[half.volume > 0]
    bars = trades.groupby(trades.index.floor("min")).agg(
        {"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"})
    bars.index = bars.index.hour * 100 + bars.index.minute
    tape_view = plain_rows(rows)
    native = tape_view.loc[tape_view["date"].eq(day)].set_index("hm")
    reference = native[~native["est"]] if "est" in native else native
    overlap = bars.index.intersection(reference.index)
    if len(overlap) < 3 or len(overlap) != len(reference) or not bars.loc[overlap, cols].round(2).eq(
            reference.loc[overlap, cols].round(2)).all().all():
        return [], "Half-minute tape could not be verified against the native minute bars"
    # An explicit native zero can be repaired only if the half-minute tape accounts
    # for the official daily deficit. Never replace a positive print or corrupt row.
    observed = rows.attrs.get("observed", {}).get(day, set())
    zeros = rows.attrs.get("zero_minutes", {}).get(day, set())
    both = size.index[size == 2]
    both_hm = {t.hour * 100 + t.minute for t in both}
    eligible = sorted((SESSION_REQUIRED_MINUTES[session] & both_hm & set(bars.index)) - (observed - zeros))
    fills = bars.loc[eligible].reset_index(drop=True)
    if fills.empty:
        return [], "NSE returned no verifiable missing minute with trades"
    if fills.volume.sum() > capacity:
        return [], "Recovered volume exceeds the unaccounted NSE daily quantity"
    fills = fills.assign(date=day, hm=eligible, est=False)
    return fills.to_dict("records"), ""


def resolve_missing(symbol, rows, result, *, return_rows=False):
    """Attempt verified 30-second recovery only for undecided evidence."""
    notes, recovered = [], []
    for session, date_key, field in SESSION_FIELDS:
        day = result[date_key]
        if not day or all(result[field].values()) or not any(mode_status(result,m) == "INCOMPLETE" for m in STRATEGIES):
            continue
        ledger = rows.attrs.get("volume_ledger", {}).get(day)
        if ledger is None or ledger[0] >= ledger[1]:
            continue
        try:
            filled, note = recover_half_minutes(symbol, rows, day, ledger[1]-ledger[0], session=session)
        except (requests.RequestException, RuntimeError, NseNoData, ValueError, OverflowError) as exc:
            filled, note = [], f"NSE half-minute check unavailable: {str(exc)[:140]}"
        if note:
            notes.append(f"{day}: {note}")
        if not filled:
            continue
        augmented = pd.concat([plain_rows(rows), pd.DataFrame(filled)], ignore_index=True)
        augmented.attrs.update(rows.attrs)
        updated = dict(rows.attrs["volume_ledger"])
        updated[day] = (ledger[0] + sum(int(bar["volume"]) for bar in filled), ledger[1])
        augmented.attrs["volume_ledger"] = updated
        rows = augmented
        result = evaluate_session(rows, result["previous_day"], result["entry_day"])
        recovered.extend(f"{day} {hm_text(bar['hm'])}" for bar in filled)
    if recovered:
        result["recovered_minutes"] = recovered
        notes.append("Recovered from NSE 30-second bars: " + ", ".join(recovered))
    if any(mode_status(result,m) == "INCOMPLETE" for m in STRATEGIES):
        notes.append("Unresolved evidence; affected strategy cannot qualify.")
    result["coverage_note"] = " ".join(notes)
    return (result, rows) if return_rows else result


def scan_one_symbol(symbol):

    # Small random delay so the workers do not hit NSE in one burst.
    time.sleep(random.uniform(0.05, 0.25))

    try:
        nse_wait_if_paused()

        if _nse_state["blocked"]:
            return {
                "symbol": symbol,
                "status": "ERROR",
                "data_status": "ERROR",
                "error": "NSE paused for this run after repeated refusals (retried later)",
                "source": "NSE",
            }

        # Use the same latest completed exchange session for every EQ symbol.
        rows, info = nse_fetch_minutes(symbol, _nse_calibration["shift"])

        if rows is None:
            nse_record("soft" if is_no_data(info) else "hard")

            if is_no_data(info):
                return {
                    "symbol": symbol,
                    "status": "NO_DATA",
                    "data_status": "NO_DATA",
                    "source": "NSE",
                    "coverage_note": info,
                }

            return {
                "symbol": symbol,
                "status": "ERROR",
                "data_status": "ERROR",
                "error": info,
                "source": "NSE",
            }

        nse_record("ok")

        result = evaluate_rows(rows)
        if result.get("missing"):
            result, rows = resolve_missing(symbol, rows, result, return_rows=True)
        result["symbol"] = symbol
        result.setdefault("data_status", info)
        result["source"] = "NSE"

        # Past signals: a problem here must never lose today's result.
        if SEARCH_HISTORY:
            try:
                result["history_coverage"] = Counter()
                result["history"] = find_historical_signals(rows, result["history_coverage"])
            except Exception as e:
                result["history"] = []
                result["history_coverage"] = Counter()
                result["history_error"] = f"{type(e).__name__}: {e}"[:160]
            try:
                result["forward_updates"] = replay_frozen_symbol(symbol, rows)
            except Exception as e:
                result["forward_replay_error"] = f"{type(e).__name__}: {e}"[:160]

        return result

    except Exception as e:
        return {
            "symbol": symbol,
            "status": "ERROR",
            "data_status": "ERROR",
            "error": f"{type(e).__name__}: {e}"[:240],
            "source": "NSE",
        }


# =============================================================================
# PARALLEL SCAN
# =============================================================================

def scan_all_symbols(symbols):
    total=len(symbols)
    results=[]
    start=time.monotonic()
    completed=0
    counts=Counter()
    last_log=start
    print(f"Scanning {total} symbols with {MAX_WORKERS} workers; "
          f"history {'ON' if SEARCH_HISTORY else 'OFF'}; NSE spacing {NSE_MIN_INTERVAL}s.",
          flush=True)

    def progress():
        elapsed=time.monotonic()-start
        eta=(elapsed/completed)*(total-completed) if completed else None
        eta_text=f"{eta/60:.1f} min (estimate)" if eta is not None else "calculating"
        with _nse_lock:
            pause=max(0.0,_nse_state["pause_until"]-time.time())
        print(f"Progress: {completed}/{total} | {elapsed/60:.1f} min | ETA {eta_text} | "
              f"matches {counts['PASS']} | past matches {counts['HISTORY_MATCHES']} | errors {counts['ERROR']} | no data {counts['NO_DATA']} | "
              f"unresolved {counts['INCOMPLETE']}" + (f" | cooldown {pause:.0f}s" if pause else ""),
              flush=True)

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures={executor.submit(scan_one_symbol,symbol):symbol for symbol in symbols}
        pending=set(futures)
        while pending:
            done,pending=wait(pending,timeout=PROGRESS_HEARTBEAT_SECONDS,return_when=FIRST_COMPLETED)
            for future in done:
                symbol=futures[future]
                try:
                    result=future.result()
                except Exception as exc:
                    result={"symbol":symbol,"status":"ERROR","error":str(exc)[:240]}
                results.append(result)
                completed+=1
                counts[result.get("status","ERROR")]+=1
                counts["HISTORY_MATCHES"]+=len(result.get("history",[]))
                if result.get("status")=="PASS":
                    print(f"[{completed}/{total}] {symbol:<15} "
                          f"{', '.join(result.get('group_directions',{}))}", flush=True)
                if result.get("status")=="ERROR" and counts["ERROR"]<=3:
                    print(f"Sample error {symbol}: {result.get('error','unknown')}", flush=True)
            if time.monotonic()-last_log>=PROGRESS_HEARTBEAT_SECONDS or completed==total or (done and completed%25==0):
                progress()
                last_log=time.monotonic()
            if done and completed and completed%100<len(done):
                save_nse_token_cache()
    results.sort(key=lambda x:x.get("symbol",""))
    return results,time.monotonic()-start


def retry_failed(results):
    """Retry stocks that errored (rate limits, network trouble), waiting first
    and using fewer workers. No stock may be lost to a technical failure.
    Returns the updated results."""

    by_symbol = {r["symbol"]: r for r in results}

    for round_number in range(1, RETRY_ROUNDS + 1):
        errored = sorted(s_ for s_, r in by_symbol.items() if r.get("status") == "ERROR")

        if not errored:
            break

        if _nse_state["successes"] == 0:
            print()
            print("NSE served nothing in this run, so the errored stocks are not retried.")
            break

        wait = RETRY_WAIT_SECONDS[min(round_number - 1, len(RETRY_WAIT_SECONDS) - 1)]

        print()
        print("=" * 70)
        print(
            f"RETRY {round_number}/{RETRY_ROUNDS}: {len(errored)} stocks errored. "
            f"Waiting {wait}s, then trying again with {RETRY_WORKERS} workers."
        )
        print("=" * 70)

        time.sleep(wait)

        # NSE gets a fresh start after the wait.
        with _nse_lock:
            _nse_state.update(
                failures=0, pause_until=0.0, cooldowns=0,
                cooldown_s=NSE_COOLDOWN_SECONDS, blocked=False,
            )

        recovered = 0

        with ThreadPoolExecutor(max_workers=RETRY_WORKERS) as executor:
            jobs={executor.submit(scan_one_symbol,sym):sym for sym in errored}
            for i,job in enumerate(as_completed(jobs),1):
                sym=jobs[job]
                result=job.result()
                if result.get("status") != "ERROR":
                    recovered += 1
                by_symbol[sym] = result
                if i%25==0 or i==len(jobs):
                    print(f"Retry {round_number}: {i}/{len(jobs)} processed, {recovered} recovered",flush=True)

        print(f"Retry {round_number}: {recovered} stocks recovered.")

    if RECHECK_UNRESOLVED:
        candidates = sorted(sym for sym, r in by_symbol.items()
                            if any(mode_status(r,m) == "INCOMPLETE" for m in STRATEGIES))
        if candidates and not _nse_state["blocked"]:
            print(f"Rechecking {len(candidates)} unresolved candidates once after {RECHECK_DELAY_SECONDS}s.")
            time.sleep(RECHECK_DELAY_SECONDS)
            improved = 0
            with ThreadPoolExecutor(max_workers=RETRY_WORKERS) as executor:
                jobs={executor.submit(scan_one_symbol,sym):sym for sym in candidates}
                for i,job in enumerate(as_completed(jobs),1):
                    sym=jobs[job]
                    new=job.result()
                    if i%25==0 or i==len(jobs):
                        print(f"Unresolved recheck: {i}/{len(jobs)} processed, {improved} improved",flush=True)
                    old = by_symbol[sym]
                    # Do not discard a verified verdict on account of an intermittent bad response.
                    if "checks" not in new:
                        continue
                    settled = ("PASS", "FAIL", "RULED_OUT")
                    old_unknown = sum(mode_status(old, mode) == "INCOMPLETE" for mode in STRATEGIES)
                    new_unknown = sum(mode_status(new, mode) == "INCOMPLETE" for mode in STRATEGIES)
                    if (all(mode_status(old,m) not in settled or mode_status(new,m) == mode_status(old,m) for m in STRATEGIES)
                            and (new_unknown < old_unknown or (new_unknown == old_unknown
                                 and len(new.get("missing", [])) < len(old.get("missing", []))))):
                        by_symbol[sym] = new
                        improved += 1
            print(f"Unresolved-candidate recheck improved evidence for {improved} stocks.")

    return sorted(by_symbol.values(), key=lambda r: r.get("symbol", ""))


# =============================================================================
# POST-SCAN CHECKS
# =============================================================================

def session_warning(results):
    """Warn about broad data-quality problems: many symbols missing one of the
    eight required closing candles. Returns text or None."""

    if not results:
        return None

    complete = sum("checks" in r and not r.get("missing") for r in results)
    share = complete / len(results)

    if share < SESSION_COMPLETE_SHARE:
        return (
            f"Only {share:.0%} of scanned symbols have all eight required closing candles "
            f"(in the latest completed session). "
            f"The data may be unusually incomplete - treat matches with "
            f"extra caution and verify on a chart."
            + (
                " NSE can lag a few minutes after the close; if you just ran "
                "this, try again shortly."
                if get_run_context()["today_complete"] else ""
            )
        )

    return None


# =============================================================================
# HTML HELPERS
# =============================================================================

DASH = "&mdash;"


def esc(value):
    return html.escape(str(value))


def cell(value):
    if value is None or value == "":
        return DASH
    return esc(value)


def trend_name(d):
    return {1: "Up", -1: "Down"}.get(d, "Flat")


def hm_text(hm):
    return f"{hm // 100:02d}:{hm % 100:02d}"


def fmt_day(value):
    """'2026-09-28' -> 'Mon 28 Sep 2026'."""

    if not value:
        return "\u2013"

    try:
        ts = pd.Timestamp(value)
    except Exception:
        return str(value)

    return f"{ts.strftime('%a')} {ts.day} {ts.strftime('%b %Y')}"


def badge(value):

    if value is None:
        return DASH

    if value:
        return '<span class="badge pass">PASS</span>'

    return '<span class="badge fail">FAIL</span>'


STATUS_LABEL = {
    "PASS": "PASS", "FAIL": "FAIL", "RULED_OUT": "NO MATCH (partial data)", "INCOMPLETE": "INCOMPLETE",
    "STALE": "STALE", "NO_DATA": "NO DATA", "ERROR": "ERROR",
}

STATUS_RANK = {
    "PASS": 0, "FAIL": 1, "RULED_OUT": 2, "INCOMPLETE": 2, "STALE": 3, "ERROR": 4, "NO_DATA": 5,
}

CSS = """
body {
    font-family: Arial, sans-serif;
    background: #f5f5f5;
    color: #222;
    margin: 0;
    padding: 25px;
}
.container { max-width: 1500px; margin: auto; }
h1 { margin-bottom: 5px; }
.subtitle { color: #777; line-height: 1.6; }
.warn {
    background: #fff3cd; border: 1px solid #e0c36a; color: #6b5200;
    border-radius: 8px; padding: 12px 16px; margin: 18px 0;
}
.note {
    background: #e8f1fb; border: 1px solid #9bbbe0; color: #1d3f66;
    border-radius: 8px; padding: 12px 16px; margin: 18px 0;
}
.funnel { width: auto; min-width: 460px; }
.funnel td { padding: 6px 12px; }
.funnel .lost { color: #a52222; }
.stats { display: flex; flex-wrap: wrap; gap: 10px; margin: 20px 0; }
.stat {
    background: white; padding: 15px 20px; border-radius: 8px;
    border: 1px solid #ddd;
}
.stat b { font-size: 22px; display: block; }
.match-box {
    background: white; border: 1px solid #ddd; border-radius: 8px;
    padding: 20px; margin-bottom: 20px;
}
.matches { column-width: 300px; column-gap: 28px; }
.match {
    padding: 9px 0; border-bottom: 1px solid #eee;
    break-inside: avoid;
}
.direction {
    display: inline-block; padding: 3px 7px; border-radius: 4px;
    font-size: 11px; font-weight: bold; margin-right: 8px;
}
.long { background: #dff5e5; color: #08752f; }
.short { background: #f8dddd; color: #a52222; }
.neutral { background: #e9ecef; color: #4b5563; }
.date { color: #777; margin-left: 8px; font-size: 12px; }
.tag {
    display: inline-block; margin-left: 8px; padding: 2px 6px; border-radius: 4px;
    font-size: 11px; font-weight: bold;
}
.tag.warn { background: #fff3cd; color: #6b5200; }
.win { color: #08752f; font-weight: bold; }
.loss { color: #a52222; font-weight: bold; }
.flat { color: #777; font-weight: bold; }
.table-wrap { overflow-x: auto; }
table {
    width: 100%; border-collapse: collapse; background: white; font-size: 13px;
}
th {
    background: #ededed; padding: 10px; text-align: left;
    position: sticky; top: 0;
}
td { padding: 9px 10px; border-top: 1px solid #eee; vertical-align: top; }
.symbol { font-weight: bold; }
small { color: #777; font-size: 10px; }
.badge {
    display: inline-block; padding: 2px 6px; border-radius: 4px;
    font-size: 10px; font-weight: bold;
}
.badge.pass { background: #dff5e5; color: #08752f; }
.badge.fail { background: #f8dddd; color: #a52222; }
.pass { color: #08752f; font-weight: bold; }
.fail { color: #999; }
.skip { color: #b07000; }
.none { color: #777; }
.footer { margin-top: 25px; color: #777; font-size: 12px; line-height: 1.7; }
"""


def candle_text(candle, label):
    """'15:24 Up (100.00->101.00) vol 1,234' for the report; numbers only."""

    if candle is None:
        return f"{label} missing"

    direction = candle_direction(candle["open"], candle["close"])

    return (
        f'{label} {trend_name(direction)} '
        f'({candle["open"]:.2f}&rarr;{candle["close"]:.2f}) '
        f'vol {candle["volume"]:,}'
        + (" (est.)" if candle.get("est") else "")
    )


def final_signals(results, mode=None):
    out=[]
    for r in results:
        groups=r.get("group_directions",{})
        if mode is not None and mode not in groups: continue
        if mode is None and not groups: continue
        direction=groups[mode] if mode else next(iter(groups.values()))
        out.append({"symbol":r["symbol"],"direction":direction,"previous_day":r.get("previous_day"),
                    "vol_estimated":bool(r.get("group_estimated",{}).get(mode,r.get("vol_estimated",False)))})
    return sorted(out,key=lambda x:(x["direction"],x["symbol"]))

def historical_frequency(results, mode):
    checked=sum(sum(r.get("history_coverage",{}).get((mode,status),0) for status in ("PASS","FAIL","INCOMPLETE")) for r in results)
    incomplete=sum(r.get("history_coverage",{}).get((mode,"INCOMPLETE"),0) for r in results)
    return [f"All-signal rolling historical replay: {checked} evaluated stock-sessions; {incomplete} unresolved."]

def exit_comparison(items):
    s=backtest_stats(items)
    return [f"15:27: {s['wins']}/{s['n']} wins ({s['win_rate']:.2f}%), avg net {s['avg']:+.3f}%."
            if s else "15:27: no priced exits."]

def source_health(results):
    status=Counter(r.get("status") for r in results)
    return [f"NSE EQ universe {len(results)}; unique confirmed symbols {status['PASS']}; nonmatches {status['FAIL']}; "
            f"unresolved {status['INCOMPLETE']}; no data {status['NO_DATA']}; errors {status['ERROR']}.",
            f"Recovered minute data for {sum(bool(r.get('recovered_minutes')) for r in results)} stocks.",
            _nse_calibration.get("detail","")]

def funnel_console(results):
    return "\n".join(f"  {STRATEGIES[m]}: "+", ".join(f"{key} {n}" for key,n in Counter(mode_status(r,m) for r in results).items()) for m in STRATEGIES)

def metrics(items):
    s=backtest_stats(items)
    if not s: return f"<td>{len(items)}</td><td>0</td><td>—</td><td>—</td><td>—</td><td>—</td>"
    factor=f"{s['profit_factor']:.2f}" if s["profit_factor"] is not None else "—"
    return f"<td>{len(items)}</td><td>{s['n']}</td><td>{s['wins']} / {s['losses']} / {s['flats']}</td><td>{s['win_rate']:.2f}%</td><td>{s['avg']:+.3f}%</td><td>{factor}</td>"

def comparison_table(by_mode):
    return ("<div class='table-wrap'><table><thead><tr><th>Strategy</th><th>Signals</th><th>Priced</th>"
            "<th>W / L / flat</th><th>Win rate</th><th>Avg. net</th><th>Profit factor</th></tr></thead><tbody>"
            +"".join(f"<tr><td>{esc(title)}</td>{metrics(by_mode[m])}</tr>" for m,title in STRATEGIES.items())
            +"</tbody></table></div>")

def detail_table(items):
    trs=[]
    for item in items:
        o=item.get("outcome") or {"state":"PENDING"}
        ret=o.get("trade_pct")
        trs.append(f"<tr><td>{esc(item['symbol'])}</td><td>{esc(item['direction'])}</td><td>{esc(item['signal_day'])}</td>"
                   f"<td>{esc(o.get('entry_day') or item.get('entry_day') or '—')}</td>"
                   f"<td>{cell(o.get('entry_price'))}</td><td>{cell(o.get('exit_price'))}</td>"
                   f"<td>{pct_text(ret)}</td><td>{esc(o.get('state'))}</td>"
                   f"<td>{esc(('Estimated closing volume; ' if item.get('vol_estimated') else '')+str(o.get('note','')))}</td></tr>")
    return ("<div class='table-wrap'><table><thead><tr><th>Stock</th><th>Side</th><th>Signal day</th><th>Entry day</th>"
            "<th>09:15 open</th><th>15:27 open</th><th>Net return</th><th>Result</th><th>Notes</th></tr></thead><tbody>"
            +"".join(trs)+"</tbody></table></div>") if trs else "<p>No recorded signals.</p>"

def generate_html_report(results,elapsed,universe_source,run_note=None):
    signal_day=_nse_calibration.get("verified_day")
    entry=entry_session_day((pd.Timestamp(signal_day)+pd.Timedelta(days=1)).strftime("%Y-%m-%d"))
    groups=[]
    for m,title in STRATEGIES.items():
        members=final_signals(results,m)
        listings="".join(f'<div class="match"><span class="direction {x["direction"].lower()}">{esc(x["direction"])}</span> '
                         f'<b>{esc(x["symbol"])}</b>'+(' · estimated volume' if x["vol_estimated"] else '')+'</div>' for x in members)
        rules=" · ".join(RULE_LABELS[k] for k in RULES_BY_MODE[m])
        status=Counter(mode_status(r,m) for r in results)
        groups.append(f'<section class="match-box"><h2>{esc(title)} · {len(members)} matches</h2><p>{esc(rules)}</p>'
                      f'<p>Unresolved {status["INCOMPLETE"]} · no data {status["NO_DATA"]} · errors {status["ERROR"]}</p>'
                      f'<div class="matches">{listings or "<p>No confirmed matches.</p>"}</div></section>')
    rolling={m:history_signals(results,m) for m in STRATEGIES}
    fresh={m:[x for x in rolling[m] if x["entry_day"]>RESEARCH_CUTOFF] for m in STRATEGIES}
    forward={m:forward_items(m) for m in STRATEGIES}
    dates=forward_dates()
    snapshots=_FORWARD.get("snapshots",{})
    covered=sum(1 for d in dates if any(next_actual_entry(k)==d for k in snapshots))
    fwd_note=(_FORWARD.get("note") or "The first eligible completed scan before the next 09:15 open starts the test.") if SEARCH_HISTORY else "Scan-only: forward logging and replay disabled."
    history=""
    if SEARCH_HISTORY:
        history=(f"<section class='match-box'><h2>20-session frozen forward test · {len(dates)}/{FORWARD_LIMIT} completed sessions</h2>"
                 f"<p>{esc(fwd_note)} {covered} of {len(dates)} completed sessions have saved pre-open snapshots. "
                 "Overlapping strategy signals count separately. Missing or pending exits are excluded from win rates.</p>"
                 +comparison_table(forward)
                 +"".join(f"<details><summary>{esc(title)} — frozen predictions</summary>{detail_table(forward[m])}</details>" for m,title in STRATEGIES.items())
                 +"</section><section class='match-box'><h2>Rolling historical replay — exploratory, not frozen</h2>"
                 f"<p>{esc(HISTORY_NOTE)}</p>"+comparison_table(rolling)
                 +"<h3>Rolling replay after 31 December 2026 (not necessarily pre-recorded)</h3>"+comparison_table(fresh)
                 +"".join(f"<details><summary>{esc(title)} — rolling trades</summary><p>{esc(' '.join(historical_frequency(results,m)))}</p>{detail_table(rolling[m])}</details>" for m,title in STRATEGIES.items())
                 +"</section>")
    audit=[]
    for r in sorted(results,key=lambda x:(x.get("status")!="PASS",x["symbol"])):
        statuses="".join(f"<td>{esc(mode_status(r,m))}</td>" for m in STRATEGIES)
        bars=r.get("candles",{})
        barcells="".join(f"<td>{candle_text(bars.get(key),slot_label(key))}</td>" for key in SLOT_KEYS)
        audit.append(f"<tr><td>{esc(r['symbol'])}</td>{statuses}{barcells}<td>{esc(r.get('coverage_note') or r.get('error') or '')}</td></tr>")
    cols="".join(f"<th>{esc(m)}</th>" for m in STRATEGIES)+"".join(f"<th>{esc(slot_label(key))}</th>" for key in SLOT_KEYS)
    health="<br>".join(esc(x) for x in source_health(results))
    note=esc(run_note or "")
    document=f"""<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>NSE momentum validation</title><style>{CSS}
body{{padding:12px;background:#f1f5f9}}h1{{font-size:24px}}h2{{font-size:18px}}details{{margin:10px 0}}
summary{{cursor:pointer;font-weight:bold;padding:8px}} .table-wrap{{overflow-x:auto}} th{{min-width:96px}}
</style></head><body><main class="container"><h1>NSE momentum validation</h1>
<p>Latest verified completed session: <b>{esc(signal_day)}</b> · Expected next entry {esc(entry)} 09:15 IST (weekday estimate; actual exchange dates used for replay).<br>{esc(universe_source)} · {len(results)} symbols · {elapsed/60:.1f} min.</p>
<p>{note}</p><div class="note">{esc(NSE_FEED_NOTE)}<br>{health}</div>
{history}{''.join(groups)}
<details class="match-box"><summary>Full stock and candle audit</summary><div class="table-wrap"><table><thead><tr><th>Symbol</th>{cols}<th>Notes</th></tr></thead><tbody>{''.join(audit)}</tbody></table></div></details>
<p class="footer">Research and paper-test only. No live orders. Group lists overlap; do not add them as unique trades. Revision {esc(SCANNER_REVISION)}.</p></main></body></html>"""
    with open("index.html","w",encoding="utf-8") as f: f.write(document)

def print_audit(r):
    print(r.get("symbol"),"signal session",r.get("previous_day"),"status",r.get("status"))
    for m,title in STRATEGIES.items():
        print(title,mode_status(r,m),r.get("group_directions",{}).get(m,""))
        for key,label in check_labels(m): print(" ",label,r.get("checks",{}).get(key))
    for key,bar in (r.get("candles") or {}).items(): print(slot_label(key),bar)
    print("Coverage:",r.get("coverage_note") or r.get("error") or "")


def audit_symbols(symbols):

    if not symbols:
        print("Usage: python nse_daily_scanner.py --check SYMBOL [SYMBOL ...]")
        return

    for symbol in symbols:
        print_audit(scan_one_symbol(symbol.strip().upper()))


# =============================================================================
# NSE DEBUG   (python nse_daily_scanner.py --nse-debug RELIANCE)
# =============================================================================

def nse_debug(symbols):
    """Print NSE's raw replies for one stock, and the shape of each session
    after reading, so a problem can be diagnosed. Paste the output when asking
    for help."""

    symbol = (symbols[0] if symbols else "RELIANCE").strip().upper()
    session = nse_session(refresh=True)
    cookie_header = getattr(_nse_local, "cookie_header", "")
    headers = {"Cookie": cookie_header} if cookie_header else None

    print("=" * 78)
    print(f"NSE DEBUG for {symbol}")
    print("=" * 78)
    print(f"1) hosts: www {NSE_WWW_HOST}, charting {NSE_CHARTING_HOST}")
    print(f"   session cookies collected: {[c.split('=')[0].strip() for c in cookie_header.split(';') if c.strip()]}")

    moved = getattr(_nse_local, "moved", None)

    if moved:
        print(f"   !! the main site answered with a redirect to {moved}: NSE has moved hosts again.")

    try:
        reply = session.get(
            NSE_SEARCH_URL, params={"segment": "", "symbol": symbol},
            headers=headers, timeout=REQUEST_TIMEOUT, allow_redirects=False,
        )
    except Exception as e:
        print(f"2) symbol search failed: {type(e).__name__}: {e}")
        return

    print(f"2) symbol search: HTTP {reply.status_code}, content-type {reply.headers.get('content-type')}")

    if reply.status_code in (301, 302, 303, 307, 308):
        print(f"   -> redirected to {reply.headers.get('Location')}: update NSE_WWW_HOST / NSE_CHARTING_HOST.")
        return

    print("   body:", snippet(reply.text, 400))

    try:
        search = reply.json()
    except ValueError:
        print("   -> not JSON (probably a block page).")
        return

    items = search if isinstance(search, list) else (
        (search.get("data") or []) if isinstance(search, dict) else []
    )
    match = next(
        (i for i in items if isinstance(i, dict)
         and str(i.get("symbol", "")).upper() in {symbol, f"{symbol}-EQ"}),
        None,
    )

    if match is None:
        print("   -> no exact match for the symbol in this reply.")
        return

    print("   -> exact match:", snippet(match, 300))

    now_shifted = int(time.time()) + IST_OFFSET_SECONDS
    params = {
        "chartType": "I",
        "fromDate": ((now_shifted - history_days() * 86400) // 86400) * 86400,
        "symbol": match["symbol"],
        "symbolType": match.get("type") or "Equity",
        "timeInterval": 60,
        "toDate": now_shifted,
        "token": nse_chart_token(str(match["scripcode"])),
    }

    print(f"3) history request: {params}")

    try:
        reply = session.get(
            NSE_HISTORY_URL, params=params, headers=headers,
            timeout=REQUEST_TIMEOUT, allow_redirects=False,
        )
        print(f"   HTTP {reply.status_code}, body {snippet(reply.text, 300)}")
        body = reply.json()
        data, rest = nse_extract_candles(body)
    except Exception as e:
        print(f"   history failed: {type(e).__name__}: {e}")
        return

    print(f"   {len(data)} candles, other fields {snippet(rest, 160)}")

    if data:
        times = []

        for row in data:
            try:
                value = float(row["time"])
                unit = "ms" if abs(value) > 1e11 else "s"
                times.append(pd.to_datetime(value, unit=unit))
            except Exception:
                pass

        if times:
            last_day = max(t.date() for t in times)
            day_times = [t for t in times if t.date() == last_day]
            labels = [t.strftime("%H:%M:%S") for t in day_times]
            print(f"   stamps read as clock time; last day {last_day}: {len(day_times)} candles")
            print(f"   first 6: {labels[:6]}")
            print(f"   last 6 : {labels[-6:]}")

    print("4) session shape after cleaning and volume correction (clock reference: 09:15 to 15:29):")

    shift = _nse_calibration["shift"]

    try:
        raw = nse_raw_minutes(symbol, shift)
        flagged = raw.index[raw["Estimated"] & raw["Volume"].notna()]
        rows = clean_candle_data(raw)

        if rows is None:
            print("   every candle was dropped by cleaning")
            return

        print(f"   manual shift NSE_TIME_SHIFT_MINUTES = {shift:+d}")

        for date, count, first, last in day_structure(rows):
            verdict = "clock shape OK" if (first == 915 and last == 1529 and count >= 300) else "check"
            print(f"   {date}: {count:>3} candles, {hm_text(first)} to {hm_text(last)}  [{verdict}]")

        for stamp in flagged:
            print(f"   day-total row corrected to an estimate: {stamp:%Y-%m-%d %H:%M}")
    except Exception as e:
        print(f"   could not read: {type(e).__name__}: {e}")


# =============================================================================
# PROSPECTIVE VALIDATION: KEEP THE STATE FILE BETWEEN RUNS
# =============================================================================

def load_forward_state():
    """Never silently erase an incompatible or damaged existing log."""
    global _FORWARD,_FORWARD_BY_SYMBOL
    if os.path.exists(FORWARD_STATE_FILE):
        with open(FORWARD_STATE_FILE,encoding="utf-8") as f: state=json.load(f)
        if (state.get("rule_id")!=FORWARD_RULE_ID or not isinstance(state.get("snapshots"),dict)
                or not isinstance(state.get("calendar"),list)):
            raise RuntimeError("Incompatible forward state. Keep the original log and do not reset it silently.")
        _FORWARD=state
    else:
        _FORWARD={"rule_id":FORWARD_RULE_ID,"calendar":[],"snapshots":{},"note":""}
    _FORWARD_BY_SYMBOL={}
    for day,snapshot in _FORWARD["snapshots"].items():
        for item in snapshot["signals"]:
            if item.get("outcome",{}).get("state") in ("WIN","LOSS","FLAT"): continue
            _FORWARD_BY_SYMBOL.setdefault(item["symbol"],[]).append(item)

def save_forward_state():
    temp=FORWARD_STATE_FILE+".tmp"
    with open(temp,"w",encoding="utf-8") as f:
        json.dump(_FORWARD,f,ensure_ascii=False,allow_nan=False,indent=1)
    os.replace(temp,FORWARD_STATE_FILE)

def forward_dates():
    first=min(_FORWARD.get("snapshots",{}),default=None)
    if first is None: return []
    return sorted(d for d in set(_FORWARD.get("calendar",[])) if d>first)[:FORWARD_LIMIT]

def next_actual_entry(day):
    return next((d for d in sorted(set(_FORWARD.get("calendar",[]))) if d>day),None)

def forward_items(mode):
    dates=set(forward_dates())
    completed=len(dates)>=FORWARD_LIMIT
    items=[]
    for day,snapshot in _FORWARD.get("snapshots",{}).items():
        actual=next_actual_entry(day)
        if actual is not None and actual not in dates: continue
        if completed and actual is None: continue
        items.extend(x for x in snapshot["signals"] if x["strategy"]==mode)
    return sorted(items,key=lambda x:(x["signal_day"],x["symbol"]),reverse=True)

def replay_frozen_symbol(symbol, rows):
    """Find the price outcome for recorded trades even if corrected candles no longer qualify."""
    saved=_FORWARD_BY_SYMBOL.get(symbol,[])
    if not saved: return []
    calendar=sorted(set(_FORWARD.get("calendar",[]))|set(market_calendar(rows)))
    view=plain_rows(rows)
    updates=[]
    for item in saved:
        day=item["signal_day"]
        entry=next((d for d in calendar if d>day),None)
        if entry is None: continue
        groups={entry:view.loc[view["date"].eq(entry)]}
        outcome=trade_outcome(groups,calendar,day,item["direction"],EXIT_TIME_LABEL)
        updates.append((day,item["strategy"],outcome))
    return updates

def update_forward_state(results, now=None):
    """Save the first eligible scan before the next open; do not revise frozen membership."""
    now=now if now is not None else pd.Timestamp.now(tz="Asia/Kolkata")
    day=_nse_calibration["verified_day"]
    calendar=sorted(set(_FORWARD.get("calendar",[]))|set(market_calendar(None)))
    _FORWARD["calendar"]=calendar
    snapshots=_FORWARD["snapshots"]
    by_symbol={r["symbol"]:r for r in results}
    updates={(r["symbol"],d,m):o for r in results for d,m,o in r.get("forward_updates",[])}
    for sd,snapshot in snapshots.items():
        actual=next_actual_entry(sd)
        for item in snapshot["signals"]:
            old=item.get("outcome",{})
            if old.get("state") in ("WIN","LOSS","FLAT"): continue
            if actual: item["entry_day"]=actual
            key=(item["symbol"],sd,item["strategy"])
            if key in updates:
                item["outcome"]=updates[key]
            elif actual:
                result=by_symbol.get(item["symbol"],{})
                item["outcome"]={"state":"NO_DATA","entry_day":actual,
                    "note":"Frozen trade could not be priced in this run: "+str(result.get("data_status",result.get("status","symbol absent from current roster")))}
    next_weekday=entry_session_day((pd.Timestamp(day)+pd.Timedelta(days=1)).strftime("%Y-%m-%d"))
    cutoff=pd.Timestamp(next_weekday+" 09:15",tz="Asia/Kolkata")
    # Never backdate a prospective signal. Start only after research is finished.
    if len(forward_dates())>=FORWARD_LIMIT:
        _FORWARD["note"]="20 verified entry sessions completed. Frozen test closed; continue rolling replay separately."
    elif day<RESEARCH_CUTOFF:
        _FORWARD["note"]="Research-period session; not eligible for the forward test."
    elif day in snapshots:
        _FORWARD["note"]="The snapshot for this session is already frozen. Later scans only update price outcomes."
    elif now>=cutoff:
        _FORWARD["note"]="This run completed after the estimated next 09:15 open. No retroactive forward snapshot was added."
    elif not any("checks" in r for r in results):
        _FORWARD["note"]="No evaluable NSE symbols; a forward snapshot was not recorded."
    else:
        signals=[]
        for mode in STRATEGIES:
            for item in final_signals(results,mode):
                signals.append({"symbol":item["symbol"],"strategy":mode,"signal_day":day,
                                "direction":item["direction"],"vol_estimated":item["vol_estimated"],
                                "entry_day":None,"outcome":{"state":"PENDING","entry_day":None,
                                    "note":"Awaiting the next completed exchange session."}})
        snapshots[day]={"recorded_at":now.isoformat(),"signals":signals,
                        "universe":len(results),"evaluated":sum("checks" in r for r in results)}
        _FORWARD["note"]=f"Frozen pre-open snapshot for {day}: {len(signals)} group signals, including overlaps. Saved first snapshot only."
    save_forward_state()

def write_forward_csv():
    # An independent, explicit CSV; prospective results must never be mixed into backtest rows.
    with open("momentum_forward_results.csv","w",newline="",encoding="utf-8") as f:
        writer=csv.writer(f)
        writer.writerow(["strategy","symbol","direction","signal_day","recorded_at_ist","entry_day","entry_price","exit_price","net_pct","result","volume_estimated","note"])
        for mode in STRATEGIES:
            for item in forward_items(mode):
                o=item["outcome"]
                writer.writerow([mode,item["symbol"],item["direction"],item["signal_day"],
                    _FORWARD["snapshots"][item["signal_day"]]["recorded_at"],item.get("entry_day"),
                    o.get("entry_price"),o.get("exit_price"),o.get("trade_pct"),o["state"],
                    item["vol_estimated"],o.get("note","")])

def print_rule_manifest():
    print("Scanner revision:",SCANNER_REVISION,flush=True)
    for mode,title in STRATEGIES.items():
        print(title,flush=True)
        for _,label in check_labels(mode): print(" ",label)
    print("Historical replay:", "ON — all signals at 15:27" if SEARCH_HISTORY else "OFF")
    print("Forward experiment: first 20 exchange sessions following first eligible frozen scan.")
    print(f"Persist {FORWARD_STATE_FILE} between GitHub runs. No trade execution.")

def main():
    global SEARCH_HISTORY
    for stream in (sys.stdout,sys.stderr):
        if hasattr(stream,"reconfigure"):
            stream.reconfigure(line_buffering=True,write_through=True)
    run_started=time.monotonic()
    if "--history" in sys.argv:
        SEARCH_HISTORY=True
        sys.argv.remove("--history")
    if "--scan-only" in sys.argv:
        SEARCH_HISTORY=False
        sys.argv.remove("--scan-only")
    if "--rules" in sys.argv:
        print_rule_manifest()
        return
    if len(sys.argv)>1 and sys.argv[1]=="--nse-debug":
        nse_debug(sys.argv[2:]);return
    print_rule_manifest()
    load_nse_token_cache()
    context=get_run_context()
    if not nse_preflight():
        save_nse_token_cache()
        sys.exit(1)
    if len(sys.argv)>1 and sys.argv[1]=="--check":
        audit_symbols(sys.argv[2:]);save_nse_token_cache();return
    if SEARCH_HISTORY:
        load_forward_state()
    print("Loading the full official NSE EQ roster...",flush=True)
    try:
        universe,source=get_stock_universe()
    except RuntimeError as exc:
        sys.exit(str(exc))
    print("FINAL STOCK UNIVERSE:",len(universe),source)
    results,elapsed=scan_all_symbols(universe)
    results=retry_failed(results)
    save_nse_token_cache()
    if SEARCH_HISTORY:
        update_forward_state(results)
        write_forward_csv()
        write_history_csv(history_signals(results))
        print(_FORWARD["note"],flush=True)
    for mode,title in STRATEGIES.items():
        members=final_signals(results,mode)
        print(title,len(members),", ".join(x["symbol"]+" "+x["direction"] for x in members))
        if SEARCH_HISTORY:
            print("Rolling history",*exit_comparison(history_signals(results,mode)))
            print("Frozen forward",*exit_comparison(forward_items(mode)))
    print("\n".join(source_health(results)))
    print(funnel_console(results))
    generate_html_report(results,time.monotonic()-run_started,source,context["note"])
    print("Saved index.html and, with history enabled, historical_signals.csv, momentum_forward_results.csv and momentum_forward_state.json.")
    print(f"Total wall-clock time: {(time.monotonic()-run_started)/60:.1f} minutes.",flush=True)

if __name__=="__main__":
    main()
