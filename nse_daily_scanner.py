# =============================================================================
# NSE DAILY MOMENTUM SCANNER - 1m / 3m / 15m DUAL STRATEGY (LATEST SESSION ONLY)
#                              (NSE DATA ONLY)
# =============================================================================
#
# Every candle comes from NSE's own charting feed (charting.nseindia.in), the
# feed behind the charts on NSE's website. No other data source is used, not
# even as a fallback or a cross-check: if NSE cannot serve a stock, that stock
# is reported as ERROR / NO DATA, never filled in from somewhere else.
#
# NOTE: NSE publishes no free, documented intraday API. This feed is NSE's own
# data, but the endpoint is undocumented and can change or block you. Truly
# "official" intraday data is a paid product of NSE Data & Analytics.
#
# Universe: every EQ-series symbol in NSE's official equity list for this run.
# Output: index.html (a plain dashboard)
#
# =============================================================================
# STRATEGY (latest completed session only)
# =============================================================================
#
# For the daily scan, the signal session is the most recent completed trading session:
#   * run BEFORE the market opens, or on a weekend -> the last session
#     (e.g. Tuesday morning reads Monday, Monday morning reads Friday);
#   * run AFTER the market has closed (15:30 + DATA_READY_BUFFER_MINUTES) -> TODAY's
#     session is already complete and is used (Monday evening reads Monday, and
#     the signals are for Tuesday);
#   * run WHILE the market is open -> today is still in progress, so the last
#     completed session (yesterday) is used.
# The entry day is the next trading session after the one being read.
#
# Closing pairs (candle start times in IST):
#          Second-last    Last
#   1m        15:28      15:29
#   3m        15:24      15:27
#   15m       15:00      15:15
# Two independent lists, using the SAME six candles of the latest completed session.
# BOTH strategies: second-last volume > last volume in each of 1m, 3m and 15m.
# ALIGNED also requires all six candles to share one non-flat colour.
# VOLUME_ONLY has absolutely no colour or alignment requirement; includes ALIGNED.
# Both directions use latest 1m 15:28: bullish LONG, bearish SHORT, flat NO DIRECTION.
# Flat 1m remains a volume-only match with no directional trade.
# No morning or preceding-session rules.
#
# Each candle uses the first traded open, last traded close and summed volume.
# A dated NSE EQ bhavcopy helps identify closing rows carrying cumulative volume.
# Estimates are flagged. Unverified gaps block the affected candles.
#
# Up means close > open and down means close < open. Flat is allowed in volume-only.
# The latest 1m 15:28 sets direction for both lists.
# TRADE:     Entry = the 09:15 OPEN of the entry day, Exit = EXIT_TIME_LABEL.
#
# A candle with no trades is absent from the data. A missing candle can only
# BLOCK a match, never create one.
#
# OPTIONAL HISTORICAL REPLAY (disabled for the daily scan)
#   When SEARCH_HISTORY is enabled, earlier sessions are searched separately, newest
#   first, with the same single-session rules, independently per strategy. The search for a stock stops at the first
#   (most recent) past signal (HISTORY_MAX_SIGNALS_PER_STOCK = 1; set None to
#   collect every signal in the window), then the scanner moves on to the next
#   stock. A stock with no past signal is simply skipped.
#   For each past signal the trade is replayed on the entry day: entry = the
#   09:15 open, with exits at the 09:16, 09:18, 09:20 and 15:27 opens. For 15:27 the report shows the
#   stock's move, the trade's return in the signal's direction (LONG gains when
#   the price rises, SHORT when it falls), the best/worst point reached on the
#   way, and WIN / LOSS / FLAT. A backtest summary (win rate, average return,
#   profit factor, ...) is shown separately per strategy, and they are saved to
#   HISTORY_CSV_FILE. Returns include the configured round-trip cost allowance.
#   NSE keeps only about 30 days (~20 sessions) of 1-minute history, so this is
#   a short-window backtest.
#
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
import random
import statistics
import sys
import threading
import time
import warnings

from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from io import BytesIO, StringIO, TextIOWrapper

import pandas as pd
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

# If fewer than this share of scanned symbols have all six required candles,
# the report shows a "data looks incomplete" warning. Kept low because
# illiquid stocks often have a no-trade candle.
SESSION_COMPLETE_SHARE = 0.20

# A short description of the rules, shown at the top of every report and in the
# console so a result can always be tied to the rule set that produced it.
SCANNER_REVISION = "2026-12-22-DUAL-3TF-ONE-SESSION"

STRATEGY_RULES = (
    "Latest completed session only. BOTH: 1m, 3m and 15m second-last volume > last volume. "
    "ALIGNED additionally requires all six candles to share one non-flat colour. "
    "VOLUME ONLY ignores all colours and includes aligned matches. Both display direction from 1m 15:28; flat = no direction. "
    "No morning or preceding-session filter."
)

NSE_FEED_NOTE = (
    "The six closing bars use NSE minute data. Verified NSE half-minute bars can fill gaps. "
    "Unverified minute gaps block a match. Closing volume estimates are labelled and used in the comparison."
)


# No stock may be lost to a technical failure. After the main scan, stocks that
# ERRORED are retried (waiting first, with fewer workers).
RETRY_ROUNDS = 3
RETRY_WAIT_SECONDS = (30, 60, 120)
RETRY_WORKERS = 3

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

# Direction is fixed by the latest session's 1m 15:28; flat has no direction.
# Direction is a label, NOT an additional filter for volume-only.
STRATEGIES = {"aligned": "Volume + full trend alignment", "volume": "Volume only"}


# Exit time shown in the report.
EXIT_TIMES = ("09:16", "09:18", "09:20", "15:27")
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

# A daily signal uses just the latest completed session. Enable this for a separate historical replay.
SEARCH_HISTORY = False

# Calendar days of 1-minute history requested from NSE when SEARCH_HISTORY is
# on. NSE keeps about 30 (about 20 sessions). A bigger window means a larger
# download per stock (about 375 rows per session), so scans are slower.
HISTORY_LOOKBACK_DAYS = 30

# Stop searching a stock after this many past signals (newest first). 1 = the
# most recent past signal only. None = every signal in the window (a fuller
# backtest).
HISTORY_MAX_SIGNALS_PER_STOCK = None

# Historical replays require the exact open at 09:15 and at each exit.
EXIT_PRICE = "open"

# Past signals are saved here (written only when there are some).
HISTORY_CSV_FILE = "historical_signals.csv"

# Shown with the backtest results.
HISTORY_NOTE = (
    "The exit comparison uses signals with exact 09:15, 09:16, 09:18, 09:20 and 15:27 opens. "
    f"Net returns include a {ROUND_TRIP_COST_PCT:.2f}% round-trip allowance. "
    "The individual trade table below uses the 15:27 exit. "
    "Each strategy is reported independently. Flat 1m volume-only matches have no directional replay. The history window and per-stock signal limit are configurable."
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

# Closing windows use the NSE 09:15 grid.
# Latest only. Both strategies use all three timeframes.
CLOSING_PAIRS = {"1m": (1528, 1529), "3m": (1524, 1527), "15m": (1500, 1515)}
SLOTS = [(tf, hm) for tf, pair in CLOSING_PAIRS.items() for hm in pair]
SLOT_KEYS = [f"{tf}_{hm:04d}" for tf, hm in SLOTS]
SESSION_FIELDS = (("Latest", "previous_day", "candles"),)
SESSION_TIMEFRAMES = {"Latest": tuple(CLOSING_PAIRS)}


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
    df = df.copy().reset_index()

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
    observed = {}
    zero = {}
    for day, group in out.groupby("date"):
        observed[day] = set(group["hm"])
        flat_zero = (group["volume"].eq(0) & ~group["est"] & group["open"].gt(0)
                     & group["open"].eq(group["close"]) & group["open"].eq(group["high"])
                     & group["open"].eq(group["low"]))
        zero[day] = set(group.loc[flat_zero, "hm"])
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
# 3-minute and 15-minute candles are built from them on the 09:15 grid.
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
            nse_throttle()

            with _nse_slots:
                session = nse_session(refresh)
                cookie_header = getattr(_nse_local, "cookie_header", "")
                moved = getattr(_nse_local, "moved", None)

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
            refresh = attempt == 0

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
    """Retain genuine minute volumes. Only the closing minutes can contain a day-total print."""
    frame = frame.reset_index(drop=True)
    ledger = {}
    for date, index in frame.groupby(frame["minute"].dt.date).groups.items():
        day = date.isoformat()
        bars = frame.loc[index]
        qty = bars["Volume"]
        total = official_quantity(symbol, day)
        valid = qty.notna().all() and qty.ge(0).all() and qty.mod(1).eq(0).all()
        reported = int(qty.sum()) if valid else None
        if total is not None and reported is not None:
            ledger[day] = (reported, total)
            if reported == total:
                continue
        if not valid:
            continue
        hm = bars["minute"].dt.hour * 100 + bars["minute"].dt.minute
        regular = qty[hm < 1530]
        if len(regular) < 3:
            continue
        peak = regular.idxmax()
        if hm[peak] not in (1528, 1529):
            continue
        volume = regular[peak]
        others = regular.drop(peak)
        if total is not None and volume == total:
            remainder = total - (reported - int(volume))
        elif (total is None or reported > total) and (
                volume >= 0.5 * others.sum() and volume > 3 * others.max()):
            # A suspicious value of unknown origin cannot confirm a traded minute.
            # Mark it unavailable, keeping it distinct from an explicit zero print.
            remainder = float("nan")
        else:
            continue
        if remainder < 0:
            remainder = float("nan")
        frame.loc[peak, ["Volume", "Estimated"]] = [remainder, True]
    frame.attrs["volume_ledger"] = ledger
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
    """Fetch the range, using the dated EQ identity for the latest signal session."""
    targets = []
    for day in (_nse_calibration.get("verified_day"),):
        if not day:
            continue
        midnight = int(pd.Timestamp(day, tz="UTC").timestamp())
        start, end = max(first_day, midnight), min(last, midnight + 86399)
        if start <= end:
            targets.append((day, start, end, session_security(symbol, day)))
    attempted = None
    try:
        attempted = nse_lookup(symbol)
        if any(security and str(attempted[0]) != security[2] for _, _, _, security in targets):
            raise NseNoData(f"Chart identity changed for {symbol} on a required session")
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
            if identity == attempted and start == first_day and end == last:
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
    # After clock calibration, request only the latest completed session.
    # Optional historical replay still requests the full configured history range.
    day = _nse_calibration.get("verified_day")
    if day and not SEARCH_HISTORY:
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


def day_structure(rows):
    """[(date, candle_count, first_hm, last_hm), ...] per session, oldest first."""

    return [
        (date, len(group), int(group["hm"].min()), int(group["hm"].max()))
        for date, group in rows.groupby("date", sort=True)
    ]


def nse_preflight():
    """Verify only the most recent completed trading session on the shared calendar."""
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
        for date in (calendar if SEARCH_HISTORY else required):
            if date not in _daily_volumes:
                _daily_volumes[date] = load_daily_volumes(date)
        for date in required:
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


def trend_keys(session, tf):
    """Both colours matter in ALIGNED; neither matters in VOLUME ONLY."""
    return pair_keys(tf)


def check_labels(mode="aligned"):
    """Volume checks first; only ALIGNED additionally checks candle colours."""
    for tf, (left, right) in CLOSING_PAIRS.items():
        yield ("Latest", tf, "volume"), f"{tf} {hm_text(left)} volume > {hm_text(right)} volume"
    if mode == "aligned":
        for tf, (left, right) in CLOSING_PAIRS.items():
            yield ("Latest", tf, "trend"), f"{tf} {hm_text(left)} and {hm_text(right)} share one non-flat colour"
        yield ("Latest", "all", "trend"), "1m 15:28, 3m 15:24 and 15m 15:00 share one non-flat colour"
    elif mode != "volume":
        raise ValueError(f"Unknown strategy: {mode}")


def mode_status(r, mode):
    return r.get("aligned_status", r.get("status")) if mode == "aligned" else r.get("status")


def trade_direction(bar):
    # Flat is a valid volume-only match, not a forced SHORT or LONG.
    return {1: "LONG", -1: "SHORT"}.get(bar_trend(bar), "NO DIRECTION")


def evaluate_rows(rows):
    """Apply the same latest verified session to every symbol."""
    if rows is None or rows.empty:
        return {"status": "NO_DATA"}
    day = _nse_calibration.get("verified_day")
    if not day:
        return {"status": "ERROR", "error": "Latest completed NSE session has not been verified"}
    return evaluate_session(rows, day, get_run_context()["entry"])


def read_session_candles(rows, day, day_rows=None, *, session="Latest"):
    """Build only the closing bars required for this session role."""
    if day_rows is None:
        day_rows = rows.loc[rows["date"].eq(day)]
    selected = day_rows.loc[day_rows["hm"].isin(SESSION_REQUIRED_MINUTES[session])]
    tape = {int(row.hm): row for row in selected.itertuples(index=False)}
    observed = rows.attrs.get("observed", {}).get(day, set())
    zeros = rows.attrs.get("zero_minutes", {}).get(day, set())
    ledger = rows.attrs.get("volume_ledger", {}).get(day)
    reconciled = ledger is not None and ledger[0] == ledger[1]
    rejected = set(observed) - set(tape) - set(zeros)
    known = set(tape) | set(zeros)
    candles = {}
    for key, span in SESSION_WINDOWS[session].items():
        # Verified no-trade minutes can be absent within an aggregate. A window
        # with no traded print never becomes a candle. Corrupt rows always block.
        trades = [tape[hm] for hm in span if hm in tape]
        if (not trades or rejected.intersection(span)
                or (not reconciled and any(hm not in known for hm in span))):
            candles[key] = None
            continue
        candles[key] = {
            "open": float(trades[0].open), "close": float(trades[-1].close),
            "volume": int(round(sum(t.volume for t in trades))),
            "est": any(bool(getattr(t, "est", False)) for t in trades),
        }
    return candles


def evaluate_session(rows, previous_day, entry, *, day_rows=None):
    """Two independent verdicts, solely from the requested completed session."""
    candles = read_session_candles(rows, previous_day, day_rows)
    missing = [slot_label(key) for key, bar in candles.items() if not bar]
    estimated = [slot_label(key) for key, bar in candles.items() if bar and bar["est"]]
    checks = {}
    for tf in CLOSING_PAIRS:
        first, final = (candles[key] for key in pair_keys(tf))
        checks["Latest", tf, "volume"] = first["volume"] > final["volume"] if first and final else None
        checks["Latest", tf, "trend"] = matches_colour(first, final)
    checks["Latest", "all", "trend"] = matches_colour(
        candles["1m_1528"], candles["3m_1524"], candles["15m_1500"])
    volume = not missing and all(checks[k] for k, _ in check_labels("volume"))
    aligned = volume and all(checks[k] for k, _ in check_labels("aligned"))
    return {
        "status": "INCOMPLETE" if missing else ("PASS" if volume else "FAIL"),
        "aligned_status": "INCOMPLETE" if missing else ("PASS" if aligned else "FAIL"),
        "date": previous_day, "previous_day": previous_day, "entry_day": entry,
        "direction": trade_direction(candles["1m_1528"]) if volume else None,
        "cond": volume, "aligned_cond": aligned, "checks": checks,
        "missing": missing, "candles": candles, "estimated": estimated,
        "vol_estimated": bool(estimated),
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
        result.update(state="NO_DIRECTION", note="Flat 1m 15:28: volume-only match, no directional trade")
        return result

    if not session_is_complete(entry_day):
        result["note"] = "entry session is not finished yet"
        return result

    session = groups.get(entry_day)

    if session is None or session.empty:
        result.update(state="NO_DATA", note="no candles on the entry day")
        return result

    session = session.sort_values("hm")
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
        best_pct = worst_pct = trade_pct
    elif side == 1:
        best_pct = (float(path["high"].max()) / entry_price - 1.0) * 100.0
        worst_pct = (float(path["low"].min()) / entry_price - 1.0) * 100.0
    else:
        best_pct = (1.0 - float(path["low"].min()) / entry_price) * 100.0
        worst_pct = (1.0 - float(path["high"].max()) / entry_price) * 100.0

    best_pct, worst_pct = max(best_pct, trade_pct), min(worst_pct, trade_pct)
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


def find_historical_signals(rows):
    """Replay each strategy separately on consecutive exchange sessions."""
    calendar = market_calendar(rows)
    if len(calendar) < 2:
        return []
    groups = {day: group for day, group in rows.groupby("date")}
    found = []
    counts = Counter()
    for index in range(len(calendar) - 2, -1, -1):
        day, entry_day = calendar[index:index + 2]
        session = groups.get(day)
        if session is None or session.empty:
            continue
        result = evaluate_session(rows, day, entry_day, day_rows=session)
        modes = [mode for mode in STRATEGIES if mode_status(result, mode) == "PASS"
                 and (not HISTORY_MAX_SIGNALS_PER_STOCK or counts[mode] < HISTORY_MAX_SIGNALS_PER_STOCK)]
        if not modes:
            continue
        outcomes = {label: trade_outcome(groups, calendar, day, result["direction"], label)
                    for label in EXIT_TIMES}
        for mode in modes:
            found.append({
                "strategy": mode, "exit_outcomes": outcomes,
                "signal_day": day, "entry_day": entry_day,
                "direction": result["direction"],
                "vol_estimated": bool(result.get("vol_estimated")),
                "outcome": outcomes[EXIT_TIME_LABEL],
            })
            counts[mode] += 1
        if HISTORY_MAX_SIGNALS_PER_STOCK and all(counts[mode] >= HISTORY_MAX_SIGNALS_PER_STOCK for mode in STRATEGIES):
            break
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
    if paired:
        for label in EXIT_TIMES:
            returns = [x[label]["trade_pct"] for x in paired]
            wins = sum(r > 0 for r in returns)
            lines.append(f"{label}: {wins}/{len(returns)} wins ({100*wins/len(returns):.2f}%), "
                         f"mean net {statistics.mean(returns):+.3f}%")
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

    if not items:
        return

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
    native = rows.loc[rows["date"].eq(day)].set_index("hm")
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


def partial_failure(rows, result):
    """Find a failure common to BOTH strategies despite gaps; colour must never rule out volume-only."""
    for session, date_key, field in SESSION_FIELDS:
        day, candles = result[date_key], result[field]
        empty = set(rows.attrs.get("zero_minutes", {}).get(day, set()))
        observed = set(rows.attrs.get("observed", {}).get(day, set()))
        ledger = rows.attrs.get("volume_ledger", {}).get(day)
        native = set(rows.loc[rows["date"].eq(day), "hm"])
        empty.difference_update(native)
        if ledger is not None and ledger[0] == ledger[1]:
            empty.update(SESSION_REQUIRED_MINUTES[session] - observed - native)
        for key, span in SESSION_WINDOWS[session].items():
            if not candles.get(key) and set(span) <= empty:
                return f"{day} · {slot_label(key)} has no traded print."
        for tf in SESSION_TIMEFRAMES[session]:
            a, b = pair_keys(tf)
            if (result["checks"][session, tf, "volume"] is False
                    and not (candles[a]["est"] or candles[b]["est"])):
                return f"{day} · {slot_label(a)} volume must exceed {slot_label(b)} volume."
    return ""


def resolve_missing(symbol, rows, result):
    """Repair only the required minutes of the verified latest session."""
    notes, recovered = [], []
    for session, date_key, field in SESSION_FIELDS:
        day = result[date_key]
        if all(result[field].values()):
            continue
        ledger = rows.attrs.get("volume_ledger", {}).get(day)
        if ledger is None or ledger[0] >= ledger[1]:
            continue
        try:
            filled, note = recover_half_minutes(symbol, rows, day, ledger[1] - ledger[0], session=session)
        except (requests.RequestException, RuntimeError, NseNoData, ValueError, OverflowError) as exc:
            filled, note = [], f"NSE half-minute check unavailable: {str(exc)[:140]}"
        if note:
            notes.append(f"{day}: {note}")
        if not filled:
            continue
        augmented = pd.concat([rows, pd.DataFrame(filled)], ignore_index=True)
        augmented.attrs.update(rows.attrs)
        updated = dict(rows.attrs["volume_ledger"])
        updated[day] = (ledger[0] + sum(int(bar["volume"]) for bar in filled), ledger[1])
        augmented.attrs["volume_ledger"] = updated
        rows = augmented
        recovered.extend(f"{day} {hm_text(bar['hm'])}" for bar in filled)
    if recovered:
        result = evaluate_session(rows, result["previous_day"], result["entry_day"])
        result["recovered_minutes"] = recovered
        notes.append("Recovered from NSE 30-second bars: " + ", ".join(recovered))
    if result["missing"]:
        reason = partial_failure(rows, result)
        if reason:
            result["status"] = "RULED_OUT"
            result["aligned_status"] = "RULED_OUT"
            result["direction"] = None
            notes.insert(0, reason)
        if not notes:
            notes.append("Available NSE candles cannot decide every rule.")
    result["coverage_note"] = " ".join(notes)
    return result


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

        # Use only the latest verified session for every EQ symbol.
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
            result = resolve_missing(symbol, rows, result)
        result["symbol"] = symbol
        result.setdefault("data_status", info)
        result["source"] = "NSE"

        # Past signals: a problem here must never lose today's result.
        if SEARCH_HISTORY:
            try:
                result["history"] = find_historical_signals(rows)
            except Exception as e:
                result["history"] = []
                result["history_error"] = f"{type(e).__name__}: {e}"[:160]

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

    total = len(symbols)
    results = []
    completed = 0
    start = time.time()

    print()
    print("=" * 70)
    print(f"Scanning {total} symbols with {MAX_WORKERS} workers")
    print("=" * 70)
    print()

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:

        futures = {
            executor.submit(scan_one_symbol, symbol): symbol
            for symbol in symbols
        }

        for future in as_completed(futures):

            symbol = futures[future]

            try:
                result = future.result()
            except Exception as e:
                result = {
                    "symbol": symbol,
                    "status": "ERROR",
                    "error": str(e)[:240],
                }

            results.append(result)
            completed += 1

            if result.get("status") == "PASS":
                print(
                    f"[{completed}/{total}] {symbol:<15} "
                    f"VOLUME MATCH {result.get('direction')}" + (" · ALIGNED" if result.get("aligned_cond") else "")
                )
            elif completed % 10 == 0 or completed == total:
                print(f"Progress: {completed}/{total}")

    results.sort(key=lambda x: x.get("symbol", ""))

    return results, time.time() - start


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
            for sym, result in zip(errored, executor.map(scan_one_symbol, errored)):
                if result.get("status") != "ERROR":
                    recovered += 1

                by_symbol[sym] = result

        print(f"Retry {round_number}: {recovered} stocks recovered.")

    return sorted(by_symbol.values(), key=lambda r: r.get("symbol", ""))


# =============================================================================
# POST-SCAN CHECKS
# =============================================================================

def session_warning(results):
    """Warn about broad data-quality problems: many symbols missing one of the
    six required candles. Returns text or None."""

    if not results:
        return None

    complete = sum(r.get("status") in ("PASS", "FAIL") for r in results)
    share = complete / len(results)

    if share < SESSION_COMPLETE_SHARE:
        return (
            f"Only {share:.0%} of scanned symbols have all six required candles "
            f"(all six on the latest session). "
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


def final_signals(results, mode="aligned"):
    """Independent dashboard lists; aligned matches are also volume matches."""
    signals = [
        {
            "symbol": r["symbol"], "direction": r["direction"],
            "previous_day": r.get("previous_day"),
            "vol_estimated": bool(r.get("vol_estimated")),
            "also_aligned": r.get("aligned_status") == "PASS",
        }
        for r in results if mode_status(r, mode) == "PASS"
    ]
    rank = {"LONG": 0, "SHORT": 1, "NO DIRECTION": 2}
    signals.sort(key=lambda x: (rank.get(x["direction"], 3), x["symbol"]))
    return signals


def build_funnel(results):
    """Where stocks drop out, step by step. Returns [(label, count), ...];
    each line counts only the stocks that survived every line above it. It
    separates data problems (download, missing candles) from the strategy
    simply being strict."""

    got_data = [r for r in results if r.get("status") not in ("NO_DATA", "ERROR")]
    evaluated = [r for r in results if "checks" in r]
    survivors = [r for r in evaluated if not r.get("missing")]
    stages = [
        ("Stocks scanned", len(results)),
        ("Data downloaded", len(got_data)),
        ("Latest signal session assigned", len(evaluated)),
        ("All 6 required closing candles present", len(survivors)),
    ]
    for key, label in check_labels("aligned"):
        survivors = [r for r in survivors if r["checks"][key]]
        stages.append((label, len(survivors)))
        if key == ("Latest", "15m", "volume"):
            stages.append(("VOLUME ONLY matches", len(survivors)))
    stages.append(("VOLUME + FULL ALIGNMENT matches", len(survivors)))
    return stages


def missing_summary(results):
    """How many stocks lack each of the six required candles on the latest signal date.
    Returns (per_slot, evaluated_count)."""

    evaluated = [r for r in results if "checks" in r]
    counts = Counter()

    for r in evaluated:
        for label in r.get("missing") or []:
            counts[label] += 1

    labels = [slot_label(k) for k in SESSION_WINDOWS["Latest"]]
    per_slot = [(label, counts[label]) for label in labels]

    return per_slot, len(evaluated)


def source_health(results):
    """Is NSE working? Returns (lines, level): level is "ok", "partial" or "bad"."""

    statuses = Counter(r.get("status") for r in results)
    no_data = statuses["NO_DATA"]
    served = sum(statuses[k] for k in ("PASS", "FAIL", "RULED_OUT", "INCOMPLETE", "STALE"))
    errors = sum(1 for r in results if r.get("status") == "ERROR")

    partial = sum(bool(r.get("missing")) for r in results)
    ruled = sum(r.get("status") == "RULED_OUT" for r in results)
    repaired = sum(bool(r.get("recovered_minutes")) for r in results)
    conclusive = sum(statuses[k] for k in ("PASS", "FAIL", "RULED_OUT"))
    lines = [f"Universe: {len(results)}. Candle data returned: {served}. No chart data: {no_data}. "
             f"Technical errors: {errors}.",
             f"Volume-only verdict available: {conclusive} of {len(results)}; "
             f"{len(results) - conclusive} undecided.",
             f"{partial} stocks still lack required candles: {ruled} have a verified reason "
             f"to reject both strategies and {statuses['INCOMPLETE']} remain unresolved.",
             f"{repaired} stocks recovered minute data from NSE half-minute bars."]

    if _nse_calibration["detail"]:
        lines.append(_nse_calibration["detail"])

    if _nse_state["pauses"]:
        lines.append(
            f"NSE rate-limited this scan {_nse_state['pauses']} time(s); the scanner "
            f"paused for {_nse_state['paused_seconds']:.0f}s in total and carried on."
        )

    if statuses["INCOMPLETE"]:
        lines.append("Unresolved candles: " + ", ".join(sorted(
            r["symbol"] for r in results if r.get("status") == "INCOMPLETE")))
    for r in sorted((r for r in results if r.get("status") == "NO_DATA"), key=lambda r: r["symbol"]):
        lines.append(f"{r['symbol']}: {r.get('coverage_note') or 'NSE returned no usable candles.'}")
    if not results or served == 0:
        level = "bad"
    elif conclusive != len(results):
        level = "partial"
    else:
        level = "ok"
    return lines, level


def failed_rules(result, mode="aligned"):
    """Names of the rules a result fails (plus data problems)."""

    if "checks" not in result:
        return ["no usable data"]
    failed = [label for key, label in check_labels(mode) if result["checks"][key] is False]

    if result.get("missing"):
        failed.append("missing candles: " + ", ".join(result["missing"]))

    return failed


def closest_misses(results, limit=25, mode="aligned"):
    """When signals are few (or none): stocks that failed exactly ONE condition
    (every candle present). Returns [(symbol, failed)]."""

    found = []

    for r in results:
        if mode_status(r, mode) != "FAIL" or "checks" not in r or r.get("missing"):
            continue

        failed = failed_rules(r, mode)

        if len(failed) == 1:
            found.append((r["symbol"], failed[0]))

    return sorted(found)[:limit]


def funnel_console(results):

    lines, previous = [], None

    for label, count in build_funnel(results):
        lost = f"  (-{previous - count})" if previous is not None and previous > count else ""
        lines.append(f"  {count:>5}  {label}{lost}")
        previous = count

    per_slot, total = missing_summary(results)

    lines.append("")
    lines.append(f"  Stocks missing each candle (of {total} with a session):")

    for label, count in per_slot:
        lines.append(f"  {count:>5}  {label}")

    for mode, title in STRATEGIES.items():
        closest = closest_misses(results, mode=mode)
        if closest:
            lines.append("")
            lines.append(f"  Closest misses · {title} (fail exactly one condition):")
            lines.append("    " + ", ".join(f"{sym} [{why}]" for sym, why in closest))

    return "\n".join(lines)


def funnel_html(results):

    body, previous = "", None

    for label, count in build_funnel(results):
        lost = (
            f"-{previous - count}"
            if previous is not None and previous > count else ""
        )
        body += (
            f'<tr><td>{esc(label)}</td><td>{count}</td>'
            f'<td class="lost">{lost}</td></tr>'
        )
        previous = count

    per_slot, total = missing_summary(results)

    missing_body = "".join(
        f'<tr><td>{esc(label)}</td><td>{count}</td></tr>' for label, count in per_slot
    )

    closest_html = ""
    for mode, title in STRATEGIES.items():
        closest = closest_misses(results, mode=mode)
        if closest:
            names = ", ".join(f"{esc(sym)} [{esc(why)}]" for sym, why in closest)
            closest_html += (
                f'<h2 style="margin-top:22px">Closest misses · {esc(title)}</h2>'
                '<p class="none">Not matches for this strategy: each failed exactly the condition in brackets.</p>'
                f'<p>{names}</p>'
            )

    return (
        '<div class="match-box"><h2>Where stocks dropped out</h2>'
        '<div class="table-wrap"><table class="funnel"><tbody>'
        f'{body}</tbody></table></div>'
        f'<h2 style="margin-top:22px">Stocks missing each candle (of {total} with a session)</h2>'
        '<div class="table-wrap"><table class="funnel"><tbody>'
        f'{missing_body}</tbody></table></div>'
        f'{closest_html}</div>'
    )


def unscanned_lines(results, limit=40):
    """Stocks whose result cannot be trusted, by name: technical ERRORs and
    STALE sessions."""

    lines = []

    for status, meaning in (
        ("ERROR", "could NOT be scanned (technical failure) and may hide a signal"),
        ("INCOMPLETE", "still have unresolved candle gaps in the latest signal session"),
        ("STALE", "were read on a different session than the clock reference"),
    ):
        items = sorted(r["symbol"] for r in results if r.get("status") == status)

        if items:
            shown = ", ".join(items[:limit])
            more = f" ... and {len(items) - limit} more" if len(items) > limit else ""
            lines.append(f"{len(items)} stocks {meaning}: {shown}{more}")

    return lines


def unscanned_html(results):
    lines = unscanned_lines(results)

    if not lines:
        return ""

    return '<div class="warn">' + "<br>".join(esc(line) for line in lines) + "</div>"


def history_html(results, mode):
    """The past-signals section: backtest summary tiles and one row per past
    signal with the replayed trade."""

    if not SEARCH_HISTORY:
        return ""

    items = history_signals(results, mode)
    stats = backtest_stats(items)

    if not items:
        return (
            f'<div class="match-box"><h2>Historical signals · {esc(STRATEGIES[mode])}</h2>'
            '<div class="none">No stock had a past signal in the history searched.</div>'
            f'<p class="none">{esc(HISTORY_NOTE)}</p></div>'
        )

    tiles = ""

    if stats:
        factor = f"{stats['profit_factor']:.2f}" if stats["profit_factor"] is not None else "n/a"

        for value, label in (
            (stats["n"], "Past signals replayed"),
            (f"{stats['win_rate']:.1f}%", "Win rate"),
            (f"{stats['wins']} / {stats['losses']} / {stats['flats']}", "Wins / losses / flat"),
            (pct_text(stats["avg"]), "Average trade"),
            (pct_text(stats["median"]), "Median trade"),
            (pct_text(stats["total"]), "Sum of trades"),
            (factor, "Profit factor"),
            (pct_text(stats["avg_win"]), "Average win"),
            (pct_text(stats["avg_loss"]), "Average loss"),
            (pct_text(stats["avg_drawdown"]), "Average worst point"),
            (f"{esc(stats['best'][0])} {pct_text(stats['best'][1])}", "Best trade"),
            (f"{esc(stats['worst'][0])} {pct_text(stats['worst'][1])}", "Worst trade"),
        ):
            tiles += f'<div class="stat"><b>{value}</b>{esc(label)}</div>'

        for name in ("long", "short"):
            g = stats[name]

            if g["n"]:
                tiles += (
                    f'<div class="stat"><b>{g["win_rate"]:.1f}%</b>'
                    f'{name.upper()}: {g["n"]} trades, average {pct_text(g["avg"])}</div>'
                )

        if stats["pending"] or stats["no_data"]:
            tiles += (
                f'<div class="stat"><b>{stats["pending"]} / {stats["no_data"]}</b>'
                f'Pending / no entry-exit data</div>'
            )

    rows = ""

    for x in items:
        o = x["outcome"]
        finished = o["state"] in ("WIN", "LOSS", "FLAT")
        css = {"WIN": "win", "LOSS": "loss", "FLAT": "flat"}.get(o["state"], "skip")
        direction_css = {"LONG": "long", "SHORT": "short"}.get(x["direction"], "neutral")

        if finished:
            entry = f'{esc(o["entry_day"])} {hm_text(o["entry_hm"])}<br>@ {o["entry_price"]:.2f}'
            exit_ = f'{hm_text(o["exit_hm"])}<br>@ {o["exit_price"]:.2f}'
            move, trade = pct_text(o["move_pct"]), pct_text(o["trade_pct"])
            extremes = f'{pct_text(o["best_pct"])} / {pct_text(o["worst_pct"])}'
        else:
            entry = esc(o.get("entry_day") or DASH)
            exit_ = move = trade = extremes = DASH

        notes = []

        if x.get("vol_estimated"):
            notes.append("closing volume estimated")

        if o.get("note"):
            notes.append(o["note"])

        rows += (
            f'<tr><td class="symbol">{esc(x["symbol"])}</td>'
            f'<td><span class="direction {direction_css}">{esc(x["direction"])}</span></td>'
            f'<td>{esc(x["signal_day"])}</td><td>{entry}</td><td>{exit_}</td>'
            f'<td>{move}</td><td class="{css}">{trade}</td><td>{extremes}</td>'
            f'<td class="{css}">{esc(o["state"])}</td>'
            f'<td><small>{esc("; ".join(notes))}</small></td></tr>'
        )

    return (
        f'<div class="match-box"><h2>Historical signals · {esc(STRATEGIES[mode])}</h2>'
        f'<p class="none">{esc(HISTORY_NOTE)}</p>'
        "<p>" + "<br>".join(esc(line) for line in exit_comparison(items)) + "</p>"
        + f'<div class="stats">{tiles}</div>'
        '<div class="table-wrap"><table><thead><tr>'
        '<th>Symbol</th><th>Direction</th><th>Signal session</th><th>Entry (09:15 open)</th>'
        f'<th>Exit ({esc(EXIT_TIME_LABEL)} {esc(EXIT_PRICE)})</th><th>Stock move</th>'
        '<th>Trade return<br><small>in the signal direction</small></th>'
        '<th>Best / worst point<br><small>on the way</small></th><th>Result</th><th>Notes</th>'
        f'</tr></thead><tbody>{rows}</tbody></table></div></div>'
    )


def timeframe_cell(r, tf):
    """Price/volume audit, with the colour verdict explicitly for ALIGNED only."""
    if "checks" not in r:
        return f"<td>{DASH}</td>"
    bars, checks = r["candles"], r["checks"]
    lines = "<br>".join(candle_text(bars[key], slot_label(key).split()[1]) for key in pair_keys(tf))
    return (f"<td>Volume {badge(checks['Latest', tf, 'volume'])}<br>"
            f"Same colour (aligned only) {badge(checks['Latest', tf, 'trend'])}<br><small>{lines}</small></td>")


def build_table_row(r):
    status = r.get("status", "UNKNOWN")
    status_class = {"PASS": "pass", "FAIL": "fail"}.get(status, "skip")
    pair_cells = "".join(timeframe_cell(r, tf) for tf in CLOSING_PAIRS)

    data_label = {
        "OK": "OK", "NO_DATA": "No data", "ERROR": "Error",
    }.get(r.get("data_status"), r.get("data_status"))

    data_text = cell(data_label) + " (NSE)"

    if r.get("missing"):
        data_text += (
            "<br><small>missing: "
            + ", ".join(esc(m) for m in r["missing"]) + "</small>"
        )

    if r.get("coverage_note"):
        data_text += f"<br><small>{esc(r['coverage_note'])}</small>"
    if r.get("estimated"):
        data_text += (
            "<br><small>volume estimated: "
            + ", ".join(esc(m) for m in r["estimated"]) + "</small>"
        )

    if r.get("error"):
        data_text += f"<br><small>{esc(r['error'][:120])}</small>"

    result_label = STATUS_LABEL.get(status, status)
    aligned_status = mode_status(r, "aligned")
    aligned_class = {"PASS": "pass", "FAIL": "fail"}.get(aligned_status, "skip")
    aligned_label = STATUS_LABEL.get(aligned_status, aligned_status)
    cross_tf = badge(r["checks"]["Latest", "all", "trend"]) if "checks" in r else DASH

    return f"""
<tr>
<td class="symbol">{esc(r.get('symbol', ''))}</td>
<td>{cell(r.get('direction'))}</td>
<td>{cell(r.get('previous_day'))}</td>
{pair_cells}
<td>{cross_tf}</td>
<td class="{aligned_class}">{esc(aligned_label)}</td>
<td class="{status_class}">{esc(result_label)}</td>
<td>{data_text}</td>
</tr>
"""


# =============================================================================
# GENERATE HTML
# =============================================================================

def generate_html_report(results, elapsed, universe_source, run_note=None):

    def count(name):
        return sum(1 for r in results if r.get("status") == name)

    matches = final_signals(results, "aligned")
    volume_matches = final_signals(results, "volume")
    longs = sum(1 for r in matches if r.get("direction") == "LONG")
    shorts = sum(1 for r in matches if r.get("direction") == "SHORT")

    def most_common(field):
        c = Counter(r[field] for r in results if r.get(field)).most_common(1)
        return c[0][0] if c else None

    previous_day = _nse_calibration.get("verified_day") or most_common("previous_day")
    entry_day = most_common("entry_day") or get_run_context()["entry"]

    scan_time = pd.Timestamp.now(tz="Asia/Kolkata").strftime("%Y-%m-%d %H:%M:%S IST")

    health_lines, health_level = source_health(results)
    health_html = (
        f'<div class="{"note" if health_level == "ok" else "warn"}">'
        + "<br>".join(esc(line) for line in health_lines)
        + "</div>"
    )

    warning = session_warning(results)
    warning_html = (
        (f'<div class="note">{esc(run_note)}</div>' if run_note else "")
        + f'<div class="note">{esc(NSE_FEED_NOTE)}</div>'
        + health_html
        + unscanned_html(results)
        + (f'<div class="warn">{esc(warning)}</div>' if warning else "")
    )

    def match_panel(mode, matches_for_mode):
        title = STRATEGIES[mode]
        nlong = sum(x["direction"] == "LONG" for x in matches_for_mode)
        nshort = sum(x["direction"] == "SHORT" for x in matches_for_mode)
        nflat = len(matches_for_mode) - nlong - nshort
        description = ("All three volume checks plus all six non-flat candle colours aligned."
                       if mode == "aligned" else
                       "All three volume checks only. Includes the aligned matches; colour is never a filter.")
        items = ""
        for sig in matches_for_mode:
            css = {"LONG": "long", "SHORT": "short"}.get(sig["direction"], "neutral")
            items += (
                '<div class="match">'
                f'<span class="direction {css}">{esc(sig["direction"])}</span>'
                f'<b>{esc(sig["symbol"])}</b>'
                + ('<span class="tag">Also aligned</span>' if mode == "volume" and sig["also_aligned"] else "")
                + ('<span class="tag warn">volume estimated</span>' if sig.get("vol_estimated") else "")
                + '</div>'
            )
        if not items:
            items = '<div class="none">No confirmed matches for this strategy.</div>'
        return (f'<section class="match-box" id="{mode}-matches"><h2>{esc(title)} · {len(matches_for_mode)}</h2>'
                f'<p class="none">{esc(description)}</p>'
                f'<p>{nlong} LONG · {nshort} SHORT · {nflat} NO DIRECTION</p>'
                f'<div class="matches">{items}</div></section>')

    aligned_html = match_panel("aligned", matches)
    volume_html = match_panel("volume", volume_matches)
    passing = {sig["symbol"] for sig in volume_matches}

    sorted_results = sorted(
        results,
        key=lambda x: (
            0 if x.get("symbol") in passing else 1 + STATUS_RANK.get(x.get("status"), 9),
            x.get("symbol", ""),
        ),
    )

    table_rows = "".join(build_table_row(r) for r in sorted_results)

    stats = [
        (len(results), "Stocks scanned"),
        (len(matches), "Volume + full alignment"),
        (len(volume_matches), "Volume only (includes aligned)"),
        *(((len(history_signals(results, "aligned")), "Aligned past matches"),
           (len(history_signals(results, "volume")), "Volume past matches")) if SEARCH_HISTORY else ()),
        (longs, "Aligned long"),
        (shorts, "Aligned short"),
        (len(volume_matches) - len(matches), "Volume-only additional matches"),
        (count("FAIL"), "Failed volume"),
        (count("RULED_OUT"), "No match on partial data"),
        (count("INCOMPLETE"), "Unresolved gaps"),
        (count("STALE"), "Stale"),
        (count("NO_DATA"), "No data"),
        (count("ERROR"), "Errors"),
        (f"{elapsed:.1f}s", "Scan time"),
    ]

    stats_html = "".join(
        f'<div class="stat"><b>{value}</b>{label}</div>' for value, label in stats
    )

    direction_text = "Latest 1m 15:28 sets direction: green LONG, red SHORT, flat NO DIRECTION. A flat candle remains a volume-only match."

    history_footnote = f"<b>Historical replay:</b> {esc(HISTORY_NOTE)}<br>" if SEARCH_HISTORY else ""
    document = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>NSE Momentum Scanner</title>
<style>{CSS}</style>
</head>
<body>
<div class="container">

<h1>NSE Momentum Scanner · 1m / 3m / 15m · Dual strategy</h1>

<div class="subtitle">
Generated: {esc(scan_time)}<br>
Scanner revision: {esc(SCANNER_REVISION)}<br>
Universe: {esc(universe_source)}<br>
Data: NSE chart candles and official daily volume totals. All candle labels use start times in IST.<br>
Rules: {esc(STRATEGY_RULES)}<br>
Latest completed signal session: {esc(fmt_day(previous_day))}<br>
Entry: {esc(fmt_day(entry_day))} at the 09:15 open &nbsp;|&nbsp; Historical exits: {esc(", ".join(EXIT_TIMES))}
</div>

{warning_html}

<div class="stats">{stats_html}</div>

<p><a href="#aligned-matches">Volume + alignment</a> · <a href="#volume-matches">Volume only</a></p>
{aligned_html}
{volume_html}

{funnel_html(results)}
{history_html(results, "aligned")}
{history_html(results, "volume")}

<div class="table-wrap">
<table>
<thead>
<tr>
<th>Symbol</th>
<th>Direction</th>
<th>Signal session</th>
<th>1m<br><small>15:28 and 15:29</small></th>
<th>3m<br><small>15:24 and 15:27</small></th>
<th>15m<br><small>15:00 and 15:15</small></th>
<th>Second-last alignment<br><small>Aligned only</small></th>
<th>Volume + alignment</th>
<th>Volume only</th>
<th>Data</th>
</tr>
</thead>
<tbody>
{table_rows}
</tbody>
</table>
</div>

<div class="footer">
<b>Latest completed session only</b><br>
Both strategies: 1m 15:28 volume &gt; 15:29; 3m 15:24 volume &gt; 15:27; 15m 15:00 volume &gt; 15:15.<br>
Volume + alignment: all six candles share one non-flat colour.<br>
Volume only: no colour restriction, no alignment, even if all candles are flat. Includes aligned matches.<br>
No morning or preceding-session condition.<br>
{esc(direction_text)}<br>
<b>Entry:</b> the 09:15 open on entry day. <b>Exit:</b> {esc(EXIT_TIME_LABEL)}.<br>
{history_footnote}
<b>Data notes:</b> NSE minute bars are aggregated on the 09:15 grid using the first open,
last close and summed volume. <b>{esc(NSE_FEED_NOTE)}</b> Prices are rounded to 2 decimals.
All six required candles must be present. Flat colours are allowed in volume only. INCOMPLETE means a required candle is missing and the remaining evidence cannot decide the signal.
NO DATA / ERROR mean NSE had nothing
for the stock or could not be reached; those stocks are never filled in from another source.
Each candle is shown as open&rarr;close with its volume so a signal can be checked against
a chart.
</div>

</div>
</body>
</html>
"""

    with open("index.html", "w", encoding="utf-8") as file:
        file.write(document)


# =============================================================================
# SINGLE-STOCK AUDIT   (python nse_daily_scanner.py --check RELIANCE TCS)
# =============================================================================

def print_audit(r):

    print("=" * 70)
    print(f"{r.get('symbol')}: {STATUS_LABEL.get(r.get('status'), r.get('status'))}"
          f"   (data: {r.get('data_status')}, source: {r.get('source')})")

    if r.get("error"):
        print("  error:", r["error"])

    if not r.get("previous_day"):
        print("  " + (r.get("coverage_note") or "No completed session found."))
        return

    print(f"  Signal session: {r['previous_day']}   Entry day: {r.get('entry_day')}")

    if r.get("coverage_note"):
        print("  Coverage:", r["coverage_note"])

    for session, date_key, field in SESSION_FIELDS:
        print(f"  {session} session {r.get(date_key)}")
        candles = r.get(field) or {}
        for key in SESSION_WINDOWS[session]:
            c = candles.get(key)
            tf = key.split("_")[0]
            label = slot_label(key)
            if key not in trend_keys(session, tf):
                label += " (volume only)"
            if c is None:
                print(f"  {label:<10} missing")
                continue
            d = candle_direction(c["open"], c["close"])
            print(
                f"  {label:<10} {trend_name(d):<5} open {c['open']:.2f}  "
                f"close {c['close']:.2f}  vol {c['volume']:,}" + (" (est.)" if c["est"] else "")
            )

    if "checks" in r:
        for key, label in check_labels():
            value = r["checks"][key]
            verdict = "UNKNOWN" if value is None else ("PASS" if value else "FAIL")
            prefix = "ALIGNED only" if key[-1] == "trend" else "BOTH"
            print(f"  [{prefix}] {label}: {verdict}")

    print("  Volume + alignment:", mode_status(r, "aligned"))
    print("  Volume only:", mode_status(r, "volume"))
    if r.get("direction"):
        print("  Direction:", r["direction"])

    if SEARCH_HISTORY:
        past = [{"symbol": r.get("symbol"), **h} for h in (r.get("history") or [])]

        print("  Past signal:" if past else "  Past signal: none in the history searched")

        if past:
            for mode, title in STRATEGIES.items():
                print(title)
                print(history_console([x for x in past if x["strategy"] == mode]))

        if r.get("history_error"):
            print("  history search error:", r["history_error"])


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


def print_rule_manifest():
    """Print the actual rule labels without fetching NSE candles."""
    print(f"Scanner revision: {SCANNER_REVISION}")
    print(STRATEGY_RULES)
    print("BOTH strategies:")
    for _, label in check_labels("volume"):
        print("  " + label)
    print("ALIGNED strategy additionally:")
    for key, label in check_labels("aligned"):
        if key[-1] == "trend":
            print("  " + label)
    print(f"Required closing candles: {sum(map(len, SESSION_WINDOWS.values()))}")
    print("Direction: latest 1m 15:28 (flat = NO DIRECTION, still volume-only match)")


def main():

    if len(sys.argv) > 1 and sys.argv[1] == "--rules":
        print_rule_manifest()
        return

    if len(sys.argv) > 1 and sys.argv[1] == "--nse-debug":
        nse_debug(sys.argv[2:])
        return

    if len(sys.argv) > 1 and sys.argv[1] == "--check":
        print_rule_manifest()
        load_nse_token_cache()

        if not nse_preflight():
            sys.exit(1)

        audit_symbols(sys.argv[2:])
        save_nse_token_cache()
        return

    print()
    print("=" * 70)
    print("NSE EOD MOMENTUM SCANNER  (1m / 3m / 15m, dual strategy, latest session, NSE data only)")
    print("=" * 70)
    print_rule_manifest()

    load_nse_token_cache()

    # Fix the session being read for the whole run.
    context = get_run_context()

    if context["note"]:
        print()
        print("NOTE:", context["note"])

    # There is no other source to fall back to, so the scan only runs when NSE's
    # candle times are verified.
    if not nse_preflight():
        save_nse_token_cache()
        sys.exit(1)

    try:
        universe, source = get_stock_universe()
    except RuntimeError as exc:
        sys.exit(str(exc))

    print()
    print("=" * 70)
    print(f"FINAL STOCK UNIVERSE: {len(universe)}")
    print(f"SOURCE: {source}")
    print("=" * 70)

    results, elapsed = scan_all_symbols(universe)
    save_nse_token_cache()

    # No stock may be lost to a technical failure: retry the errored ones.
    results = retry_failed(results)
    save_nse_token_cache()

    reference_date = _nse_calibration["verified_day"]

    matches = final_signals(results, "aligned")
    volume_matches = final_signals(results, "volume")

    print()
    print("=" * 70)
    print("SCAN COMPLETE")
    print("=" * 70)
    print(f"Universe    : {len(universe)}")
    print(f"Signal session: {reference_date}   Entry day: {context['entry']}")
    print(f"Rules       : {STRATEGY_RULES}")
    print(f"Volume + alignment matches: {len(matches)}")
    print(f"Volume only matches: {len(volume_matches)} (includes aligned)")
    print(f"Time        : {elapsed:.1f} seconds")
    print()

    for mode, signals in (("aligned", matches), ("volume", volume_matches)):
        print(f"{STRATEGIES[mode].upper()} MATCHES (NSE data):")
        if signals:
            for sig in signals:
                extra = "  ALSO ALIGNED" if mode == "volume" and sig["also_aligned"] else ""
                print(f"  {sig['symbol']:<15}{sig['direction']:<14}{sig['previous_day']}{extra}")
        else:
            print("  No confirmed matches.")
    
    if SEARCH_HISTORY:
        past = history_signals(results)

        print()
        print(f"HISTORICAL SIGNALS (newest first; {len(past)} found, "
              f"up to {HISTORY_MAX_SIGNALS_PER_STOCK or 'all'} per stock per strategy):")
        for mode, title in STRATEGIES.items():
            print(title)
            print(history_console([x for x in past if x["strategy"] == mode]))
        write_history_csv(past)

        if past:
            print(f"  saved to {HISTORY_CSV_FILE}")

    unscanned = unscanned_lines(results)

    if unscanned:
        print()
        print("STOCKS WITHOUT A RELIABLE RESULT:")
        for line in unscanned:
            print("  " + line)

    print()

    for name in ("PASS", "FAIL", "RULED_OUT", "INCOMPLETE", "STALE", "NO_DATA", "ERROR"):
        n = sum(1 for r in results if r.get("status") == name)
        print(f"{name:<11}: {n}")

    health_lines, _ = source_health(results)
    print()
    print("DATA SOURCE HEALTH:")
    for line in health_lines:
        print("  " + line)

    print()
    print("WHERE STOCKS DROPPED OUT:")
    print(funnel_console(results))

    # Show a few distinct error messages so problems are easy to diagnose.
    error_messages = list(dict.fromkeys(
        r.get("error", "") for r in results if r.get("status") == "ERROR"
    ))[:5]

    if error_messages:
        print()
        print("SAMPLE ERRORS:")
        for message in error_messages:
            print(f"  - {message}")

    warning = session_warning(results)
    if warning:
        print()
        print("WARNING:", warning)

    generate_html_report(results, elapsed, source, context["note"])

    print()
    print("HTML report: index.html")
    print()
    print("=" * 70)


if __name__ == "__main__":
    main()
