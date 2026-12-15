"""
cache_builder_angelone.py
=========================
Angel One SmartAPI V2 se cache build karta hai (incremental + full fallback).
GitHub Actions pe daily 12:47 UTC = 6:17 PM IST pe chalta hai.

── 5-DAY ROLLING CACHE ──────────────────────────────────────
  cache_angelone/
    cache_index.json         ← {"dates": [...], "latest": "YYYY-MM-DD"}
    2026-04-14/
      close.parquet, high.parquet, volume.parquet, ath.parquet, cache_meta.json
    (max 5 dirs — 6th build pe oldest auto-pruned)
──────────────────────────────────────────────────────────────

── BUG FIX: Angel One todate ────────────────────────────────
  `todate = "YYYY-MM-DD 15:30"` — market close time explicitly
  specify karta hai. get_date_ranges() mein upper bound = today+1
  taaki last chunk mein today ka data guaranteed mile.
──────────────────────────────────────────────────────────────

Key design:
  • SmartAPI getCandleData (ONE_DAY interval) = max 2000 days per call
  • INCREMENTAL MODE (default): previous cache (latest dated dir) load hota hai;
    har symbol ke liye sirf last-candle-se ~10 din pehle se aaj tak ka ek call.
    ATH = max(prev ATH, new highs). ~2,400 calls/run (~1.3 hr).
  • FULL MODE (sirf in cases mein, per symbol): prev cache nahi / symbol prev
    mein nahi / price-adjustment (split/bonus) detect hua / FORCE_FULL_REBUILD=1.
    Chunks newest-first fetch hote hain; confirmed-empty chunk ke baad purane skip.
  • RATE LIMIT (Angel One docs, getCandleData, per client code):
        2 / sec  |  40 / min  |  2000 / hour
    RateLimiter safe margin ke saath enforce karta hai: 0.55s gap, 38/min, 1900/hr.
    403 "Access denied" aaye to escalating penalty sleep (65s → 15min max).
  • Time budget: MAX_RUNTIME_MIN (default 310) ke baad graceful stop; jo symbols
    nahi hue unka purana cached data retain hota hai aur cache SAVE hota hai
    (cancel hone se kaam waste nahi hota). Agle din automatically resume.
  • Pehle wala logic as-is: RATE_LIMIT_SLEEP, proactive session refresh,
    consecutive-failure guard + batch retry, session-error refresh.

GitHub Secrets required:
  ANGELONE_CLIENT_ID | ANGELONE_API_KEY | ANGELONE_PASSWORD | ANGELONE_TOTP_SECRET
"""

import collections
import json
import os
import sys
import time
from datetime import date, datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import requests
from dateutil.relativedelta import relativedelta

try:
    from SmartApi import SmartConnect
    import pyotp
except ImportError:
    print("ERROR: SmartApi/pyotp not installed. pip install smartapi-python pyotp", flush=True)
    sys.exit(1)

from cache_rolling import save_rolling_cache, MAX_CACHED_DAYS

# ══════════════════════════════════════════════════════════════
# CONFIG
# ══════════════════════════════════════════════════════════════
CACHE_DIR      = Path("cache_angelone")
RECENT_MONTHS  = 40
EXTRA_SYMBOLS  = ["GOLDBEES.NS", "SILVERBEES.NS"]
NSE_EQUITY_URL = "https://archives.nseindia.com/content/equities/EQUITY_L.csv"
GITHUB_BASE    = "https://raw.githubusercontent.com/prayan2702/Streamlit_Momn_v13_Cached_DB/refs/heads/main"

MAX_DAYS_PER_CALL      = 2000
RATE_LIMIT_SLEEP       = 0.34
SESSION_REFRESH_EVERY  = 200
CONSECUTIVE_FAIL_LIMIT = 10

# ── Angel One docs: getCandleData = 2/sec, 40/min, 2000/hr (per client code) ──
DOC_LIMIT_PER_SEC   = 2
DOC_LIMIT_PER_MIN   = 40
DOC_LIMIT_PER_HOUR  = 2000
SAFE_MIN_CALL_GAP   = 0.55     # >= 0.55s gap  => max 2 calls in any 1s window
SAFE_PER_MIN        = 32       # docs: 40 (practical: server ~35/min par 403 de raha tha)
SAFE_PER_HOUR       = 1900     # docs: 2000
RATE_PENALTY_BASE   = 65       # sec, pehla 403 jab hamari apni volume zyada ho (per-minute window clear)
RATE_PENALTY_EXTERNAL = 15     # sec, 403 jab hamari apni volume kam ho (external contention)
RATE_PENALTY_MAX    = 900      # sec, escalation cap

# ── Incremental mode ──
INC_OVERLAP_DAYS = 10          # last true candle se itne din peeche se fetch
ADJ_TOLERANCE    = 0.005       # overlap close 0.5% se zyada alag => split/bonus adjustment
FORCE_FULL       = os.environ.get("FORCE_FULL_REBUILD", "0").strip().lower() in ("1", "true", "yes")
MAX_RUNTIME_MIN  = float(os.environ.get("MAX_RUNTIME_MIN", "310") or 310)

SCRIPMASTER_URL = (
    "https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json"
)


# ══════════════════════════════════════════════════════════════
# LOGGING
# ══════════════════════════════════════════════════════════════
def log(msg: str):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)

def _mask(s: str) -> str:
    if not s:
        return "***"
    return s[:4] + "*" * max(0, len(s) - 6) + s[-2:]


# ══════════════════════════════════════════════════════════════
# RATE LIMITER  (Angel One docs: getCandleData 2/s, 40/min, 2000/hr)
# ══════════════════════════════════════════════════════════════
class RateLimiter:
    """Sliding-window limiter. Har getCandleData call se pehle wait() call hota hai."""

    def __init__(self, min_gap: float, per_min: int, per_hour: int):
        self.min_gap       = min_gap
        self.per_min       = per_min
        self.per_hour      = per_hour
        self.calls         = collections.deque()   # monotonic timestamps (last 1 hr)
        self.blocked_until = 0.0
        self.strikes       = 0
        self.total_calls   = 0
        self.total_403     = 0

    def wait(self):
        while True:
            now = time.monotonic()
            while self.calls and now - self.calls[0] >= 3600:
                self.calls.popleft()

            need = 0.0
            if self.blocked_until > now:
                need = self.blocked_until - now
            if self.calls:
                need = max(need, self.min_gap - (now - self.calls[-1]))
            if len(self.calls) >= self.per_min:
                need = max(need, 60 - (now - self.calls[-self.per_min]) + 0.2)
            if len(self.calls) >= self.per_hour:
                need = max(need, 3600 - (now - self.calls[0]) + 0.5)

            if need <= 0:
                self.calls.append(now)
                self.total_calls += 1
                return

            if need >= 30:
                last_min = sum(1 for t in reversed(self.calls) if now - t < 60)
                log(f"  ⏳ Rate limiter: {need:.0f}s wait "
                    f"({last_min}/min, {len(self.calls)}/hr, docs cap {DOC_LIMIT_PER_MIN}/min · {DOC_LIMIT_PER_HOUR}/hr)")
            time.sleep(need)

    def ok(self):
        self.strikes = 0

    def penalize(self, reason: str = ""):
        """
        403 / Access denied aaya — backoff.
        Agar hamari apni last-60s volume kam hai (<20 calls) to error EXTERNAL contention ka hai
        (shared gateway / koi aur app) — tab chhota backoff (15s base), warna docs-window wala 65s base.
        """
        now = time.monotonic()
        own_last_min = sum(1 for t in self.calls if now - t < 60)
        last_hr      = sum(1 for t in self.calls if now - t < 3600)
        external     = own_last_min < 20

        self.strikes   += 1
        self.total_403 += 1
        base = RATE_PENALTY_EXTERNAL if external else RATE_PENALTY_BASE
        secs = min(base * (2 ** (self.strikes - 1)), RATE_PENALTY_MAX)
        self.blocked_until = max(self.blocked_until, now + secs)
        kind = "EXTERNAL (apni volume kam)" if external else "own-volume"
        log(f"  🚫 403 [{kind}: {own_last_min}/min, {last_hr}/hr] — backing off {secs}s (strike {self.strikes})")
        log(f"     RAW ERROR: {str(reason)[:200]!r}")
        if self.strikes >= 6 and last_hr < 50:
            raise SystemExit("ABORT: 6 consecutive 403 with near-zero own usage — baad mein dobara chalao.")


LIMITER = RateLimiter(SAFE_MIN_CALL_GAP, SAFE_PER_MIN, SAFE_PER_HOUR)

_RATE_ERR_SPECIFIC = ("exceeding access rate", "access denied", "too many", "rate limit", "403", "throttl")

def _looks_rate_limited(text: str) -> bool:
    t = (text or "").lower()
    return any(k in t for k in _RATE_ERR_SPECIFIC)


# ══════════════════════════════════════════════════════════════
# AUTH
# ══════════════════════════════════════════════════════════════
def get_angelone_client():
    client_id   = os.environ.get("ANGELONE_CLIENT_ID",   "").strip()
    api_key     = os.environ.get("ANGELONE_API_KEY",     "").strip()
    password    = os.environ.get("ANGELONE_PASSWORD",    "").strip()
    totp_secret = os.environ.get("ANGELONE_TOTP_SECRET", "").strip()

    for var, val in [
        ("ANGELONE_CLIENT_ID",   client_id),
        ("ANGELONE_API_KEY",     api_key),
        ("ANGELONE_PASSWORD",    password),
        ("ANGELONE_TOTP_SECRET", totp_secret),
    ]:
        if not val:
            raise RuntimeError(f"Missing GitHub Secret: {var}")

    log(f"  Client ID: {_mask(client_id)} | API Key: {_mask(api_key)}")

    creds = {
        "api_key":     api_key,
        "client_id":   client_id,
        "password":    password,
        "totp_secret": totp_secret,
    }

    try:
        smart_api = SmartConnect(api_key=api_key)
        totp_val  = pyotp.TOTP(totp_secret).now()
        data      = smart_api.generateSession(client_id, password, totp_val)
        if data.get("status") is False:
            raise ValueError(f"SmartAPI session failed: {data.get('message', 'Unknown error')}")
        log("  Angel One session created ✅")
        return smart_api, creds
    except Exception as e:
        raise RuntimeError(f"Angel One auth failed: {e}") from None


def _refresh_session(creds: dict):
    log("  Refreshing Angel One session...")
    try:
        smart_api = SmartConnect(api_key=creds["api_key"])
        totp_val  = pyotp.TOTP(creds["totp_secret"]).now()
        data      = smart_api.generateSession(creds["client_id"], creds["password"], totp_val)
        if data.get("status") is False:
            raise ValueError(data.get("message", "session refresh failed"))
        log("  Session refreshed ✅")
        return smart_api
    except Exception as e:
        raise RuntimeError(f"Session refresh failed: {e}") from None


# ══════════════════════════════════════════════════════════════
# SYMBOL LOADING
# ══════════════════════════════════════════════════════════════
def load_symbols() -> list:
    log("Downloading EQUITY_L.csv from NSE...")
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/124.0",
        "Referer":    "https://www.nseindia.com/",
        "Accept":     "text/html,*/*",
    }
    try:
        import io as _io
        session = requests.Session()
        session.get("https://www.nseindia.com", headers=headers, timeout=15)
        time.sleep(1)
        resp = session.get(NSE_EQUITY_URL, headers=headers, timeout=30)
        resp.raise_for_status()

        df = pd.read_csv(_io.StringIO(resp.text), skipinitialspace=True)
        df.columns = [c.strip() for c in df.columns]
        if "SERIES" in df.columns:
            df = df[df["SERIES"].str.strip() == "EQ"].copy()
        df["SYMBOL"] = df["SYMBOL"].str.strip().str.upper()
        symbols = (df["SYMBOL"] + ".NS").tolist()
        df.to_csv(CACHE_DIR / "EQUITY_L.csv", index=False)
        log(f"  NSE EQUITY_L.csv: {len(symbols):,} EQ stocks")

    except Exception as e:
        log(f"  NSE download failed ({e}) — GitHub fallback...")
        try:
            df_gh   = pd.read_csv(f"{GITHUB_BASE}/NSE_EQ_ALL.csv")
            symbols = (df_gh["Symbol"].astype(str).str.strip() + ".NS").tolist()
            log(f"  GitHub fallback: {len(symbols):,} symbols")
        except Exception as e2:
            raise RuntimeError(f"Symbol load failed: {e2}") from None

    for s in EXTRA_SYMBOLS:
        if s not in symbols:
            symbols.append(s)
    log(f"  Total: {len(symbols):,} (+ GOLDBEES & SILVERBEES)")
    return symbols


# ══════════════════════════════════════════════════════════════
# INSTRUMENT MAP
# ══════════════════════════════════════════════════════════════
def load_instrument_map() -> dict:
    log("Loading Angel One scripmaster (NSE EQ instruments)...")
    try:
        resp = requests.get(SCRIPMASTER_URL, timeout=30)
        resp.raise_for_status()
        data = resp.json()
        df   = pd.DataFrame(data)

        mask = (
            (df["exch_seg"].str.upper() == "NSE") &
            (df["instrumenttype"].str.upper().isin(["", "EQ", "-"]) |
             df["symbol"].str.upper().str.endswith("-EQ"))
        )
        df_nse = df[mask].copy()
        df_nse["tradingsymbol"] = df_nse["symbol"].str.upper().str.replace("-EQ", "", regex=False)
        mapping = dict(zip(df_nse["tradingsymbol"], df_nse["token"].astype(str)))
        log(f"  {len(mapping):,} NSE EQ instruments loaded")
        return mapping

    except Exception as e:
        raise RuntimeError(f"Scripmaster load failed: {e}") from None


def _get_token(symbol: str, instrument_map: dict) -> str | None:
    clean = symbol.replace(".NS", "").replace(".BO", "").upper().strip()
    return instrument_map.get(clean)


# ══════════════════════════════════════════════════════════════
# DATE RANGE CHUNKS (2000-day windows)
# ══════════════════════════════════════════════════════════════
def get_date_ranges(
    start_str : str = "2000-01-01",
    max_days  : int = MAX_DAYS_PER_CALL,
) -> list[tuple[str, str]]:
    """
    2000-01-01 se aaj tak ke liye 2000-day chunks banao.
    FIXED: upper bound = today + 1 day taaki last chunk mein today guaranteed ho.
    """
    ranges  = []
    current = datetime.strptime(start_str, "%Y-%m-%d").date()
    upper_bound = date.today() + timedelta(days=1)

    while current <= upper_bound:
        end_d = min(current + timedelta(days=max_days - 1), upper_bound)
        ranges.append((current.strftime("%Y-%m-%d"), end_d.strftime("%Y-%m-%d")))
        current = end_d + timedelta(days=1)

    return ranges


# ══════════════════════════════════════════════════════════════
# SINGLE FETCH (one symbol, one 2000-day chunk)
# ══════════════════════════════════════════════════════════════
def _fetch_one_chunk(
    smart_api : SmartConnect,
    token     : str,
    from_date : str,
    to_date   : str,
    retries   : int = 3,
) -> pd.DataFrame | None:
    """
    Ek (<=2000-day) chunk ka daily candle data fetch karo.
    Returns:
      DataFrame (non-empty) → data mila
      DataFrame (empty)     → API ne success diya par is range mein candles hain hi nahi (confirmed empty)
      None                  → failure / unknown (rate limit, error, no response)
    """
    historic_param = {
        "exchange":    "NSE",
        "symboltoken": token,
        "interval":    "ONE_DAY",
        "fromdate":    f"{from_date} 09:15",
        "todate":      f"{to_date} 15:30",
    }
    delay = 1.0

    _RATE_LIMIT_KEYWORDS = ("rate", "limit", "exceed", "too many", "throttl", "access denied", "session")
    _SESSION_KEYWORDS    = ("invalid token", "session", "auth", "unauthorized", "expired")

    for attempt in range(retries):
        try:
            LIMITER.wait()                      # ← docs-based pacing (2/s, 40/min, 2000/hr)
            resp = smart_api.getCandleData(historic_param)

            if not resp or resp.get("status") is False:
                err = resp.get("message", "No data") if resp else "No response"
                _err_lower = err.lower()
                if any(kw in _err_lower for kw in _SESSION_KEYWORDS):
                    raise ValueError(f"Session error: {err}")
                if any(kw in _err_lower for kw in _RATE_LIMIT_KEYWORDS):
                    LIMITER.penalize(f"status=False message={err!r} errorcode={resp.get('errorcode') if resp else None}")
                    time.sleep(delay * (2 ** attempt))
                    continue
                return None

            LIMITER.ok()
            raw_data = resp.get("data", [])
            if not raw_data:
                # status True + empty list = is range mein candles nahi (confirmed empty)
                return pd.DataFrame() if resp.get("status") is True else None

            columns = ['timestamp', 'open', 'high', 'low', 'close', 'volume']
            df = pd.DataFrame(raw_data, columns=columns)
            df['timestamp'] = pd.to_datetime(df['timestamp']).dt.tz_localize(None)
            df = df.set_index('timestamp').sort_index()
            return df[['open', 'high', 'low', 'close', 'volume']]

        except ValueError:
            raise
        except Exception as e:
            if _looks_rate_limited(str(e)):
                LIMITER.penalize(f"{type(e).__name__}: {e}")
            if attempt == retries - 1:
                return None
            time.sleep(delay * (2 ** attempt))

    return None


# ══════════════════════════════════════════════════════════════
# PREVIOUS CACHE LOADER (incremental mode ke liye)
# ══════════════════════════════════════════════════════════════
def _load_df(path: Path) -> pd.DataFrame:
    df = pd.read_parquet(path)
    df.index = pd.to_datetime(df.index)
    df = df.sort_index()
    return df.loc[:, ~df.columns.duplicated()]


def load_prev_cache() -> dict | None:
    """
    Latest dated cache dir (cache_index.json["latest"]) load karo.
    Returns None agar cache nahi / corrupt — tab full mode chalega.
    """
    idx_path = CACHE_DIR / "cache_index.json"
    if not idx_path.exists():
        log("  Previous cache: cache_index.json nahi mila → FULL mode")
        return None
    try:
        idx    = json.loads(idx_path.read_text())
        latest = idx.get("latest") or (sorted(idx.get("dates", [])) or [None])[-1]
        if not latest:
            log("  Previous cache: index empty → FULL mode")
            return None
        d = CACHE_DIR / latest

        close = _load_df(d / "close.parquet")
        high  = _load_df(d / "high.parquet")
        vol   = _load_df(d / "volume.parquet")

        ath_raw = pd.read_parquet(d / "ath.parquet")
        if isinstance(ath_raw, pd.Series):
            ath_raw = ath_raw.to_frame("ATH")
        # symbols index mein hone chahiye; nahi hain to string column ko index banao
        if not all(isinstance(x, str) for x in ath_raw.index[:5]):
            str_cols = [c for c in ath_raw.columns if ath_raw[c].dtype == object]
            if str_cols:
                ath_raw = ath_raw.set_index(str_cols[0])
        num_cols = [c for c in ath_raw.columns if pd.api.types.is_numeric_dtype(ath_raw[c])]
        col = "ATH" if "ATH" in ath_raw.columns else (num_cols[0] if num_cols else None)
        if col is None:
            raise ValueError("ath.parquet mein numeric ATH column nahi mila")
        ath = ath_raw[col].astype(float)
        ath = ath[~ath.index.duplicated(keep="last")]

        cols = [c for c in close.columns if c in high.columns and c in vol.columns]
        if len(set(ath.index) & set(cols)) < 0.5 * max(len(cols), 1):
            raise ValueError("ath.parquet symbols close.parquet se match nahi karte")

        # true last candle per symbol (high.parquet ffill nahi hota → NaN = candle nahi)
        last_true = {}
        for c in cols:
            lv = high[c].last_valid_index()
            if lv is not None:
                last_true[c] = pd.Timestamp(lv)

        log(f"  Previous cache loaded: {latest} | {len(cols):,} symbols | "
            f"last date {close.index.max().date()} → INCREMENTAL mode")
        return {"dir": latest, "close": close, "high": high, "vol": vol,
                "ath": ath, "last_true": last_true}
    except Exception as e:
        log(f"  Previous cache load failed ({e}) → FULL mode")
        return None


def _prev_true(prev: dict, sym: str):
    """Prev cache ke sirf asli candle wale rows (ffilled tail hata ke)."""
    mask = prev["high"][sym].notna()
    return prev["close"][sym][mask], prev["high"][sym][mask], prev["vol"][sym][mask]


def _overlay(old: pd.Series, new: pd.Series) -> pd.Series:
    """old + new; overlapping dates pe new jeetta hai."""
    s = pd.concat([old[~old.index.isin(new.index)], new]).sort_index()
    return s[~s.index.duplicated(keep="last")]


def _put_recent(close_map, high_map, vol_map, sym, c, h, v, start_recent):
    c_r = c[c.index >= start_recent]
    if c_r.empty:
        return
    idx = pd.to_datetime(c_r.index)
    close_map[sym] = pd.Series(c_r.values, index=idx)
    high_map[sym]  = pd.Series(h.reindex(c_r.index).values, index=idx)
    vol_map[sym]   = pd.Series(v.reindex(c_r.index).values, index=idx)


def _retain_prev(prev, symbols, ath_dict, close_map, high_map, vol_map, start_recent) -> int:
    """
    Jo symbols is run mein fresh update nahi hue (unchanged / failed / time-skipped)
    unka purana cached data retain karo — taaki cache mein symbol gayab na ho.
    """
    if prev is None:
        return 0
    n = 0
    for sym in symbols:
        if sym in ath_dict or sym not in prev["ath"].index:
            continue
        a = prev["ath"][sym]
        if pd.isna(a):
            continue
        ath_dict[sym] = float(a)
        if sym in prev["last_true"]:
            c, h, v = _prev_true(prev, sym)
            _put_recent(close_map, high_map, vol_map, sym, c, h, v, start_recent)
        n += 1
    return n


# ══════════════════════════════════════════════════════════════
# SEQUENTIAL BULK FETCH
# ══════════════════════════════════════════════════════════════
def fetch_all_sequential(
    symbols        : list,
    instrument_map : dict,
    smart_api,
    date_ranges    : list,
    end_date       : datetime,
    creds          : dict | None = None,
    prev           : dict | None = None,
    deadline       : float | None = None,
) -> tuple[dict, dict, dict, dict, list, dict]:

    start_recent     = end_date - relativedelta(months=RECENT_MONTHS)
    not_found        = 0
    ath_dict         = {}
    close_map        = {}
    high_map         = {}
    vol_map          = {}
    failed           = []
    consecutive_fail = 0
    t0               = time.monotonic()
    stats            = {"inc_ok": 0, "full_ok": 0, "unchanged": 0,
                        "adjusted_refetch": 0, "time_skipped": 0, "second_chance_ok": 0}

    full_ranges = list(reversed(date_ranges))           # newest-first (early-stop ke liye)
    to_str      = (date.today() + timedelta(days=1)).strftime("%Y-%m-%d")
    min_from    = pd.Timestamp(date.today()) - pd.Timedelta(days=MAX_DAYS_PER_CALL - 100)

    def _plan(sym):
        """('inc', [(from,to)]) agar prev data se update ho sakta hai, warna ('full', ranges)."""
        if prev is not None and not FORCE_FULL and sym in prev["ath"].index \
                and not pd.isna(prev["ath"][sym]) and sym in prev["last_true"]:
            from_ts = max(prev["last_true"][sym] - pd.Timedelta(days=INC_OVERLAP_DAYS), min_from)
            return "inc", [(from_ts.strftime("%Y-%m-%d"), to_str)]
        return "full", full_ranges

    # incremental symbols pehle (sasta + cache fresh), full wale baad mein
    symbols = sorted(symbols, key=lambda s: 0 if _plan(s)[0] == "inc" else 1)
    total   = len(symbols)

    def _fetch_chunks(api, token, ranges, early_stop):
        chunks, saw_empty, saw_fail = [], False, False
        for from_d, to_d in ranges:
            try:
                df = _fetch_one_chunk(api, token, from_d, to_d)
            except ValueError:
                raise
            except Exception:
                df = None
            if df is None:
                saw_fail = True
            elif df.empty:
                saw_empty = True
                if early_stop and chunks:
                    break          # confirmed empty after data → listing se pehle ka data nahi
            else:
                chunks.append(df)
            time.sleep(RATE_LIMIT_SLEEP)
        return chunks, (not chunks and saw_empty and not saw_fail)

    def _store(sym, chunks, mode):
        merged = pd.concat(chunks).sort_index()
        merged = merged[~merged.index.duplicated(keep="last")]
        new_c, new_h = merged["close"], merged["high"]
        new_v        = merged["close"] * merged["volume"]

        if mode == "full":
            ath_dict[sym] = float(new_h.max())
            c, h, v = new_c, new_h, new_v
        else:
            pc, ph, pv = _prev_true(prev, sym)
            common = merged.index.intersection(pc.index)
            if len(common):
                rel = (new_c.loc[common] / pc.loc[common] - 1).abs()
                if int((rel > ADJ_TOLERANCE).sum()) >= min(2, len(common)):
                    return "adjusted"          # split/bonus → purana data stale
            ath_dict[sym] = float(np.nanmax([prev["ath"][sym], new_h.max()]))
            c, h, v = _overlay(pc, new_c), _overlay(ph, new_h), _overlay(pv, new_v)

        _put_recent(close_map, high_map, vol_map, sym, c, h, v, start_recent)
        return "ok"

    def _process(sym, token, api):
        """Returns 'ok' | 'unchanged' | 'fail'. ValueError = session error (caller handle)."""
        mode, ranges = _plan(sym)
        chunks, confirmed_empty = _fetch_chunks(api, token, ranges, early_stop=(mode == "full"))

        if mode == "inc":
            if chunks:
                if _store(sym, chunks, "inc") == "adjusted":
                    stats["adjusted_refetch"] += 1
                    log(f"  🔁 {sym}: price adjustment detected → full re-fetch")
                    chunks, _ = _fetch_chunks(api, token, full_ranges, early_stop=True)
                    if chunks:
                        _store(sym, chunks, "full")
                        stats["full_ok"] += 1
                        return "ok"
                    return "fail"
                stats["inc_ok"] += 1
                return "ok"
            if confirmed_empty:                 # halted / no new candles — prev data valid
                stats["unchanged"] += 1
                return "unchanged"
            return "fail"

        if chunks:
            _store(sym, chunks, "full")
            stats["full_ok"] += 1
            return "ok"
        return "fail"

    time_up = False
    for i, sym in enumerate(symbols):

        # ── Time budget (graceful stop → cache phir bhi save hoga) ──
        if deadline is not None and time.monotonic() > deadline:
            rest = symbols[i:]
            stats["time_skipped"] = len(rest)
            failed.extend(rest)
            time_up = True
            log(f"  ⏱️  Time budget reached at [{i}/{total}] — {len(rest)} symbols skip "
                f"(purana cached data retain hoga, agle run mein resume)")
            break

        # ── Proactive session refresh ─────────────────────────
        if i > 0 and i % SESSION_REFRESH_EVERY == 0 and creds:
            log(f"  Proactive session refresh at [{i}/{total}]...")
            try:
                smart_api = _refresh_session(creds)
            except RuntimeError as e:
                log(f"  ❌ Session refresh failed: {e}")

        token = _get_token(sym, instrument_map)
        if not token:
            not_found += 1
            failed.append(sym)
        else:
            try:
                res = _process(sym, token, smart_api)
            except ValueError:
                res = "fail"
                if creds:
                    log(f"  Session error at [{i+1}/{total}] — refreshing...")
                    try:
                        smart_api        = _refresh_session(creds)
                        consecutive_fail = 0
                        try:
                            res = _process(sym, token, smart_api)
                        except Exception:
                            res = "fail"
                    except RuntimeError as e:
                        log(f"  ❌ {e}")

            if res in ("ok", "unchanged"):
                consecutive_fail = 0
            else:
                failed.append(sym)
                consecutive_fail += 1

                if consecutive_fail >= CONSECUTIVE_FAIL_LIMIT and creds:
                    log(
                        f"  ⚠️  {consecutive_fail} consecutive failures at [{i+1}/{total}] "
                        f"— refreshing session + retrying batch..."
                    )
                    retry_batch = failed[-consecutive_fail:]
                    del failed[-consecutive_fail:]

                    try:
                        smart_api        = _refresh_session(creds)
                        consecutive_fail = 0
                        retried_ok       = 0

                        for r_sym in retry_batch:
                            r_token = _get_token(r_sym, instrument_map)
                            if not r_token:
                                failed.append(r_sym)
                                continue
                            try:
                                r_res = _process(r_sym, r_token, smart_api)
                            except Exception:
                                r_res = "fail"
                            if r_res in ("ok", "unchanged"):
                                retried_ok += 1
                            else:
                                failed.append(r_sym)

                        log(f"  ✅ Retry complete: {retried_ok}/{len(retry_batch)} recovered")

                    except RuntimeError as e:
                        log(f"  ❌ {e} — {len(retry_batch)} symbols permanently failed")
                        failed.extend(retry_batch)
                        break

        if i % 50 == 0 or i == total - 1:
            elapsed   = time.monotonic() - t0
            remaining = (total - i - 1) * (elapsed / max(i + 1, 1))
            log(
                f"  [{i+1}/{total}] {int((i+1)/total*100)}% | "
                f"✅ {len(ath_dict) + stats['unchanged']} fetched | "
                f"❌ {len(failed) - not_found} failed | "
                f"🔍 {not_found} not in master | "
                f"📡 {LIMITER.total_calls} calls | "
                f"ETA: {remaining/60:.1f}min"
            )

    # ── Second chance: failed symbols (time bacha ho to) ──────
    if not time_up and creds:
        cands = [s for s in failed if _get_token(s, instrument_map)]
        if cands and (deadline is None or deadline - time.monotonic() > 600):
            log(f"  🔁 Second-chance pass: {len(cands)} failed symbols...")
            try:
                smart_api = _refresh_session(creds)
                for s in cands:
                    if deadline is not None and time.monotonic() > deadline:
                        break
                    try:
                        r_res = _process(s, _get_token(s, instrument_map), smart_api)
                    except Exception:
                        r_res = "fail"
                    if r_res in ("ok", "unchanged"):
                        failed.remove(s)
                        stats["second_chance_ok"] += 1
                log(f"  ✅ Second-chance recovered: {stats['second_chance_ok']}/{len(cands)}")
            except RuntimeError as e:
                log(f"  ❌ Second-chance skipped: {e}")

    log(
        f"Fetch complete: {len(ath_dict) + stats['unchanged']}/{total} | "
        f"Not in master: {not_found} | "
        f"Failed: {len(failed) - not_found} | "
        f"API calls: {LIMITER.total_calls} (403s: {LIMITER.total_403}) | "
        f"Time: {(time.monotonic()-t0)/60:.1f}min"
    )
    return ath_dict, close_map, high_map, vol_map, failed, stats


def verify_data_freshness(close: pd.DataFrame, today: date) -> bool:
    if close.empty:
        return False
    last_date = close.index[-1].date()
    log(f"  Last date in cache : {last_date}")
    log(f"  Today's date       : {today}")
    if last_date >= today:
        log(f"  ✅ TODAY'S DATA CONFIRMED in cache ({last_date})")
        return True
    else:
        log(f"  ⚠️  Today's data ({today}) NOT in cache — last: {last_date}")
        log(f"     Possible reason: holiday/weekend, or Angel One data delay")
        return False


# ══════════════════════════════════════════════════════════════
# MAIN
# ══════════════════════════════════════════════════════════════
def build_cache():
    log("=" * 58)
    log("MOMN CACHE BUILDER — ANGEL ONE VERSION")
    log(f"Rolling cache: max {MAX_CACHED_DAYS} days stored")
    log("=" * 58)
    CACHE_DIR.mkdir(exist_ok=True)
    t_total = time.monotonic()

    # 1. Auth
    log("Authenticating with Angel One SmartAPI...")
    smart_api, creds = get_angelone_client()

    # 2. Symbols
    symbols = load_symbols()

    # 3. Instrument map
    instrument_map = load_instrument_map()

    # 3b. Previous cache (incremental mode)
    prev = None if FORCE_FULL else load_prev_cache()
    if FORCE_FULL:
        log("FORCE_FULL_REBUILD=1 → FULL mode (prev cache ignore)")
    deadline = t_total + MAX_RUNTIME_MIN * 60
    log(f"Time budget        : {MAX_RUNTIME_MIN:.0f} min (graceful stop + save)")
    log(f"Rate limiter       : {SAFE_MIN_CALL_GAP}s gap · {SAFE_PER_MIN}/min · {SAFE_PER_HOUR}/hr "
        f"(docs: {DOC_LIMIT_PER_SEC}/s · {DOC_LIMIT_PER_MIN}/min · {DOC_LIMIT_PER_HOUR}/hr)")

    # 4. Date ranges
    today      = date.today()
    today_str  = today.strftime("%Y-%m-%d")
    end_date   = datetime.combine(today, datetime.min.time())

    date_ranges = get_date_ranges("2000-01-01", MAX_DAYS_PER_CALL)
    last_chunk  = date_ranges[-1]

    log(f"Today              : {today_str}")
    log(f"Last chunk range   : {last_chunk[0]} → {last_chunk[1]} 15:30 (includes today)")
    log(f"Date chunks        : {len(date_ranges)} total")
    for r in date_ranges:
        log(f"  {r[0]} → {r[1]}")
    n_inc  = sum(1 for s in symbols if prev is not None and s in prev["last_true"] and s in prev["ath"].index)
    n_full = len(symbols) - n_inc
    est    = n_inc + n_full * len(date_ranges)
    log(f"Symbols            : {n_inc} incremental (1 call) + {n_full} full (≤{len(date_ranges)} calls)")
    log(f"Total API calls (est): ~{est:,}  → ~{est/SAFE_PER_HOUR:.1f} hr at {SAFE_PER_HOUR}/hr")

    # 5. Fetch
    ath_dict, close_map, high_map, vol_map, failed, fstats = fetch_all_sequential(
        symbols, instrument_map, smart_api, date_ranges, end_date, creds=creds,
        prev=prev, deadline=deadline,
    )
    fresh_count = len(ath_dict)

    # Fresh update na hue symbols (unchanged/failed/skipped) → purana cached data retain
    start_recent_ = end_date - relativedelta(months=RECENT_MONTHS)
    retained = _retain_prev(prev, symbols, ath_dict, close_map, high_map, vol_map, start_recent_)
    stale    = max(retained - fstats["unchanged"], 0)
    log(f"  Retained from previous cache: {retained} (unchanged: {fstats['unchanged']}, stale/failed: {stale})")

    # 6. Assemble DataFrames
    log("Assembling DataFrames...")
    start_recent = end_date - relativedelta(months=RECENT_MONTHS)

    def _make_df(data_map):
        if not data_map:
            return pd.DataFrame()
        df = pd.DataFrame(data_map)
        df = df.sort_index()
        df = df.dropna(how="all")
        return df.loc[:, ~df.columns.duplicated()]

    close  = _make_df(close_map)
    high   = _make_df(high_map)
    volume = _make_df(vol_map)
    ath_df = pd.Series(ath_dict, name="ATH", dtype=float).to_frame()

    log(f"  close: {close.shape} | high: {high.shape} | vol: {volume.shape} | ath: {ath_df.shape}")

    if close.empty:
        log("ERROR: close DataFrame empty")
        sys.exit(1)

    close  = close.sort_index().dropna(how="all").ffill()
    volume = volume.sort_index().dropna(how="all").ffill()
    high   = high.sort_index()

    # 7. Freshness check
    log("Verifying data freshness...")
    today_present      = verify_data_freshness(close, today)
    last_date_in_cache = close.index[-1].date() if not close.empty else None

    # 8. Build meta
    total_min = (time.monotonic() - t_total) / 60
    meta = {
        "build_date"          : today_str,
        "build_time_utc"      : datetime.utcnow().strftime("%H:%M:%S"),
        "build_duration_min"  : round(total_min, 1),
        "symbols_total"       : len(symbols),
        "symbols_fetched"     : fresh_count + fstats["unchanged"],
        "symbols_fresh"       : fresh_count,
        "symbols_unchanged"   : fstats["unchanged"],
        "symbols_stale_retained": stale,
        "symbols_in_cache"    : len(ath_dict),
        "build_mode"          : "full" if (prev is None or FORCE_FULL) else "incremental",
        "incremental_ok"      : fstats["inc_ok"],
        "full_ok"             : fstats["full_ok"],
        "adjusted_refetch"    : fstats["adjusted_refetch"],
        "time_skipped"        : fstats["time_skipped"],
        "partial_build"       : fstats["time_skipped"] > 0,
        "symbols_failed"      : len([f for f in failed if _get_token(f, instrument_map)]),
        "not_in_master"       : len([s for s in symbols if not _get_token(s, instrument_map)]),
        "failed_symbols"      : sorted(failed),
        "data_start_full"     : "2000-01-01",
        "data_start_recent"   : start_recent.strftime("%Y-%m-%d"),
        "data_end"            : today_str,
        "last_date_in_cache"  : str(last_date_in_cache),
        "today_data_present"  : today_present,
        "recent_months"       : RECENT_MONTHS,
        "source"              : "Angel One SmartAPI V2 (ONE_DAY candles)",
        "symbol_source"       : "NSE EQUITY_L.csv (direct)",
        "extra_symbols"       : EXTRA_SYMBOLS,
        "chunks_per_symbol"   : len(date_ranges),
        "max_days_per_chunk"  : MAX_DAYS_PER_CALL,
        "date_ranges"         : date_ranges,
        "last_chunk_todate"   : f"{last_chunk[1]} 15:30",
        "total_api_calls"     : LIMITER.total_calls,
        "rate_limit_403"      : LIMITER.total_403,
        "rate_limit"          : f"docs getCandleData {DOC_LIMIT_PER_SEC}/s {DOC_LIMIT_PER_MIN}/min {DOC_LIMIT_PER_HOUR}/hr; "
                                f"enforced gap {SAFE_MIN_CALL_GAP}s, {SAFE_PER_MIN}/min, {SAFE_PER_HOUR}/hr",
        "close_shape"         : list(close.shape),
        "high_shape"          : list(high.shape),
        "volume_shape"        : list(volume.shape),
        "ath_count"           : len(ath_df),
    }

    # 9. Rolling dated cache save
    available_dates = save_rolling_cache(
        CACHE_DIR, today_str, close, high, volume, ath_df, meta, log
    )

    log("=" * 58)
    log("✅ ANGEL ONE CACHE BUILD COMPLETE")
    log(f"   Symbols       : {meta['symbols_fetched']}/{meta['symbols_total']} fetched")
    log(f"   Mode          : {meta['build_mode']} | fresh {fresh_count} | unchanged {fstats['unchanged']} | stale {stale}")
    log(f"   API calls     : {meta['total_api_calls']:,} (403s: {meta['rate_limit_403']})")
    if meta["partial_build"]:
        log(f"   ⚠️  PARTIAL   : {meta['time_skipped']} symbols time budget ki wajah se skip hue")
    log(f"   Last date     : {last_date_in_cache}")
    log(f"   Today present : {'✅ YES' if today_present else '⚠️  NO (holiday/weekend?)'}")
    log(f"   Cached dates  : {available_dates}")
    log(f"   Time          : {total_min:.1f} min")
    log("=" * 58)


if __name__ == "__main__":
    build_cache()
