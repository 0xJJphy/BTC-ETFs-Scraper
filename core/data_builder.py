import os
import re
import json
import time
from datetime import datetime, timedelta, date

import numpy as np
import pandas as pd
import yfinance as yf
import holidays

from core.flow_corrections import apply_flow_corrections

# ======================== PATHS / FILES =========================
BASE_DIR        = "./etfs_data"
CSV_DIR         = os.path.join(BASE_DIR, "csv")
JSON_DIR        = os.path.join(BASE_DIR, "json")
FINAL_DIR       = os.path.join(BASE_DIR, "etfs_completo")

OUTPUT_CSV      = os.path.join(CSV_DIR, "cmc_bitcoin_etf_flows_btc.csv")
OUTPUT_JSON     = os.path.join(JSON_DIR, "cmc_bitcoin_etf_flows_btc.json")

COMPLETE_FILE   = os.path.join(FINAL_DIR, "bitcoin_etf_completo.csv")
STRUCT_JSON     = os.path.join(FINAL_DIR, "bitcoin_etf_completo_estructurado.json")

ETF_DIRECT_DIR  = os.getenv("ETF_DIRECT_DIR", CSV_DIR)

# ======================== UTILITIES ===============================
TICKER_MAP = {
    "BTCO": "BTCO",
    "IBIT": "IBIT",
    "BITB": "BITB",
    "GBTC": "GBTC",
    "FBTC": "FBTC.TO",
    "HODL": "HODL",
    "BRRR": "BRRR",
    "EZBC": "EZBC",
    "ARKB": "ARKB",
    "BTCW": "BTCW",
    "BTC":  "BTC",      # Grayscale Bitcoin Mini Trust (US)
    "CHINAAMC":        "9042.HK",
    "BOSERA&HASHKEY":  "9008.HK",
    "HARVEST":         "9439.HK",
    "BTC-PRICE":       "BTC-USD",  # Coinbase pricing via Yahoo Finance
}

US_ETFS = {"BTCO","IBIT","BITB","GBTC","FBTC","HODL","BRRR","EZBC","ARKB","BTCW","BTC"}
HK_ETFS = {"CHINAAMC","BOSERA&HASHKEY","HARVEST"}
ETF_LIST = list(US_ETFS | HK_ETFS)

# ======================== HOLDINGS SEEDS (BTC) ==================
INITIAL_HOLDINGS_BTC = {
    "GBTC": 621_499.0,
    "BTC":  26_935.0
}

# Flags
OVERRIDE_TODAY_NAV = True        # Allow overwriting today's data from dailynav
ESTIMATE_SHARES_FOR_HK = False   # Avoid mixing HKD in shares calculation

# ======================== UTILITIES ===============================
def safe_read_csv(path: str) -> pd.DataFrame:
    """Read a CSV file safely handling potential errors."""
    if not os.path.exists(path):
        return pd.DataFrame()
    try:
        return pd.read_csv(path, low_memory=False)
    except Exception:
        return pd.read_csv(path)

def to_date_str(ts) -> str:
    """Normalize timestamp to YYYY-MM-DD string."""
    return pd.to_datetime(ts, errors="coerce").strftime("%Y-%m-%d")

def market_of_etf(etf: str) -> str:
    """Identify the market (US/HK) for a given ETF."""
    return "HK" if etf in HK_ETFS else "US"

def is_trading_day_market(d: date, market: str) -> bool:
    """Determine if 'd' is a business day in the specified market."""
    if isinstance(d, (pd.Timestamp, datetime)): 
        d = d.date()
    if d.weekday() >= 5:  # Saturday/Sunday
        return False
    if market == "US":
        return d not in holidays.UnitedStates(years=d.year)
    if market == "HK":
        return d not in holidays.HongKong(years=d.year)
    return True

def last_trading_day_before(d: date, market: str) -> date:
    """Go back to find the last trading day in the specified market."""
    if isinstance(d, (pd.Timestamp, datetime)):
        d = d.date()
    cur = d - timedelta(days=1)
    for _ in range(15):  # Max 15 days back
        if is_trading_day_market(cur, market):
            return cur
        cur -= timedelta(days=1)
    return d

def detect_etf_first_flow_date(df: pd.DataFrame, etf: str) -> date:
    """Detect the first date with a valid (non-zero) flow for an ETF."""
    if etf not in df.columns:
        return None
    etf_data = df[(df[etf].notna()) & (df[etf] != 0)]
    if etf_data.empty:
        return None
    first_flow_date = pd.to_datetime(etf_data['date']).min()
    detected_date = first_flow_date.date()
    print(f"[ETF-START] {etf}: First flow detected on {detected_date}")
    return detected_date

def get_etf_active_range(df: pd.DataFrame) -> dict:
    """Detect the active date range for each ETF based on flows."""
    etf_ranges = {}
    for etf in ETF_LIST:
        start_date = detect_etf_first_flow_date(df, etf)
        etf_ranges[etf] = start_date
        if start_date:
            print(f"[ETF-RANGE] {etf}: Active since {start_date}")
        else:
            print(f"[ETF-RANGE] {etf}: No flows detected")
    return etf_ranges

def add_missing_calendar_days(df: pd.DataFrame) -> pd.DataFrame:
    """
    Insert all calendar dates between the minimum date and today.
    Does not fill values; only creates rows for later propagation.
    """
    if df.empty or "date" not in df.columns:
        return df
    
    out = df.copy()
    out["date"] = pd.to_datetime(out["date"], errors="coerce").dt.normalize()
    
    if out["date"].isna().all():
        return df
    
    start = out["date"].min().date()
    end   = max(out["date"].max().date(), datetime.now().date())
    
    print(f"[CALENDAR] Adding missing days from {start} to {end}")
    
    full_idx = pd.date_range(start=start, end=end, freq="D")
    out = (out.set_index("date")
              .reindex(full_idx)
              .rename_axis("date")
              .reset_index())
    
    print(f"[CALENDAR] Expanded DataFrame to {len(out)} rows (full days)")
    return out

# ======================== ETF-DIRECT LOADER ========================
# Removed _detect_etf_from_etfdirect_filename and related functions as they are redundant.
# Raw scraper data now flows directly through the database.

def _parse_date_like(series: pd.Series) -> pd.Series:
    """Parse dates in various formats, including YYYYMMDD."""
    if series.empty:
        return pd.Series(dtype="datetime64[ns]")
        
    s = series.astype(str).str.strip()
    out = pd.Series(pd.NaT, index=series.index, dtype="datetime64[ns]")
    
    # Format YYYYMMDD (8 digits) - main format from your CSVs
    mask8 = s.str.match(r"^\d{8}$")
    if mask8.any():
        try:
            out.loc[mask8] = pd.to_datetime(s.loc[mask8], format="%Y%m%d", errors="coerce")
        except Exception as e:
            print(f"[DATE-PARSE] Error parsing YYYYMMDD format: {e}")
    
    # Other standard formats
    remaining = ~mask8 & s.notna() & (s != 'nan') & (s != 'NaT')
    if remaining.any():
        try:
            out.loc[remaining] = pd.to_datetime(s.loc[remaining], errors="coerce")
        except Exception as e:
            print(f"[DATE-PARSE] Error parsing other formats: {e}")
    
    return out.dt.normalize()

def _to_num(s):
    """Convert a series to numeric, cleaning non-numeric characters."""
    if s is None or len(s) == 0:
        return pd.Series(dtype=float)
    
    clean_s = (pd.Series(s, dtype="object")
               .astype(str)
               .str.replace("\u2014", "", regex=False)     # em dash
               .str.replace("\u2013", "", regex=False)     # en dash  
               .str.replace(",", "", regex=False)          # commas
               .str.strip()                                # spaces
               .replace({"": np.nan, "nan": np.nan, "NaN": np.nan, "None": np.nan}))
    
    try:
        return pd.to_numeric(clean_s, errors="coerce")
    except Exception as e:
        print(f"[NUM-PARSE] Error converting to numeric: {e}")
        return pd.Series([np.nan] * len(s), dtype=float)

# Removed etfdirect loader and override logic.

# ======================== MARKET DATA (YF) ====================
def fetch_history_one(ticker: str, start: date, end: date) -> pd.DataFrame:
    """Fetch historical close and volume data from Yahoo Finance."""
    try:
        tk = yf.Ticker(ticker)
        df = tk.history(start=(start - timedelta(days=3)),
                        end=(end + timedelta(days=2)),
                        auto_adjust=False, actions=False)
        if df is None or df.empty:
            return pd.DataFrame()
        df = df.copy()
        df.index = pd.to_datetime(df.index).tz_localize(None).normalize()
        return df[["Close","Volume"]].rename(columns={"Close":"close","Volume":"volume"})
    except Exception as e:
        print(f"[YF] Error fetching {ticker}: {e}")
        return pd.DataFrame()

def add_btc_close_coinbase(df: pd.DataFrame, limit_from: date = None) -> pd.DataFrame:
    """Add Bitcoin Price from Coinbase (via Yahoo Finance) to the DataFrame."""
    out = df.copy()
    out["date"] = pd.to_datetime(out["date"], errors="coerce").dt.normalize()
    
    if limit_from:
        dmin = limit_from
    else:
        dmin = out["date"].min().date()
        
    dmax = out["date"].max().date()
    print(f"[BTC] Downloading BTC-USD (Coinbase) {dmin}..{dmax}")
    hist = fetch_history_one(TICKER_MAP["BTC-PRICE"], dmin, dmax)
    if "CLOSE-BTC-CB" not in out.columns: out["CLOSE-BTC-CB"] = np.nan
    common = out["date"].isin(hist.index)
    out.loc[common, "CLOSE-BTC-CB"] = hist.loc[out.loc[common, "date"], "close"].values
    return out

# ======================== BTC PRICE AT EACH MARKET'S CLOSE =====
# Fund NAVs are valued with the BTC price at their market's 16:00 close; the
# benchmark rates average the hour before it. Yahoo's daily BTC-USD close is at
# 24:00 UTC: 16 hours after the Hong Kong valuation and 3-4 hours after the US one,
# so NAVs estimated from it drifted about 2% a day in Hong Kong and 0.7% in the US.
# The mean of the 15:00-16:00 hourly bar is within about 0.1% of what the official
# NAVs imply.
MARKET_CLOSE = {"US": ("America/New_York", 16), "HK": ("Asia/Hong_Kong", 16)}
SESSION_DONE_MARGIN = pd.Timedelta(minutes=30)  # closing auction and data delays

def session_closed(d, market: str, now: pd.Timestamp = None) -> bool:
    """True once the market's session of day d has closed."""
    tz, close_hour = MARKET_CLOSE[market]
    now = now if now is not None else pd.Timestamp.now(tz="UTC")
    d = pd.Timestamp(d)
    close = pd.Timestamp(d.year, d.month, d.day, close_hour, tz=tz) + SESSION_DONE_MARGIN
    return now >= close

def fetch_btc_hourly() -> pd.DataFrame:
    """BTC-USD hourly bars (UTC) for the last 730 days, the most Yahoo serves; empty on failure."""
    try:
        h = yf.Ticker(TICKER_MAP["BTC-PRICE"]).history(period="730d", interval="1h", auto_adjust=False)
    except Exception as e:
        print(f"[BTC-CLOSE] Hourly BTC download failed: {e}")
        return pd.DataFrame()
    if h is None or h.empty:
        print("[BTC-CLOSE] Hourly BTC download returned nothing")
        return pd.DataFrame()
    h = h[["Open", "High", "Low", "Close"]].copy()
    h.index = pd.to_datetime(h.index).tz_convert("UTC")
    return h

def _hourly_mean_before_close(hourly: pd.DataFrame, tz: str, close_hour: int,
                              now: pd.Timestamp = None) -> pd.Series:
    """Mean price of the hour before close_hour (local time), per local date."""
    if hourly is None or hourly.empty:
        return pd.Series(dtype=float)
    now = now if now is not None else pd.Timestamp.now(tz="UTC")
    local = hourly.tz_convert(tz)
    bar = local[local.index.hour == close_hour - 1]
    bar = bar[bar.index + pd.Timedelta(hours=1) <= now]  # skip the hour still in progress
    price = bar[["Open", "High", "Low", "Close"]].mean(axis=1)
    price.index = bar.index.tz_localize(None).normalize()
    price = price[~price.index.duplicated(keep="last")]
    return price[price > 0]

def btc_price_at_market_close(df: pd.DataFrame, hourly: pd.DataFrame = None,
                              now: pd.Timestamp = None) -> dict:
    """
    BTC price at each market's close, per date: {"US": DataFrame, "HK": DataFrame},
    each indexed by date with columns price and at_close (True when the price is
    the hourly one at the close).

    Days without an hourly bar (older than 730 days, or the download failed) use
    the daily close nearest the valuation: the same day's (24:00 UTC) for the US,
    the previous day's (00:00 UTC) for Hong Kong.
    """
    daily = pd.Series(pd.to_numeric(df["CLOSE-BTC-CB"], errors="coerce").values,
                      index=pd.to_datetime(df["date"], errors="coerce").dt.normalize())
    daily = daily[daily.index.notna() & daily.notna() & (daily > 0)]
    daily = daily[~daily.index.duplicated(keep="last")].sort_index()
    fallback = {"US": daily, "HK": daily.shift(1, freq="D")}

    refs = {}
    for market, (tz, close_hour) in MARKET_CLOSE.items():
        at_close = _hourly_mean_before_close(hourly, tz, close_hour, now)
        price = at_close.combine_first(fallback[market]).sort_index()
        refs[market] = pd.DataFrame({"price": price, "at_close": price.index.isin(at_close.index)})
        print(f"[BTC-CLOSE] {market}: {len(at_close)} days priced at the {close_hour}:00 close "
              f"({tz}), the rest from the daily close")
    return refs

def add_etf_yf_close_volume(df: pd.DataFrame, limit_from: date = None) -> pd.DataFrame:
    """Add ETF Close and Volume data from Yahoo Finance to the DataFrame."""
    out = df.copy()
    out["date"] = pd.to_datetime(out["date"], errors="coerce").dt.normalize()
    
    if limit_from:
        dmin = limit_from
    else:
        dmin = out["date"].min().date()
        
    dmax = out["date"].max().date()
    for etf in ETF_LIST:
        tkr = TICKER_MAP.get(etf)
        if not tkr: continue
        close_col, vol_col = f"CLOSE-{etf}", f"{etf}-VOLUMEN"
        if close_col not in out.columns: out[close_col] = np.nan
        if vol_col   not in out.columns: out[vol_col]   = np.nan
        print(f"[YF] {etf} ({tkr}) {dmin}..{dmax} -> [DONE]")
        hist = fetch_history_one(tkr, dmin, dmax)
        if hist.empty: continue
        # The bar of a session still open holds a mid-session price, not the close
        # (the 06:00 UTC run is at 14:00 in Hong Kong)
        market = market_of_etf(etf)
        hist = hist[[session_closed(d, market) for d in hist.index]]
        if hist.empty: continue
        mask = out["date"].isin(hist.index)
        # Only fill if missing (to avoid overwriting direct source data)
        fill_close = mask & out[close_col].isna()
        out.loc[fill_close, close_col] = hist.loc[out.loc[fill_close,"date"], "close"].values
        out.loc[mask, vol_col] = hist.loc[out.loc[mask,"date"], "volume"].values
    return out

# ======================== CALCULATIONS WITH PROPAGATION ================
def ensure_all_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Ensure the DataFrame has all required columns for the output."""
    cols = ["date", "Time (UTC)", "Total"] + ETF_LIST
    navs = [f"{e}-NAVSHARE" for e in ETF_LIST]
    closes = ["CLOSE-BTC-CB"] + [f"CLOSE-{e}" for e in ETF_LIST]
    vols = [f"{e}-VOLUMEN" for e in ETF_LIST]
    holds = [f"{e}-HOLDINGS" for e in ETF_LIST]
    shares= [f"{e}-SHARES" for e in ETF_LIST]
    needed = cols + navs + closes + vols + holds + shares
    out = df.copy()
    for c in needed:
        if c not in out.columns: out[c] = np.nan
    return out.reindex(columns=needed)

def first_active_date(df: pd.DataFrame, etf: str):
    """Detect the first day with any data for a given ETF."""
    mask = (
        df[etf].notna() |
        df[f"{etf}-NAVSHARE"].notna()  |
        df[f"CLOSE-{etf}"].notna()|
        df[f"{etf}-SHARES"].notna()
    )
    if not mask.any(): return None
    return pd.to_datetime(df.loc[mask, "date"]).min().normalize()

def calculate_holdings_cumsum_with_seeds(df: pd.DataFrame) -> pd.DataFrame:
    """Calculates holdings as cumsum of flows plus initial seeds."""
    out = df.copy()
    out["date"] = pd.to_datetime(out["date"], errors="coerce").dt.normalize()
    out = out.sort_values("date")

    etf_ranges = get_etf_active_range(out)

    for etf in ETF_LIST:
        flow_col = etf
        hold_col = f"{etf}-HOLDINGS"
        if flow_col not in out.columns:
            out[hold_col] = np.nan
            continue

        start = etf_ranges.get(etf)
        if start is None:
            out[hold_col] = np.nan
            continue

        seed = float(INITIAL_HOLDINGS_BTC.get(etf, 0.0))
        flows = pd.to_numeric(out[flow_col], errors="coerce").fillna(0.0)

        running = None
        vals = []
        for dt, f in zip(out["date"], flows):
            if dt.date() < start:
                vals.append(np.nan)
                continue
            if running is None:
                running = seed + f
            else:
                running += f
            if running < 0: running = 0.0
            vals.append(running)

        out[hold_col] = vals
        print(f"[HOLDINGS] {etf}: Calculated from {start} with seed {seed} BTC")

    return out

def _btc_move_estimate(prev_data, current_close, current_btc_price, current_btc_at_close):
    """
    Previous NAV carried with the BTC move between the two market closes, or None.

    A spot fund's BTC per share is nearly constant (only the fee shrinks it), so its
    NAV follows BTC: on official NAVs this lands within ~0.07% (median). It needs BTC
    priced at both closes; with the daily close (24:00 UTC) it is ~1% off, worse
    than the strategies below. Skipped when the ETF's own price moved very
    differently from BTC (a unit split, or bad data).
    """
    if not (prev_data and current_btc_at_close and prev_data.get('btc_at_close')):
        return None
    prev_nav, prev_btc = prev_data.get('nav'), prev_data.get('btc')
    if not (pd.notna(prev_nav) and prev_nav > 0 and pd.notna(prev_btc) and prev_btc > 0):
        return None
    btc_move = current_btc_price / prev_btc
    prev_close = prev_data.get('close')
    if (pd.notna(current_close) and current_close > 0 and pd.notna(prev_close) and prev_close > 0
            and abs((current_close / prev_close) / btc_move - 1) > 0.2):
        return None
    return prev_nav * btc_move

def _estimate_nav_with_strategies_btc(prev_data, next_data, current_holdings_btc, current_close,
                                      current_btc_price, current_btc_at_close=False):
    """
    Estimate NAV using multiple weighted strategies. current_btc_at_close (and
    prev_data['btc_at_close']) say the BTC price is the hourly one at the market
    close, which enables strategy 0.
    """
    if pd.isna(current_holdings_btc) or pd.isna(current_btc_price) or current_btc_price <= 0:
        return None, None

    # 0) BTC move between the two market closes (the most accurate, when available)
    estimated_nav = _btc_move_estimate(prev_data, current_close, current_btc_price, current_btc_at_close)
    if not estimated_nav:
        estimated_nav = _estimate_nav_without_btc_at_close(prev_data, current_holdings_btc,
                                                           current_close, current_btc_price)
    if estimated_nav is None or estimated_nav <= 0:
        return None, None

    # Estimated Shares
    estimated_shares = None
    if estimated_nav > 0 and pd.notna(current_holdings_btc) and current_btc_price > 0:
        estimated_shares = (current_holdings_btc * current_btc_price) / estimated_nav

    return estimated_nav, estimated_shares

def _estimate_nav_without_btc_at_close(prev_data, current_holdings_btc, current_close, current_btc_price):
    """Strategies 1-4, used when there is no BTC price at both market closes."""
    estimated_nav = None

    # 1) Use previous shares (assuming shares constant)
    if (prev_data and prev_data.get('shares', 0) > 0):
        estimated_nav = (current_holdings_btc * current_btc_price) / prev_data['shares']

    # 2) Performance relative to BTC
    if (prev_data and current_close and current_close > 0 and
        prev_data.get('nav', 0) > 0 and prev_data.get('close', 0) > 0):
        etf_perf = current_close / prev_data['close']
        btc_perf = current_btc_price / prev_data['btc']
        if btc_perf > 0:
            nav_perf_adj = prev_data['nav'] * etf_perf
            if estimated_nav and estimated_nav > 0:
                rel = etf_perf / btc_perf
                w_hold = min(0.8, 1 / (1 + abs(rel - 1) * 2))
                estimated_nav = (estimated_nav * w_hold + nav_perf_adj * (1 - w_hold))
            else:
                estimated_nav = nav_perf_adj
    
    # 3) Ratio NAV/Close from previous day
    if (not estimated_nav or estimated_nav <= 0) and prev_data and current_close:
        if prev_data.get('nav',0) > 0 and prev_data.get('close',0) > 0:
            estimated_nav = current_close * (prev_data['nav'] / prev_data['close'])
    
    # 4) Fallback to Close Price
    if (not estimated_nav or estimated_nav <= 0) and current_close:
        estimated_nav = current_close

    return estimated_nav

def estimate_nav_and_shares_trading_days(df: pd.DataFrame, etf: str, etf_start_date: date,
                                         btc_at_close: dict = None, now: pd.Timestamp = None) -> pd.DataFrame:
    """
    Estimate missing NAV and Shares for active trading days.

    btc_at_close: BTC price at each market's close (btc_price_at_market_close).
    Without it the daily close (CLOSE-BTC-CB) is used.
    """
    out = df.copy()
    out["date"] = pd.to_datetime(out["date"], errors="coerce").dt.normalize()

    close_col, nav_col, hold_col, shr_col = f"CLOSE-{etf}", f"{etf}-NAVSHARE", f"{etf}-HOLDINGS", f"{etf}-SHARES"
    market = market_of_etf(etf)
    if etf_start_date is None: return out

    btc_ref = btc_at_close.get(market) if btc_at_close else None

    def btc_on(i):
        """(BTC price for day i, True if it is the hourly price at the market close)."""
        if btc_ref is None:
            return out.at[i, "CLOSE-BTC-CB"], False
        d = out.at[i, "date"]
        if d not in btc_ref.index:
            return np.nan, False
        return btc_ref.at[d, "price"], bool(btc_ref.at[d, "at_close"])

    trading_mask = out["date"].apply(lambda d: is_trading_day_market(d, market))
    etf_active_mask = out["date"].dt.date >= etf_start_date
    # A session still open has no NAV yet: estimating it would store a guess under that day
    closed_mask = out["date"].apply(lambda d: session_closed(d, market, now))
    trading_days = out[trading_mask & etf_active_mask & closed_mask]
    
    print(f"[NAV-EST] Estimating missing trading days for {etf} since {etf_start_date}")
    
    count = 0
    for idx in trading_days.index:
        if pd.notna(out.at[idx, nav_col]) and out.at[idx, nav_col] > 0:
            continue
        
        target_date = out.at[idx, "date"]
        prev_idx = trading_days[trading_days["date"] < target_date]["date"].idxmax() if any(trading_days["date"] < target_date) else None
        next_idx = trading_days[trading_days["date"] > target_date]["date"].idxmin() if any(trading_days["date"] > target_date) else None
        
        def get_data(i):
            if i is None: return None
            btc, at_close = btc_on(i)
            return {
                'nav': out.at[i, nav_col], 'close': out.at[i, close_col],
                'holdings': out.at[i, hold_col], 'shares': out.at[i, shr_col],
                'btc': btc, 'btc_at_close': at_close
            }

        btc_now, btc_now_at_close = btc_on(idx)
        est_nav, est_shr = _estimate_nav_with_strategies_btc(
            get_data(prev_idx), get_data(next_idx),
            out.at[idx, hold_col], out.at[idx, close_col], btc_now, btc_now_at_close
        )
        if est_nav:
            out.at[idx, nav_col] = est_nav
            if est_shr: out.at[idx, shr_col] = est_shr
            count += 1
            
    if count > 0: print(f"[NAV-EST] {etf}: Estimated {count} trading days -> [DONE]")
    else: print(f"[NAV-EST] {etf}: No estimation needed -> [DONE]")
    return out

def estimate_missing_shares(df: pd.DataFrame, btc_at_close: dict = None) -> pd.DataFrame:
    """
    Fallback estimation of shares using the basic formula, with the BTC price at
    the ETF's market close (btc_at_close) or, without it, the daily close.
    """
    out = df.copy()
    dates = pd.to_datetime(out["date"], errors="coerce").dt.normalize()
    for etf in ETF_LIST:
        if (etf in HK_ETFS) and not ESTIMATE_SHARES_FOR_HK: continue
        nav_col, shr_col, hold_col = f"{etf}-NAVSHARE", f"{etf}-SHARES", f"{etf}-HOLDINGS"
        if btc_at_close:
            btc_all = pd.Series(btc_at_close[market_of_etf(etf)]["price"].reindex(dates).values, index=out.index)
        else:
            btc_all = out["CLOSE-BTC-CB"]
        mask = out[shr_col].isna() & out[nav_col].notna() & out[hold_col].notna() & btc_all.notna()
        if not mask.any(): continue
        nav, hold, btc = out.loc[mask, nav_col], out.loc[mask, hold_col], btc_all[mask]
        out.loc[mask, shr_col] = (hold * btc) / nav
    return out

def propagate_weekend_holidays_data(df: pd.DataFrame) -> pd.DataFrame:
    """
    Propagates business day data to weekends and holidays per market (US/HK).
    Matches the logic from build_etf_data.py for consistency.
    """
    out = df.copy()
    out["date"] = pd.to_datetime(out["date"], errors="coerce").dt.normalize()
    out = out.sort_values("date")
    
    print(f"\n[PROPAGATE] Starting propagation for weekends and holidays")
    
    for etf in ETF_LIST:
        market = market_of_etf(etf)
        etf_start_date = first_active_date(out, etf)
        
        if etf_start_date is None:
            print(f"[PROPAGATE] {etf}: No start date found, skipping")
            continue
            
        nav_col = f"{etf}-NAVSHARE"
        close_col = f"CLOSE-{etf}"
        vol_col = f"{etf}-VOLUMEN"
        hold_col = f"{etf}-HOLDINGS"
        shr_col = f"{etf}-SHARES"
        
        print(f"[PROPAGATE] {etf} ({market} market): Propagating from {etf_start_date}")
        
        active_mask = out["date"] >= etf_start_date
        is_trading = out["date"].apply(lambda d: is_trading_day_market(d, market)) & active_mask
        is_non_trading = (~is_trading) & active_mask
        
        for col in [nav_col, close_col, vol_col, hold_col, shr_col]:
            if col not in out.columns:
                continue
            trading_values = out[col].where(is_trading)
            propagated_values = trading_values.ffill()
            fill_mask = is_non_trading & out[col].isna() & propagated_values.notna()
            
            if fill_mask.any():
                out.loc[fill_mask, col] = propagated_values[fill_mask]
                print(f"  {col}: {fill_mask.sum()} values propagated to non-trading days")
        
        print(f"  {etf}: {is_trading.sum()} trading days, {is_non_trading.sum()} non-trading days")
    
    return out

# ======================== STRUCTURED JSON =======================
def create_structured_json(df: pd.DataFrame, output_path: str):
    """Generates a structured JSON file with calculation notes."""
    dff = df.copy()
    dff["date"] = pd.to_datetime(dff["date"], errors="coerce").dt.strftime("%Y-%m-%d")
    meta = {
        "metadata": {
            "total_records": int(len(dff)),
            "date_range": {
                "start_date": str(dff["date"].min()),
                "end_date": str(dff["date"].max())
            },
            "etfs_included": ETF_LIST,
            "last_updated": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "calculation_notes": {
                "holdings_unit": "BTC",
                "nav_unit": "USD",
                "shares_calculation": "SHARES = (Holdings_BTC * BTC_Price_USD) / NAV_USD",
                "btc_price_for_estimates": ("Estimated NAV = previous NAV x BTC move between two market "
                                            "closes, using the mean BTC-USD price of the hour before each "
                                            "market's 16:00 close (New York / Hong Kong; hourly data covers "
                                            "the last 730 days). Older days use the ETF price/holdings "
                                            "strategies. bitcoin_price is the daily close at 24:00 UTC"),
                "flow_corrections": "Known CoinMarketCap errors are replaced (core/flow_corrections.py)",
                "initial_holdings_seeds_btc": INITIAL_HOLDINGS_BTC,
                "weekend_holiday_propagation": "Values propagated from last trading day back to previous trading day per market (US/HK)"
            }
        },
        "daily_data": []
    }

    for _, r in dff.sort_values("date", ascending=False).iterrows():
        rec = {
            "date": r["date"],
            "time_utc": (None if pd.isna(r.get("Time (UTC)")) else r.get("Time (UTC)")),
            "bitcoin_price": (None if pd.isna(r.get("CLOSE-BTC-CB")) else float(r.get("CLOSE-BTC-CB"))),
            "total_flows": (None if pd.isna(r.get("Total")) else float(r.get("Total"))),
            "etfs": {}
        }
        for e in ETF_LIST:
            f = r.get(e)
            n = r.get(f"{e}-NAVSHARE")
            c = r.get(f"CLOSE-{e}")
            v = r.get(f"{e}-VOLUMEN")
            h = r.get(f"{e}-HOLDINGS")
            s = r.get(f"{e}-SHARES")
            obj = {
                "flows": float(f) if pd.notna(f) else None,
                "nav_share": float(n) if pd.notna(n) else None,
                "close_price": float(c) if pd.notna(c) else None,
                "volume": float(v) if pd.notna(v) else None,
                "holdings_btc": float(h) if pd.notna(h) else None,
                "shares": float(s) if pd.notna(s) else None
            }
            if any(val is not None for val in obj.values()): rec["etfs"][e] = obj
        meta["daily_data"].append(rec)

    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(meta, f, indent=2)
    print(f"[JSON] Saved: {output_path}")

# ======================== DATA LOADING FROM DB =======================
RECALC_DAYS = 7  # Always recalculate last N days

def load_flows_from_db() -> pd.DataFrame:
    """Load all flows from database in wide format."""
    try:
        from core.db_adapter import is_db_enabled, init_database
        from core.db import get_all_flows_wide_format

        if not is_db_enabled():
            init_database()

        if is_db_enabled():
            df = get_all_flows_wide_format()
            if not df.empty:
                print(f"[BUILD] ✅ Loaded {len(df)} days of flows from DATABASE")
                return df
    except ImportError:
        pass
    except Exception as e:
        print(f"[BUILD] Error loading flows from DB: {e}")
    return pd.DataFrame()


def load_existing_data_from_db() -> pd.DataFrame:
    """Load existing ETF data (NAV, holdings, shares) from database."""
    try:
        from core.db_adapter import is_db_enabled
        from core.db import get_all_etf_data_wide_format

        if is_db_enabled():
            df = get_all_etf_data_wide_format()
            if not df.empty:
                print(f"[BUILD] ✅ Loaded {len(df)} days of existing data from DATABASE")
                return df
    except ImportError:
        pass
    except Exception as e:
        print(f"[BUILD] Error loading existing data from DB: {e}")
    return pd.DataFrame()


def load_btc_prices_from_db() -> pd.Series:
    """Load BTC prices from database."""
    try:
        from core.db_adapter import is_db_enabled
        from core.db import get_btc_prices_as_series

        if is_db_enabled():
            prices = get_btc_prices_as_series()
            if not prices.empty:
                print(f"[BUILD] ✅ Loaded {len(prices)} BTC prices from DATABASE")
                return prices
    except ImportError:
        pass
    except Exception as e:
        print(f"[BUILD] Error loading BTC prices from DB: {e}")
    return pd.Series(dtype=float)


def _first_day_without_btc_price(existing_df: pd.DataFrame, start: date, end: date):
    """First calendar day in [start, end] with no BTC price in the database, or None."""
    prices = pd.to_numeric(existing_df["CLOSE-BTC-CB"], errors="coerce")
    have = set(pd.to_datetime(existing_df.loc[prices > 0, "date"], errors="coerce").dt.date)
    for d in pd.date_range(start, end, freq="D").date:
        if d not in have:
            return d
    return None


def _overlay_existing(target: pd.DataFrame, existing_indexed: pd.DataFrame, preserve_cols: list) -> pd.DataFrame:
    """Puts the database's NAV/shares over target, and its BTC price where target has none."""
    out = target.copy()
    if "CLOSE-BTC-CB" not in out.columns:
        out["CLOSE-BTC-CB"] = np.nan
    has_btc = "CLOSE-BTC-CB" in existing_indexed.columns
    for idx, row in out.iterrows():
        d = row["date"]
        if d not in existing_indexed.index:
            continue
        for col in preserve_cols:
            existing_val = existing_indexed.at[d, col]
            if pd.notna(existing_val) and existing_val > 0:
                out.at[idx, col] = existing_val
        if has_btc:
            existing_btc = existing_indexed.at[d, "CLOSE-BTC-CB"]
            new_btc = out.at[idx, "CLOSE-BTC-CB"]
            if pd.notna(existing_btc) and (pd.isna(new_btc) or new_btc == 0):
                out.at[idx, "CLOSE-BTC-CB"] = existing_btc
    return out


def merge_existing_with_new(existing_df: pd.DataFrame, new_df: pd.DataFrame, recalc_from: date) -> pd.DataFrame:
    """
    Merge existing data with new calculations.

    For every date:
        - Take flows, holdings, BTC and ETF prices from new_df
        - Keep the NAV/shares the database already has; only the missing ones
          are estimated afterwards
        - Use the database's BTC price where new_df has none
        - Include dates that only exist in new_df

    The recent days (>= recalc_from) used to be recalculated entirely. On a
    full run the scrapers have just saved the official NAV, so that replaced
    it with estimates several percent off, and the save wrote them over the
    official values.
    """
    if existing_df.empty:
        return new_df
    if new_df.empty:
        return existing_df

    existing_df = existing_df.copy()
    new_df = new_df.copy()

    existing_df["date"] = pd.to_datetime(existing_df["date"], errors="coerce").dt.normalize()
    new_df["date"] = pd.to_datetime(new_df["date"], errors="coerce").dt.normalize()
    existing_df = existing_df.dropna(subset=["date"]).drop_duplicates(subset=["date"], keep="last")
    recalc_ts = pd.Timestamp(recalc_from)

    existing_indexed = existing_df.set_index("date")
    preserve_cols = [c for etf in ETF_LIST for c in (f"{etf}-NAVSHARE", f"{etf}-SHARES")
                     if c in existing_indexed.columns]

    new_old_period = new_df[new_df["date"] < recalc_ts]
    new_recent_period = new_df[new_df["date"] >= recalc_ts]

    if not new_old_period.empty:
        merged_old = _overlay_existing(new_old_period, existing_indexed, preserve_cols)
    else:
        merged_old = existing_df[existing_df["date"] < recalc_ts].copy()
    merged_recent = _overlay_existing(new_recent_period, existing_indexed, preserve_cols)

    result = pd.concat([merged_old, merged_recent], ignore_index=True)
    result = result.drop_duplicates(subset=["date"], keep="last")
    result = result.sort_values("date").reset_index(drop=True)

    print(f"[BUILD] Merged: {len(merged_old)} older days + {len(merged_recent)} recent days "
          f"(NAV/shares already in the database are kept, missing ones get estimated)")
    return result


# ======================== MAIN RUNNER =======================
def run():
    """Main pipeline execution for data building and aggregation."""
    os.makedirs(os.path.dirname(COMPLETE_FILE), exist_ok=True)

    # Try to load flows from database first (has complete history)
    flows_df = load_flows_from_db()

    # Fallback to CSV if DB not available.
    # Failures return (False, msg) so main.run_step reports the step as failed;
    # a bare return is None, which run_step counts as success.
    if flows_df.empty:
        if not os.path.exists(OUTPUT_CSV):
            msg = f"No flow data available (DB empty and CSV not found: {OUTPUT_CSV})"
            print(f"[ERROR] {msg}")
            return False, msg
        flows_df = pd.read_csv(OUTPUT_CSV)
        if flows_df.empty:
            msg = "No flow data available (flows CSV is empty)"
            print(f"[ERROR] {msg}")
            return False, msg
        print(f"[BUILD] Loaded {len(flows_df)} flows from CSV (fallback)")

    # Robust date column detection
    if "date" not in flows_df.columns and not flows_df.empty:
        print(f"[BUILD] Warning: 'date' column not found, using first column '{flows_df.columns[0]}'")
        flows_df.rename(columns={flows_df.columns[0]: "date"}, inplace=True)

    flows_df["date"] = pd.to_datetime(flows_df["date"], errors="coerce").dt.normalize()
    flows_df = flows_df.dropna(subset=["date"]).sort_values("date")
    if flows_df.empty:
        msg = "No flow data available (no row has a valid date)"
        print(f"[ERROR] {msg}")
        return False, msg
    # Holdings are the running sum of these flows, so one wrong day shifts every later day
    flows_df = apply_flow_corrections(flows_df)

    # Load existing data from DB (to preserve NAV, shares, etc.)
    existing_df = load_existing_data_from_db()

    # Determine recalculation cutoff (always recalculate last RECALC_DAYS)
    today = datetime.now().date()
    recalc_from = today - timedelta(days=RECALC_DAYS)
    print(f"[BUILD] Will recalculate data from {recalc_from} onwards ({RECALC_DAYS} days)")

    # Process flows
    df = ensure_all_columns(flows_df)
    print("\n[STEP 1] Adding calendar days...")
    df = add_missing_calendar_days(df)
    print("\n[STEP 2] Calculating holdings...")
    df = calculate_holdings_cumsum_with_seeds(df)
    print("\n[STEP 3] Fetching BTC price history check...")
    # Fetch from the first day the database has no BTC price for. The last date
    # in existing_df is no guide: on a full run the scrapers have just saved rows
    # up to yesterday, so a database whose BTC prices stopped months ago looked
    # current and only the last two weeks were fetched.
    fetch_start = None
    if not existing_df.empty and "CLOSE-BTC-CB" in existing_df.columns:
        min_req = flows_df["date"].min().date()
        incremental_start = recalc_from - timedelta(days=7)
        first_missing = _first_day_without_btc_price(existing_df, min_req, today - timedelta(days=1))
        if first_missing is None:
            fetch_start = incremental_start
            print(f"[BUILD] DB has every BTC price since {min_req}. Incremental fetch from {fetch_start}")
        elif first_missing <= min_req:
            print(f"[BUILD] DB has no BTC price for {first_missing}. Fetching FULL BTC history.")
        else:
            fetch_start = min(incremental_start, first_missing)
            print(f"[BUILD] DB has no BTC price from {first_missing}. Fetching from {fetch_start}")
    else:
        print("[BUILD] No existing DB data. Fetching FULL BTC history.")

    df = add_btc_close_coinbase(df, limit_from=fetch_start)
    print("\n[STEP 4] Fetching ETF market data (incremental window)...")
    # Apply same logic for ETF prices if needed, or keep incremental for now to save time
    # User specifically asked for BTC, but safe to sync ETF prices too if we are doing a full rebuild
    etf_fetch_start = fetch_start if fetch_start is not None else (recalc_from - timedelta(days=7))
    if fetch_start is None: 
         # If doing full BTC fetch, let's verify if we want full ETF fetch. 
         # Usually Safer to fetch full if DB is empty.
         etf_fetch_start = None 

    df = add_etf_yf_close_volume(df, limit_from=etf_fetch_start)

    # Merge with existing data (preserve old NAV/shares, use new for recent days)
    # IMPORTANT: Do this BEFORE NAV estimation so we have a baseline for "prev_data"
    # Also provides the raw scraper data from database for today's run.
    if not existing_df.empty:
        print("\n[STEP 5] Merging with existing database data...")
        df = merge_existing_with_new(existing_df, df, recalc_from)

    print("\n[STEP 5b] BTC price at each market's close...")
    btc_at_close = btc_price_at_market_close(df, fetch_btc_hourly())

    print("\n[STEP 6] Estimating NAV/SHARES for trading days...")
    ranges = get_etf_active_range(df)
    for etf in ETF_LIST:
        start = ranges.get(etf)
        if start:
            # We only really need to estimate for recalc window
            df = estimate_nav_and_shares_trading_days(df, etf, start, btc_at_close)

    print("\n[STEP 7] Calculating remaining SHARES...")
    df = estimate_missing_shares(df, btc_at_close)
    print("\n[STEP 8] Propagating data to weekends/holidays...")
    df = propagate_weekend_holidays_data(df)

    # Export
    print("\n[STEP 11] Exporting final results...")
    df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.strftime("%Y-%m-%d")
    df = df.sort_values("date", ascending=False).reset_index(drop=True)
    df.to_csv(COMPLETE_FILE, index=False)
    print(f"[CSV] Saved: {COMPLETE_FILE} ({len(df)} rows)")
    create_structured_json(df, STRUCT_JSON)

    # Save to database
    print("\n[STEP 12] Saving enriched data to database...")
    db_error = None
    try:
        from core.db_adapter import is_db_enabled, init_database
        from core.db import save_completed_etf_data, bulk_upsert_btc_prices

        if not is_db_enabled():
            init_database()

        if is_db_enabled():
            count = save_completed_etf_data(df)
            print(f"[DB] ✅ Saved {count} enriched records to database")

            # Save BTC prices
            print("\n[STEP 13] Saving BTC prices to database...")
            btc_prices = []
            for _, row in df.iterrows():
                try:
                    date_val = pd.to_datetime(row.get('date')).date()
                    btc_price = row.get('CLOSE-BTC-CB')
                    if pd.notna(btc_price) and float(btc_price) > 0:
                        btc_prices.append((date_val, float(btc_price)))
                except Exception:
                    continue

            if btc_prices:
                btc_count = bulk_upsert_btc_prices(btc_prices)
                print(f"[DB] ✅ Saved {btc_count} BTC prices to database")
        else:
            print("[DB] Database not enabled, skipping DB save")
    except ImportError as e:
        print(f"[DB] Database modules not available: {e}")
    except Exception as e:
        db_error = f"Enriched data could not be saved to database: {e}"
        print(f"[DB] [ERROR] {db_error}")

    print(f"\n" + "-"*50)
    print(f"PIPELINE {'FAILED' if db_error else 'SUCCESS'}: Aggregated data ready.")
    print(f"Files generated:\n - {COMPLETE_FILE}\n - {STRUCT_JSON}")
    print("-"*50)
    if db_error:
        return False, db_error
    return True

if __name__ == "__main__":
    run()