"""
US Macro Economy & Market Liquidity Data Pipeline
Fetches FRED macro series, US Treasury daily yield curves, FactSet S&P 500 NTM EPS,
and S&P 500 market breadth (% above 20D / 60D MA), then exports a compact static JSON
for GitHub Pages + Google Sites embedding.
"""

import datetime
import io
import json
import math
import os
import re
import sys
import time
import numpy as np
import pandas as pd
import requests
import yfinance as yf
from pypdf import PdfReader
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

if sys.stdout.encoding and sys.stdout.encoding.lower() != "utf-8":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except Exception:
        pass

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(BASE_DIR, "data")
OUT_DIR = os.path.join(BASE_DIR, "docs", "data")
OUT_JSON = os.path.join(OUT_DIR, "macro_data.json")
TREASURY_CSV = os.path.join(DATA_DIR, "daily-treasury-rates.csv")
EPS_CSV = os.path.join(DATA_DIR, "sp500_ntm_eps.csv")
BREADTH_CSV = os.path.join(DATA_DIR, "market_breadth.csv")

BROWSER_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": "text/csv,application/json,text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
}

FACTSET_PDF_TEMPLATE = (
    "https://advantage.factset.com/hubfs/Website/Resources%20Section/Research%20Desk/"
    "Earnings%20Insight/EarningsInsight_{mmddyy}.pdf"
)

# FRED series definitions: (series_id, start_date, transform, decimals)
# transform: "raw", "to_trillions_from_m", "to_trillions_from_b", "to_thousands", "yoy_pct", "mom_diff"
FRED_SERIES_CONFIG = {
    # Liquidity & Fed Balance Sheet
    "walcl": ("WALCL", "2010-01-01", "to_trillions_from_m", 3),       # Fed Total Assets (M USD -> T USD)
    "tga": ("WTREGEN", "2010-01-01", "to_trillions_from_m", 3),       # Treasury General Account (M USD -> T USD)
    "rrp": ("RRPONTSYD", "2013-01-01", "to_trillions_from_b", 3),     # ON RRP (B USD -> T USD)
    "sofr": ("SOFR", "2018-04-01", "raw", 2),                         # SOFR (%)
    "effr": ("DFF", "2010-01-01", "raw", 2),                          # Effective Fed Funds Rate (%)
    # Rates & Spreads
    "dgs10": ("DGS10", "2010-01-01", "raw", 2),                       # 10Y Treasury (%)
    "dgs2": ("DGS2", "2010-01-01", "raw", 2),                         # 2Y Treasury (%)
    "dgs3mo": ("DGS3MO", "2010-01-01", "raw", 2),                     # 3M Treasury (%)
    "t10y2y": ("T10Y2Y", "2010-01-01", "raw", 2),                     # 10Y-2Y Spread (%)
    "t10y3m": ("T10Y3M", "2010-01-01", "raw", 2),                     # 10Y-3M Spread (%)
    "real10y": ("DFII10", "2010-01-01", "raw", 2),                    # 10Y TIPS Real Yield (%)
    "breakeven10y": ("T10YIE", "2010-01-01", "raw", 2),               # 10Y Breakeven Inflation (%)
    # Labor & Inflation (longer history for macro cycles)
    "unrate": ("UNRATE", "2000-01-01", "raw", 2),                     # Unemployment Rate (%)
    "sahm": ("SAHMREALTIME", "2000-01-01", "raw", 2),                 # Sahm Rule Indicator (pp)
    "icsa": ("ICSA", "2010-01-01", "to_thousands", 1),                # Initial Claims (K)
    "ccsa": ("CCSA", "2010-01-01", "to_thousands", 1),                # Continued Claims (K)
    "payems_mom": ("PAYEMS", "2005-01-01", "mom_diff", 1),            # Nonfarm Payrolls MoM (K)
    "cpi_yoy": ("CPIAUCSL", "2000-01-01", "yoy_pct", 2),              # Headline CPI YoY (%)
    "core_cpi_yoy": ("CPILFESL", "2000-01-01", "yoy_pct", 2),         # Core CPI YoY (%)
    "core_pce_yoy": ("PCEPILFE", "2000-01-01", "yoy_pct", 2),         # Core PCE YoY (%)
    # Credit & Financial Conditions
    "hy_oas": ("BAMLH0A0HYM2", "2010-01-01", "raw", 2),               # US High Yield OAS (%)
    "ig_oas": ("BAMLC0A0CM", "2010-01-01", "raw", 2),                 # US Investment Grade OAS (%)
    "nfci": ("NFCI", "2010-01-01", "raw", 2),                         # Chicago Fed NFCI
    "vix": ("VIXCLS", "2010-01-01", "raw", 2),                        # CBOE VIX
}


def get_retry_session() -> requests.Session:
    """Create a requests session with exponential backoff retries."""
    session = requests.Session()
    retries = Retry(
        total=4,
        backoff_factor=1.0,
        status_forcelist=[429, 500, 502, 503, 504],
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retries)
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session


def clean_float(val, digits: int = 2):
    """Return a JSON-safe rounded float or None."""
    if val is None:
        return None
    try:
        num = float(val)
    except (TypeError, ValueError):
        return None
    if math.isnan(num) or math.isinf(num):
        return None
    return round(num, digits)


def series_to_payload(df: pd.DataFrame, date_col: str, val_col: str, digits: int = 2) -> dict:
    """Convert a two-column DataFrame into compact parallel arrays + latest summary."""
    if df is None or df.empty:
        return {"dates": [], "values": [], "latest": None, "prev": None, "latest_date": None}

    sub = df[[date_col, val_col]].dropna().copy()
    sub = sub.sort_values(date_col).drop_duplicates(subset=[date_col], keep="last")
    if sub.empty:
        return {"dates": [], "values": [], "latest": None, "prev": None, "latest_date": None}

    dates = pd.to_datetime(sub[date_col]).dt.strftime("%Y-%m-%d").tolist()
    values = [clean_float(v, digits) for v in sub[val_col].tolist()]

    paired = [(d, v) for d, v in zip(dates, values) if v is not None]
    if not paired:
        return {"dates": [], "values": [], "latest": None, "prev": None, "latest_date": None}

    out_dates = [p[0] for p in paired]
    out_vals = [p[1] for p in paired]
    return {
        "dates": out_dates,
        "values": out_vals,
        "latest": out_vals[-1],
        "prev": out_vals[-2] if len(out_vals) >= 2 else None,
        "latest_date": out_dates[-1],
    }


def fetch_fred_series(session: requests.Session, series_id: str, start_date: str) -> pd.DataFrame:
    """Fetch a FRED series using official API if key is set, else fallback to fredgraph.csv."""
    api_key = os.environ.get("FRED_API_KEY", "").strip()
    if api_key:
        try:
            url = "https://api.stlouisfed.org/fred/series/observations"
            params = {
                "series_id": series_id,
                "api_key": api_key,
                "file_type": "json",
                "observation_start": start_date,
                "sort_order": "asc",
            }
            resp = session.get(url, params=params, timeout=25)
            if resp.status_code == 200:
                obs = resp.json().get("observations", [])
                if obs:
                    df = pd.DataFrame(obs)[["date", "value"]]
                    df["date"] = pd.to_datetime(df["date"], errors="coerce")
                    df["value"] = pd.to_numeric(df["value"], errors="coerce")
                    df = df.dropna().sort_values("date").reset_index(drop=True)
                    if not df.empty:
                        return df
        except Exception as exc:
            print(f"[WARN] FRED API failed for {series_id}: {exc}")

    # Direct CSV fallback (no API key required)
    try:
        url = f"https://fred.stlouisfed.org/graph/fredgraph.csv?id={series_id}"
        resp = session.get(url, headers=BROWSER_HEADERS, timeout=25)
        if resp.status_code == 200 and resp.text:
            df = pd.read_csv(io.StringIO(resp.text))
            if not df.empty and len(df.columns) >= 2:
                df = df.iloc[:, :2].copy()
                df.columns = ["date", "value"]
                df["date"] = pd.to_datetime(df["date"], errors="coerce")
                df["value"] = pd.to_numeric(df["value"], errors="coerce")
                df = df.dropna()
                df = df[df["date"] >= pd.Timestamp(start_date)].sort_values("date").reset_index(drop=True)
                return df
    except Exception as exc:
        print(f"[WARN] FRED CSV fallback failed for {series_id}: {exc}")

    return pd.DataFrame(columns=["date", "value"])


def apply_transform(df: pd.DataFrame, transform: str) -> pd.DataFrame:
    """Apply unit normalization or YoY/MoM calculation."""
    if df.empty:
        return df
    out = df.copy()
    if transform == "to_trillions_from_m":
        out["value"] = out["value"] / 1_000_000.0
    elif transform == "to_trillions_from_b":
        out["value"] = out["value"] / 1_000.0
    elif transform == "to_thousands":
        out["value"] = out["value"] / 1_000.0
    elif transform == "yoy_pct":
        out["value"] = out["value"].pct_change(12) * 100.0
        out = out.dropna()
    elif transform == "mom_diff":
        out["value"] = out["value"].diff(1)
        out = out.dropna()
    return out


def compute_net_liquidity(walcl_df: pd.DataFrame, tga_df: pd.DataFrame, rrp_df: pd.DataFrame) -> pd.DataFrame:
    """Compute Fed Net Liquidity = WALCL - TGA - ON RRP (all in Trillions USD)."""
    if walcl_df.empty or tga_df.empty:
        return pd.DataFrame(columns=["date", "value"])

    w = walcl_df.set_index("date")["value"].rename("walcl")
    t = tga_df.set_index("date")["value"].rename("tga")
    if rrp_df is not None and not rrp_df.empty:
        r = rrp_df.set_index("date")["value"].rename("rrp")
        merged = pd.concat([w, t, r], axis=1).sort_index()
        merged["rrp"] = merged["rrp"].ffill().fillna(0.0)
    else:
        merged = pd.concat([w, t], axis=1).sort_index()
        merged["rrp"] = 0.0

    merged["walcl"] = merged["walcl"].ffill()
    merged["tga"] = merged["tga"].ffill()
    merged = merged.dropna(subset=["walcl", "tga"])
    # Anchor to weekly Fed balance sheet dates to keep series crisp and noise-free
    weekly = merged.loc[merged.index.isin(w.index)].copy()
    weekly["value"] = weekly["walcl"] - weekly["tga"] - weekly["rrp"]
    return weekly[["value"]].reset_index()


def fetch_spx_series(start_date: str = "2010-01-01") -> pd.DataFrame:
    """Fetch S&P 500 (^GSPC) daily close from Yahoo Finance."""
    try:
        df = yf.download("^GSPC", start=start_date, auto_adjust=True, progress=False, threads=False)
        if df is None or df.empty:
            return pd.DataFrame(columns=["date", "value"])
        close_col = df["Close"]
        if isinstance(close_col, pd.DataFrame):
            close_col = close_col.iloc[:, 0]
        out = pd.DataFrame({"date": pd.to_datetime(close_col.index).tz_localize(None), "value": close_col.values})
        return out.dropna().sort_values("date").reset_index(drop=True)
    except Exception as exc:
        print(f"[WARN] Failed to fetch ^GSPC: {exc}")
        return pd.DataFrame(columns=["date", "value"])


def update_treasury_yield_curve(session: requests.Session) -> dict:
    """Fetch US Treasury official daily yield curves and build Latest / 1M / 1Y snapshots."""
    current_year = datetime.date.today().year
    years_to_fetch = [current_year] if os.path.exists(TREASURY_CSV) else [current_year - 1, current_year]
    frames = []

    if os.path.exists(TREASURY_CSV):
        try:
            df_old = pd.read_csv(TREASURY_CSV)
            if "Date" in df_old.columns:
                df_old["Date"] = pd.to_datetime(df_old["Date"], errors="coerce")
                frames.append(df_old.dropna(subset=["Date"]))
        except Exception as exc:
            print(f"[WARN] Could not read existing {TREASURY_CSV}: {exc}")

    for yr in years_to_fetch:
        urls = [
            f"https://home.treasury.gov/resource-center/data-chart-center/interest-rates/daily-treasury-rates.csv/{yr}/all?field_tdr_date_value={yr}&type=daily_treasury_yield_curve&page&_format=csv",
            f"https://home.treasury.gov/resource-center/data-chart-center/interest-rates/daily-treasury-rates.csv/all/{yr}?type=daily_treasury_yield_curve&field_tdr_date_value_month={yr}&page&_format=csv",
        ]
        for url in urls:
            try:
                resp = session.get(url, headers=BROWSER_HEADERS, timeout=20)
                if resp.status_code == 200 and len(resp.text.strip()) > 100:
                    df_yr = pd.read_csv(io.StringIO(resp.text))
                    if not df_yr.empty and "Date" in df_yr.columns:
                        df_yr["Date"] = pd.to_datetime(df_yr["Date"], errors="coerce")
                        frames.append(df_yr.dropna(subset=["Date"]))
                        print(f"[OK] Treasury yield curve fetched for {yr} ({len(df_yr)} rows)")
                        break
            except Exception as exc:
                print(f"[WARN] Treasury fetch error ({yr}): {exc}")

    if not frames:
        return {"tenors": [], "snapshots": []}

    df_all = pd.concat(frames, ignore_index=True)
    df_all = df_all.drop_duplicates(subset=["Date"], keep="last").sort_values("Date").reset_index(drop=True)

    df_save = df_all.copy()
    df_save["Date"] = df_save["Date"].dt.strftime("%Y-%m-%d")
    df_save.to_csv(TREASURY_CSV, index=False)

    candidate_tenors = ["1 Mo", "2 Mo", "3 Mo", "4 Mo", "6 Mo", "1 Yr", "2 Yr", "3 Yr", "5 Yr", "7 Yr", "10 Yr", "20 Yr", "30 Yr"]
    tenors = [t for t in candidate_tenors if t in df_all.columns]

    def pick_row_near(days_ago: int):
        latest_dt = df_all["Date"].max()
        target = latest_dt - pd.Timedelta(days=days_ago)
        sub = df_all[df_all["Date"] <= target]
        if sub.empty:
            return None
        return sub.iloc[-1]

    snapshots = []
    for label, offset in [("最新", 0), ("1个月前", 30), ("6个月前", 180), ("1年前", 365)]:
        row = pick_row_near(offset)
        if row is not None:
            vals = [clean_float(row[t], 2) for t in tenors]
            snapshots.append({
                "label": label,
                "date": row["Date"].strftime("%Y-%m-%d"),
                "values": vals,
            })

    return {"tenors": tenors, "snapshots": snapshots}


def update_factset_ntm_eps(session: requests.Session) -> dict:
    """Fetch recent FactSet Earnings Insight weekly PDFs for S&P 500 Forward P/E & NTM EPS."""
    if os.path.exists(EPS_CSV):
        df_existing = pd.read_csv(EPS_CSV)
        lookback_weeks = 4
    else:
        df_existing = pd.DataFrame(columns=["date", "forward_pe", "spx_price", "ntm_eps", "source"])
        lookback_weeks = 16

    existing_dates = set(df_existing["date"].astype(str).tolist()) if not df_existing.empty else set()
    today = datetime.date.today()
    offset = (today.weekday() - 4) % 7
    latest_friday = today - datetime.timedelta(days=offset)
    fridays = [latest_friday - datetime.timedelta(weeks=i) for i in range(lookback_weeks)]

    new_rows = []
    for fri in fridays:
        iso_date = fri.strftime("%Y-%m-%d")
        if iso_date in existing_dates:
            continue
        url = FACTSET_PDF_TEMPLATE.format(mmddyy=fri.strftime("%m%d%y"))
        try:
            resp = session.get(url, headers=BROWSER_HEADERS, timeout=20)
            if resp.status_code != 200:
                continue
            reader = PdfReader(io.BytesIO(resp.content))
            forward_pe = None
            spx_price = None
            for page in reader.pages[:20]:
                text = page.extract_text() or ""
                if not forward_pe:
                    m_pe = re.search(
                        r"forward\s*12\s*[-– ]\s*month\s*P/E\s*ratio\s*[\w\s\(\)]*?is\s*(\d+\.\d+)",
                        text,
                        re.IGNORECASE,
                    )
                    if m_pe:
                        forward_pe = float(m_pe.group(1))
                if not spx_price:
                    m_px = re.search(r"closing\s*price\s*of\s*([\d,]+\.\d+)", text, re.IGNORECASE)
                    if m_px:
                        spx_price = float(m_px.group(1).replace(",", ""))
                if forward_pe and spx_price:
                    break

            if forward_pe and not spx_price:
                hist = yf.Ticker("^GSPC").history(
                    start=iso_date,
                    end=(fri + datetime.timedelta(days=4)).strftime("%Y-%m-%d"),
                )
                if not hist.empty:
                    spx_price = round(float(hist["Close"].iloc[0]), 2)

            if forward_pe and spx_price:
                ntm_eps = round(spx_price / forward_pe, 2)
                new_rows.append({
                    "date": iso_date,
                    "forward_pe": forward_pe,
                    "spx_price": spx_price,
                    "ntm_eps": ntm_eps,
                    "source": "FactSet Earnings Insight",
                })
                print(f"[OK] FactSet {iso_date}: Forward P/E={forward_pe}x, NTM EPS=${ntm_eps}")
        except Exception as exc:
            print(f"[WARN] FactSet parse error ({iso_date}): {exc}")

    if new_rows:
        df_combined = pd.concat([df_existing, pd.DataFrame(new_rows)], ignore_index=True)
        df_combined = df_combined.drop_duplicates(subset=["date"], keep="last").sort_values("date").reset_index(drop=True)
        df_combined.to_csv(EPS_CSV, index=False)
    else:
        df_combined = df_existing.sort_values("date").reset_index(drop=True) if not df_existing.empty else df_existing

    if df_combined.empty:
        return {"dates": [], "forward_pe": [], "ntm_eps": [], "spx_price": [], "latest": None}

    dates = df_combined["date"].astype(str).tolist()
    fpe = [clean_float(x, 2) for x in df_combined["forward_pe"].tolist()]
    eps = [clean_float(x, 2) for x in df_combined["ntm_eps"].tolist()]
    spx = [clean_float(x, 2) for x in df_combined["spx_price"].tolist()]
    return {
        "dates": dates,
        "forward_pe": fpe,
        "ntm_eps": eps,
        "spx_price": spx,
        "latest": {
            "date": dates[-1],
            "forward_pe": fpe[-1],
            "ntm_eps": eps[-1],
            "spx_price": spx[-1],
        },
    }


def fetch_sp500_symbols(session: requests.Session) -> list:
    """Dynamically fetch current S&P 500 constituent tickers from Wikipedia."""
    url = "https://en.wikipedia.org/wiki/List_of_S%26P_500_companies"
    try:
        resp = session.get(url, headers=BROWSER_HEADERS, timeout=20)
        if resp.status_code == 200:
            tables = pd.read_html(io.StringIO(resp.text))
            if tables and "Symbol" in tables[0].columns:
                tickers = (
                    tables[0]["Symbol"]
                    .astype(str)
                    .str.strip()
                    .str.replace(".", "-", regex=False)
                    .dropna()
                    .unique()
                    .tolist()
                )
                print(f"[OK] Loaded {len(tickers)} S&P 500 tickers dynamically from Wikipedia")
                return tickers
    except Exception as exc:
        print(f"[WARN] Failed to load S&P 500 constituents: {exc}")
    return []


def update_market_breadth(session: requests.Session) -> dict:
    """Compute S&P 500 market breadth (% of constituents above 20D and 60D MA)."""
    df_existing = pd.DataFrame(columns=["date", "pct_above_20d", "pct_above_60d", "valid_count"])
    if os.path.exists(BREADTH_CSV):
        try:
            df_existing = pd.read_csv(BREADTH_CSV)
        except Exception:
            pass

    tickers = fetch_sp500_symbols(session)
    if tickers:
        # First run: pull ~420 calendar days for >1Y history; incremental: pull ~140 calendar days
        lookback_days = 140 if len(df_existing) >= 120 else 420
        start_str = (datetime.date.today() - datetime.timedelta(days=lookback_days)).strftime("%Y-%m-%d")
        close_frames = []
        batch_size = 50
        for i in range(0, len(tickers), batch_size):
            batch = tickers[i : i + batch_size]
            try:
                raw = yf.download(batch, start=start_str, auto_adjust=True, progress=False, threads=False)
                if raw is None or raw.empty:
                    continue
                if isinstance(raw.columns, pd.MultiIndex):
                    if "Close" in raw.columns.get_level_values(0):
                        sub = raw["Close"]
                        close_frames.append(sub)
                elif "Close" in raw.columns:
                    sub = raw[["Close"]].rename(columns={"Close": batch[0]})
                    close_frames.append(sub)
            except Exception as exc:
                print(f"[WARN] Breadth batch {i // batch_size + 1} error: {exc}")
            time.sleep(0.25)

        if close_frames:
            df_close = pd.concat(close_frames, axis=1)
            df_close = df_close.loc[:, ~df_close.columns.duplicated()].sort_index()
            df_close.index = pd.to_datetime(df_close.index).tz_localize(None)

            ma20 = df_close.rolling(20, min_periods=18).mean()
            ma60 = df_close.rolling(60, min_periods=50).mean()

            valid_20 = df_close.notna() & ma20.notna()
            valid_60 = df_close.notna() & ma60.notna()

            pct_20 = ((df_close > ma20) & valid_20).sum(axis=1) / valid_20.sum(axis=1).replace(0, np.nan) * 100.0
            pct_60 = ((df_close > ma60) & valid_60).sum(axis=1) / valid_60.sum(axis=1).replace(0, np.nan) * 100.0
            valid_cnt = valid_60.sum(axis=1)

            df_new = pd.DataFrame({
                "date": df_close.index.strftime("%Y-%m-%d"),
                "pct_above_20d": pct_20.round(2).values,
                "pct_above_60d": pct_60.round(2).values,
                "valid_count": valid_cnt.astype(int).values,
            }).dropna(subset=["pct_above_20d", "pct_above_60d"])
            df_new = df_new[df_new["valid_count"] >= 300]

            if not df_new.empty:
                df_combined = pd.concat([df_existing, df_new], ignore_index=True)
                df_combined = (
                    df_combined.drop_duplicates(subset=["date"], keep="last")
                    .sort_values("date")
                    .reset_index(drop=True)
                )
                df_combined.to_csv(BREADTH_CSV, index=False)
                df_existing = df_combined
                print(f"[OK] Market breadth updated: {len(df_existing)} days (latest {df_existing['date'].iloc[-1]})")

    if df_existing.empty:
        return {"dates": [], "pct_above_20d": [], "pct_above_60d": [], "latest": None}

    df_existing = df_existing.sort_values("date").reset_index(drop=True)
    dates = df_existing["date"].astype(str).tolist()
    p20 = [clean_float(x, 2) for x in df_existing["pct_above_20d"].tolist()]
    p60 = [clean_float(x, 2) for x in df_existing["pct_above_60d"].tolist()]
    return {
        "dates": dates,
        "pct_above_20d": p20,
        "pct_above_60d": p60,
        "latest": {
            "date": dates[-1],
            "pct_above_20d": p20[-1],
            "pct_above_60d": p60[-1],
        },
    }


def main():
    os.makedirs(DATA_DIR, exist_ok=True)
    os.makedirs(OUT_DIR, exist_ok=True)
    session = get_retry_session()

    print("=== Starting US Macro Dashboard Data Pipeline ===")
    fred_dfs = {}
    series_payload = {}

    for key, (series_id, start_date, transform, digits) in FRED_SERIES_CONFIG.items():
        print(f"[FRED] Fetching {key} ({series_id}) ...")
        df_raw = fetch_fred_series(session, series_id, start_date)
        df_proc = apply_transform(df_raw, transform)
        fred_dfs[key] = df_proc
        series_payload[key] = series_to_payload(df_proc, "date", "value", digits)
        time.sleep(0.15)

    print("[CALC] Computing Fed Net Liquidity (WALCL - TGA - RRP) ...")
    net_liq_df = compute_net_liquidity(
        fred_dfs.get("walcl", pd.DataFrame()),
        fred_dfs.get("tga", pd.DataFrame()),
        fred_dfs.get("rrp", pd.DataFrame()),
    )
    series_payload["net_liquidity"] = series_to_payload(net_liq_df, "date", "value", 3)

    print("[YF] Fetching S&P 500 (^GSPC) ...")
    spx_df = fetch_spx_series("2010-01-01")
    series_payload["spx"] = series_to_payload(spx_df, "date", "value", 2)

    print("[TREASURY] Updating daily yield curve snapshots ...")
    yield_curve = update_treasury_yield_curve(session)

    print("[FACTSET] Updating S&P 500 NTM EPS & Forward P/E ...")
    factset_eps = update_factset_ntm_eps(session)

    print("[BREADTH] Updating S&P 500 market breadth (% > 20D / 60D MA) ...")
    market_breadth = update_market_breadth(session)

    payload = {
        "meta": {
            "updated_utc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
            "source_summary": "FRED, US Treasury, FactSet Earnings Insight, Yahoo Finance",
        },
        "series": series_payload,
        "yield_curve": yield_curve,
        "factset_eps": factset_eps,
        "market_breadth": market_breadth,
    }

    with open(OUT_JSON, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, separators=(",", ":"), allow_nan=False)

    size_kb = os.path.getsize(OUT_JSON) / 1024.0
    print(f"=== Pipeline Complete: wrote {OUT_JSON} ({size_kb:.1f} KB) ===")


if __name__ == "__main__":
    main()
