"""
US Macro Economy, Market Liquidity & CICC Quadrant Data Pipeline (Verified & Point-in-Time)
Fetches 35 official FRED macro series, US Treasury daily yield curves, FactSet
S&P 500 Earnings Insight (with 2.5-year backfill, SPX cross-check & >5% outlier gate),
Yahoo Finance cross-asset series, SqueezeMetrics DIX, CNN Fear & Greed, S&P 500 market
breadth (20/50/60/200MA with gap backfill), and CICC 23-asset Win-Rate vs Odds quadrant.
Exports docs/data/macro_data.json + docs/data/health.json.
"""

from concurrent.futures import ThreadPoolExecutor, as_completed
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

try:
    sys.stdout.reconfigure(encoding="utf-8", line_buffering=True)
except Exception:
    pass

START_TS = time.monotonic()


def log(msg: str) -> None:
    elapsed = time.monotonic() - START_TS
    print(f"[+{elapsed:6.1f}s] {msg}", flush=True)


BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(BASE_DIR, "data")
OUT_DIR = os.path.join(BASE_DIR, "docs", "data")
OUT_JSON = os.path.join(OUT_DIR, "macro_data.json")
HEALTH_JSON = os.path.join(OUT_DIR, "health.json")

TREASURY_CSV = os.path.join(DATA_DIR, "daily-treasury-rates.csv")
EPS_CSV = os.path.join(DATA_DIR, "sp500_ntm_eps.csv")
BREADTH_CSV = os.path.join(DATA_DIR, "market_breadth.csv")
CNN_FGI_CSV = os.path.join(DATA_DIR, "cnn_fgi.csv")
DIX_CSV = os.path.join(DATA_DIR, "dix.csv")
CREDIT_CSV = os.path.join(DATA_DIR, "credit_spreads.csv")

SEED_BASE_URL = "https://raw.githubusercontent.com/JiananZhao/html/master"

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
FRED_SERIES_CONFIG = {
    # 1. Liquidity & Fed Balance Sheet
    "walcl": ("WALCL", "2010-01-01", "to_trillions_from_m", 3),
    "tga": ("WTREGEN", "2010-01-01", "to_trillions_from_m", 3),
    "rrp": ("RRPONTSYD", "2013-01-01", "to_trillions_from_b", 3),
    "reserves": ("WRBWFRBL", "2010-01-01", "auto_trillions", 3),
    "sofr": ("SOFR", "2018-04-01", "raw", 2),
    "iorb_raw": ("IORB", "2021-07-01", "raw", 2),
    "ioer_raw": ("IOER", "2018-04-01", "raw", 2),
    "m2": ("M2SL", "2000-01-01", "raw", 1),
    # 2. Volatility & Policy Uncertainty
    "vix": ("VIXCLS", "2010-01-01", "raw", 2),
    "epu": ("USEPUINDXD", "2010-01-01", "raw", 1),
    # 3. Rates & Term Premium
    "dgs10": ("DGS10", "2010-01-01", "raw", 2),
    "dgs2": ("DGS2", "2010-01-01", "raw", 2),
    "dgs3mo": ("DGS3MO", "2010-01-01", "raw", 2),
    "t10y2y": ("T10Y2Y", "2010-01-01", "raw", 2),
    "t10y3m": ("T10Y3M", "2010-01-01", "raw", 2),
    "real10y": ("DFII10", "2010-01-01", "raw", 2),
    "breakeven10y": ("T10YIE", "2010-01-01", "raw", 2),
    "term_premium": ("THREEFYTP10", "2010-01-01", "raw", 2),
    # 4. Credit & Banking Cycle
    "nfci": ("NFCI", "2010-01-01", "raw", 2),
    "hy_oas": ("BAMLH0A0HYM2", "2010-01-01", "raw", 2),
    "ig_oas": ("BAMLC0A0CM", "2010-01-01", "raw", 2),
    "sloos": ("DRTSCIS", "2000-01-01", "raw", 1),
    "busloans": ("BUSLOANS", "2000-01-01", "raw", 1),
    # 5. Recession, Real Economy, Inflation & Consumer
    "unrate": ("UNRATE", "2000-01-01", "raw", 2),
    "sahm": ("SAHMREALTIME", "2000-01-01", "raw", 2),
    "icsa": ("ICSA", "2010-01-01", "to_thousands", 1),
    "ccsa": ("CCSA", "2010-01-01", "to_thousands", 1),
    "payems_mom": ("PAYEMS", "2005-01-01", "mom_diff", 1),
    "core_capex": ("NEWORDER", "2000-01-01", "raw", 1),
    "psavert": ("PSAVERT", "2000-01-01", "raw", 2),
    "cpi_yoy": ("CPIAUCSL", "2000-01-01", "yoy_pct", 2),
    "core_cpi_yoy": ("CPILFESL", "2000-01-01", "yoy_pct", 2),
    "core_pce_yoy": ("PCEPILFE", "2000-01-01", "yoy_pct", 2),
    "wages_yoy": ("CES0500000003", "2006-01-01", "yoy_pct", 2),
    "dxy": ("DTWEXBGS", "2010-01-01", "raw", 2),
}

CICC_SECTOR_UNIVERSE = [
    {"symbol": "SMH", "name": "芯片与半导体", "category": "科技硬件与互联网", "desc": "AI算力与硬件供应链龙头 (NVDA, TSM, ASML, AVGO)"},
    {"symbol": "IGV", "name": "软件与SaaS云服务", "category": "科技硬件与互联网", "desc": "企业级云订阅与软件服务 (MSFT, CRM, ADBE, PLTR)"},
    {"symbol": "XLK", "name": "科技全景核心", "category": "科技硬件与互联网", "desc": "硬科技与数字化核心资产 (AAPL, MSFT, NVDA)"},
    {"symbol": "XLC", "name": "通信与数字媒体", "category": "科技硬件与互联网", "desc": "社交广告、流媒体与数字内容 (META, GOOGL, NFLX)"},
    {"symbol": "XBI", "name": "生物科技创新药", "category": "科技硬件与互联网", "desc": "高弹性创新药研发与利率敏感生命科学"},
    {"symbol": "XLY", "name": "非必需可选消费", "category": "顺周期与高端制造", "desc": "居民自主消费、电商与电动车 (AMZN, TSLA, HD)"},
    {"symbol": "XLF", "name": "传统金融与银行", "category": "顺周期与高端制造", "desc": "息差、投行交易与资产管理 (BRK.B, JPM, V, MA)"},
    {"symbol": "XLI", "name": "工业与高端制造", "category": "顺周期与高端制造", "desc": "机械装备、国防军工与再工业化 (GE, CAT, LMT)"},
    {"symbol": "XLB", "name": "基础材料与采矿", "category": "顺周期与高端制造", "desc": "工业原材料、金属采选与特种化学品 (LIN, SHW, FCX)"},
    {"symbol": "XLE", "name": "传统能源与油气", "category": "顺周期与高端制造", "desc": "原油综合勘探开采与炼化 (XOM, CVX, COP)"},
    {"symbol": "XLP", "name": "必需消费品(防守)", "category": "防御、电力与内需", "desc": "抗周期日常刚需消费 (PG, COST, PEP, KO)"},
    {"symbol": "XLV", "name": "医疗保健与制药", "category": "防御、电力与内需", "desc": "大型成熟药企与医疗器械 (LLY, UNH, JNJ)"},
    {"symbol": "XLU", "name": "公用事业与电力电网", "category": "防御、电力与内需", "desc": "AI数据中心电力需求与电网公用 (NEE, CEG, VST)"},
    {"symbol": "XLRE", "name": "房地产与REITs", "category": "防御、电力与内需", "desc": "数据中心与物流仓储REITs (PLD, AMT, EQIX)"},
    {"symbol": "SPY", "name": "标普500大盘核心", "category": "宏观大类资产", "desc": "美股全市场整体基准"},
    {"symbol": "QQQ", "name": "纳斯达克100科技", "category": "宏观大类资产", "desc": "全球高增长科技先锋资产"},
    {"symbol": "IWM", "name": "罗素2000中小盘", "category": "宏观大类资产", "desc": "本土中小盘顺周期降息弹性资产"},
    {"symbol": "TLT", "name": "20Y+长端美国国债", "category": "宏观大类资产", "desc": "超长久期无风险利率债，衰退避险与期限溢价"},
    {"symbol": "IEF", "name": "7-10Y中期美国国债", "category": "宏观大类资产", "desc": "中期防御性稳健票息国债"},
    {"symbol": "GLD", "name": "实物黄金现货", "category": "宏观大类资产", "desc": "抗通胀、去美元化与主权信用对冲"},
    {"symbol": "USO", "name": "WTI原油大宗商品", "category": "宏观大类资产", "desc": "实体工业总需求与地缘博弈风向标"},
    {"symbol": "HYG", "name": "高收益美元企业债", "category": "宏观大类资产", "desc": "信用违约风险与流动性利差体温计"},
    {"symbol": "UUP", "name": "美元指数ETF", "category": "宏观大类资产", "desc": "全球流动性虹吸与汇率抗跌对冲"},
]


def get_retry_session(total_retries: int = 3, backoff_factor: float = 1.0) -> requests.Session:
    """Create a bounded requests session with polite exponential backoff."""
    session = requests.Session()
    retries = Retry(
        total=total_retries,
        connect=total_retries,
        read=total_retries,
        backoff_factor=backoff_factor,
        status_forcelist=[429, 500, 502, 503, 504],
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retries, pool_connections=12, pool_maxsize=12)
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session


def run_with_timeout(fn, timeout_sec: float, label: str):
    """Run a blocking call with a hard wall-clock timeout so stalled sockets cannot hang the job."""
    ex = ThreadPoolExecutor(max_workers=1)
    fut = ex.submit(fn)
    try:
        return fut.result(timeout=timeout_sec)
    except Exception as exc:
        log(f"[WARN] {label} timed out or failed ({type(exc).__name__}: {exc})")
        return None
    finally:
        ex.shutdown(wait=False, cancel_futures=True)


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
    if df is None or df.empty or date_col not in df.columns or val_col not in df.columns:
        return {"dates": [], "values": [], "latest": None, "prev": None, "latest_date": None, "first_date": None}

    sub = df[[date_col, val_col]].dropna().copy()
    sub = sub.sort_values(date_col).drop_duplicates(subset=[date_col], keep="last")
    if sub.empty:
        return {"dates": [], "values": [], "latest": None, "prev": None, "latest_date": None, "first_date": None}

    dates = pd.to_datetime(sub[date_col]).dt.strftime("%Y-%m-%d").tolist()
    values = [clean_float(v, digits) for v in sub[val_col].tolist()]

    paired = [(d, v) for d, v in zip(dates, values) if v is not None]
    if not paired:
        return {"dates": [], "values": [], "latest": None, "prev": None, "latest_date": None, "first_date": None}

    out_dates = [p[0] for p in paired]
    out_vals = [p[1] for p in paired]
    return {
        "dates": out_dates,
        "values": out_vals,
        "latest": out_vals[-1],
        "prev": out_vals[-2] if len(out_vals) >= 2 else None,
        "latest_date": out_dates[-1],
        "first_date": out_dates[0],
    }


def fetch_fred_series(series_id: str, start_date: str) -> pd.DataFrame:
    """Fetch a single FRED series using official API if key is set, else fredgraph.csv."""
    session = get_retry_session(total_retries=3, backoff_factor=1.2)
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
            resp = session.get(url, params=params, timeout=(8, 22))
            if resp.status_code == 200:
                obs = resp.json().get("observations", [])
                if obs:
                    df = pd.DataFrame(obs)[["date", "value"]]
                    df["date"] = pd.to_datetime(df["date"], errors="coerce")
                    df["value"] = pd.to_numeric(df["value"], errors="coerce")
                    df = df.dropna().sort_values("date").reset_index(drop=True)
                    if not df.empty:
                        return df
            else:
                log(f"[WARN] FRED API HTTP {resp.status_code} for {series_id}")
        except Exception as exc:
            log(f"[WARN] FRED API failed for {series_id}: {exc}")

    # Direct CSV fallback
    try:
        url = f"https://fred.stlouisfed.org/graph/fredgraph.csv?id={series_id}"
        resp = session.get(url, headers=BROWSER_HEADERS, timeout=(8, 22))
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
        else:
            log(f"[WARN] FRED CSV HTTP {resp.status_code} for {series_id}")
    except Exception as exc:
        log(f"[WARN] FRED CSV failed for {series_id}: {exc}")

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
    elif transform == "auto_trillions":
        med = float(out["value"].abs().median())
        if med > 100_000.0:
            out["value"] = out["value"] / 1_000_000.0
        elif med > 100.0:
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


def fetch_all_fred_parallel() -> dict:
    """Fetch all configured FRED series with polite concurrency (3 workers) + retry pass."""
    results = {}

    def _task(key, cfg):
        series_id, start_date, transform, _digits = cfg
        time.sleep(0.15)
        df_raw = fetch_fred_series(series_id, start_date)
        if key == "reserves" and df_raw.empty:
            df_raw = fetch_fred_series("WRESBAL", start_date)
        return key, apply_transform(df_raw, transform)

    log(f"[FRED] Fetching {len(FRED_SERIES_CONFIG)} series (3 workers, polite pacing)...")
    with ThreadPoolExecutor(max_workers=3) as pool:
        futures = {pool.submit(_task, k, cfg): k for k, cfg in FRED_SERIES_CONFIG.items()}
        for fut in as_completed(futures):
            k = futures[fut]
            try:
                key, df_proc = fut.result(timeout=60)
                results[key] = df_proc
            except Exception as exc:
                log(f"[WARN] FRED task {k} exception: {exc}")
                results[k] = pd.DataFrame(columns=["date", "value"])

    missing_keys = [k for k, df in results.items() if df is None or df.empty]
    if missing_keys:
        log(f"[FRED] Retrying {len(missing_keys)} missing series sequentially: {missing_keys}")
        for k in missing_keys:
            time.sleep(0.8)
            series_id, start_date, transform, _digits = FRED_SERIES_CONFIG[k]
            df_raw = fetch_fred_series(series_id, start_date)
            if k == "reserves" and df_raw.empty:
                df_raw = fetch_fred_series("WRESBAL", start_date)
            results[k] = apply_transform(df_raw, transform)

    ok_cnt = sum(1 for v in results.values() if v is not None and not v.empty)
    still_missing = [k for k, v in results.items() if v is None or v.empty]
    log(f"[FRED] Completed: {ok_cnt}/{len(FRED_SERIES_CONFIG)} series populated (missing: {still_missing})")
    return results


def persist_credit_spreads(hy_df: pd.DataFrame, ig_df: pd.DataFrame):
    """Persist ICE BofA HY/IG OAS locally so history keeps growing beyond FRED's rolling 3-year window."""
    existing = pd.DataFrame(columns=["date", "hy_oas", "ig_oas"])
    if os.path.exists(CREDIT_CSV):
        try:
            existing = pd.read_csv(CREDIT_CSV)
            existing["date"] = pd.to_datetime(existing["date"], errors="coerce")
            existing = existing.dropna(subset=["date"])
        except Exception as exc:
            log(f"[WARN] Could not read {CREDIT_CSV}: {exc}")

    fresh = pd.DataFrame(columns=["date", "hy_oas", "ig_oas"])
    if hy_df is not None and not hy_df.empty:
        h = hy_df.rename(columns={"value": "hy_oas"})
        fresh = h
    if ig_df is not None and not ig_df.empty:
        g = ig_df.rename(columns={"value": "ig_oas"})
        fresh = pd.merge(fresh, g, on="date", how="outer") if not fresh.empty else g

    for col in ("hy_oas", "ig_oas"):
        if col not in fresh.columns:
            fresh[col] = np.nan

    if not fresh.empty and not existing.empty:
        combined = pd.concat([existing[["date", "hy_oas", "ig_oas"]], fresh[["date", "hy_oas", "ig_oas"]]], ignore_index=True)
        combined = combined.sort_values("date").groupby("date", as_index=False).last()
    elif not fresh.empty:
        combined = fresh[["date", "hy_oas", "ig_oas"]].sort_values("date").reset_index(drop=True)
    else:
        combined = existing[["date", "hy_oas", "ig_oas"]].sort_values("date").reset_index(drop=True)

    if not combined.empty:
        save_df = combined.copy()
        save_df["date"] = pd.to_datetime(save_df["date"]).dt.strftime("%Y-%m-%d")
        save_df.to_csv(CREDIT_CSV, index=False)
        log(f"[CREDIT] Persisted HY/IG OAS archive: {len(combined)} days ({save_df['date'].iloc[0]} -> {save_df['date'].iloc[-1]})")

    out_hy = combined[["date", "hy_oas"]].dropna().rename(columns={"hy_oas": "value"}).reset_index(drop=True)
    out_ig = combined[["date", "ig_oas"]].dropna().rename(columns={"ig_oas": "value"}).reset_index(drop=True)
    return out_hy, out_ig


def compute_yoy_auto(df: pd.DataFrame) -> pd.DataFrame:
    """Compute YoY% automatically adapting to weekly vs monthly vs quarterly frequency."""
    if df is None or len(df) < 15:
        return pd.DataFrame(columns=["date", "value"])
    out = df.sort_values("date").copy()
    median_gap = out["date"].diff().dt.days.dropna().median()
    if median_gap <= 10:
        periods = 52
    elif median_gap <= 45:
        periods = 12
    else:
        periods = 4
    out["value"] = out["value"].pct_change(periods) * 100.0
    return out.dropna().reset_index(drop=True)


def compute_rolling_ma(df: pd.DataFrame, window: int) -> pd.DataFrame:
    """Compute simple rolling moving average on a date/value DataFrame."""
    if df is None or df.empty:
        return pd.DataFrame(columns=["date", "value"])
    out = df.sort_values("date").copy()
    out["value"] = out["value"].rolling(window, min_periods=max(2, window // 3)).mean()
    return out.dropna().reset_index(drop=True)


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
    weekly = merged.loc[merged.index.isin(w.index)].copy()
    weekly["value"] = weekly["walcl"] - weekly["tga"] - weekly["rrp"]
    return weekly[["value"]].reset_index()


def compute_sofr_iorb(sofr_df: pd.DataFrame, iorb_df: pd.DataFrame, ioer_df: pd.DataFrame):
    """Combine IOER (pre-Jul 2021) + IORB (Jul 2021+) and compute SOFR - IORB spread in bps."""
    frames = []
    if ioer_df is not None and not ioer_df.empty:
        frames.append(ioer_df)
    if iorb_df is not None and not iorb_df.empty:
        frames.append(iorb_df)
    if not frames:
        return pd.DataFrame(columns=["date", "value"]), pd.DataFrame(columns=["date", "value"])

    combined_iorb = (
        pd.concat(frames, ignore_index=True)
        .drop_duplicates(subset=["date"], keep="last")
        .sort_values("date")
        .reset_index(drop=True)
    )
    if sofr_df is None or sofr_df.empty:
        return combined_iorb, pd.DataFrame(columns=["date", "value"])

    s = sofr_df.sort_values("date").rename(columns={"value": "sofr"})
    i = combined_iorb.sort_values("date").rename(columns={"value": "iorb"})
    merged = pd.merge_asof(s, i, on="date", direction="backward").dropna(subset=["sofr", "iorb"])
    merged["value"] = (merged["sofr"] - merged["iorb"]) * 100.0
    return combined_iorb, merged[["date", "value"]].reset_index(drop=True)


def compute_risk_neutral_rate(dgs10_df: pd.DataFrame, tp_df: pd.DataFrame) -> pd.DataFrame:
    """Risk-Neutral Expected 10Y Rate = DGS10 - ACM Term Premium."""
    if dgs10_df.empty or tp_df.empty:
        return pd.DataFrame(columns=["date", "value"])
    a = dgs10_df.sort_values("date").rename(columns={"value": "dgs10"})
    b = tp_df.sort_values("date").rename(columns={"value": "tp"})
    merged = pd.merge(a, b, on="date", how="inner")
    merged["value"] = merged["dgs10"] - merged["tp"]
    return merged[["date", "value"]].reset_index(drop=True)


def compute_pit_erp(spx_df: pd.DataFrame, dgs10_df: pd.DataFrame, factset_df: pd.DataFrame):
    """
    Compute strict Point-in-Time historical S&P 500 Forward Earnings Yield & ERP
    using only real historical FactSet NTM EPS (zero backward extrapolation / look-ahead bias).
    """
    empty = pd.DataFrame(columns=["date", "value"])
    if spx_df.empty or dgs10_df.empty or factset_df is None or factset_df.empty:
        return empty, empty, empty

    fs = factset_df[["date", "ntm_eps"]].copy()
    fs["date"] = pd.to_datetime(fs["date"], errors="coerce")
    fs["ntm_eps"] = pd.to_numeric(fs["ntm_eps"], errors="coerce")
    fs = fs.dropna().sort_values("date").drop_duplicates(subset=["date"], keep="last")
    if fs.empty:
        return empty, empty, empty

    first_fs_date = fs["date"].min()
    a = spx_df.sort_values("date").rename(columns={"value": "spx"})
    b = dgs10_df.sort_values("date").rename(columns={"value": "dgs10"})
    market = pd.merge(a, b, on="date", how="inner")
    market = market[market["date"] >= first_fs_date].sort_values("date")
    if market.empty:
        return empty, empty, empty

    merged = pd.merge_asof(market, fs, on="date", direction="backward").dropna(subset=["spx", "dgs10", "ntm_eps"])
    merged = merged[merged["spx"] > 0].copy()
    merged["ey"] = (merged["ntm_eps"] / merged["spx"]) * 100.0
    merged["erp"] = merged["ey"] - merged["dgs10"]
    merged["fpe"] = merged["spx"] / merged["ntm_eps"]

    ey_df = merged[["date", "ey"]].rename(columns={"ey": "value"}).reset_index(drop=True)
    erp_df = merged[["date", "erp"]].rename(columns={"erp": "value"}).reset_index(drop=True)
    fpe_df = merged[["date", "fpe"]].rename(columns={"fpe": "value"}).reset_index(drop=True)
    log(f"[ERP] Point-in-Time ERP computed: {len(erp_df)} trading days ({erp_df['date'].iloc[0].strftime('%Y-%m-%d')} -> {erp_df['date'].iloc[-1].strftime('%Y-%m-%d')})")
    return ey_df, erp_df, fpe_df


def extract_close_df(raw: pd.DataFrame, symbols: list) -> pd.DataFrame:
    """Normalize yfinance download output into a tz-naive Close DataFrame."""
    if raw is None or raw.empty:
        return pd.DataFrame()
    if isinstance(raw.columns, pd.MultiIndex):
        if "Close" in raw.columns.get_level_values(0):
            df_c = raw["Close"].copy()
        else:
            return pd.DataFrame()
    elif "Close" in raw.columns:
        col_name = symbols[0] if len(symbols) == 1 else "Close"
        df_c = raw[["Close"]].rename(columns={"Close": col_name}).copy()
    else:
        return pd.DataFrame()

    idx = pd.to_datetime(df_c.index)
    if getattr(idx, "tz", None) is not None:
        idx = idx.tz_localize(None)
    df_c.index = idx
    return df_c.sort_index()


def fetch_yf_macro_batch(symbols: list, start_date: str = "2010-01-01") -> dict:
    """Fetch multiple Yahoo Finance macro series in a single threaded call with hard timeout."""
    log(f"[YF] Batch fetching {len(symbols)} macro tickers...")
    raw = run_with_timeout(
        lambda: yf.download(
            symbols,
            start=start_date,
            auto_adjust=True,
            progress=False,
            threads=True,
            timeout=15,
        ),
        timeout_sec=45,
        label="YF macro batch",
    )
    df_close = extract_close_df(raw, symbols)
    out = {}
    for sym in symbols:
        if not df_close.empty and sym in df_close.columns:
            s = pd.to_numeric(df_close[sym], errors="coerce").dropna()
            out[sym] = pd.DataFrame({"date": s.index, "value": s.values}).reset_index(drop=True)
        else:
            out[sym] = pd.DataFrame(columns=["date", "value"])
    ok_cnt = sum(1 for v in out.values() if not v.empty)
    log(f"[YF] Macro batch done: {ok_cnt}/{len(symbols)} tickers populated")
    return out


def compute_ratio(num_df: pd.DataFrame, den_df: pd.DataFrame, scale: float = 1.0, min_den: float = 0.01) -> pd.DataFrame:
    """Compute num / den * scale aligned on common trading dates."""
    if num_df.empty or den_df.empty:
        return pd.DataFrame(columns=["date", "value"])
    a = num_df.rename(columns={"value": "num"}).sort_values("date")
    b = den_df.rename(columns={"value": "den"}).sort_values("date")
    merged = pd.merge(a, b, on="date", how="inner")
    merged = merged[merged["den"] > min_den].copy()
    if merged.empty:
        return pd.DataFrame(columns=["date", "value"])
    merged["value"] = (merged["num"] / merged["den"]) * scale
    return merged[["date", "value"]].dropna().reset_index(drop=True)


def try_seed_csv(local_path: str, remote_filename: str, session: requests.Session) -> bool:
    """Bootstrap local cache from clean legacy CSV if local file does not exist yet."""
    if os.path.exists(local_path):
        return True
    url = f"{SEED_BASE_URL}/{remote_filename}"
    try:
        resp = session.get(url, headers=BROWSER_HEADERS, timeout=(5, 10))
        if resp.status_code == 200 and len(resp.text.strip()) > 40:
            with open(local_path, "w", encoding="utf-8") as f:
                f.write(resp.text)
            log(f"[SEED] Bootstrapped {os.path.basename(local_path)} from legacy archive")
            return True
    except Exception as exc:
        log(f"[WARN] Seed download skipped for {remote_filename}: {exc}")
    return False


def update_treasury_yield_curve(session: requests.Session) -> dict:
    """Fetch US Treasury official daily yield curves and build 5 benchmark snapshots."""
    try_seed_csv(TREASURY_CSV, "daily-treasury-rates.csv", session)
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
            log(f"[WARN] Could not read existing {TREASURY_CSV}: {exc}")

    for yr in years_to_fetch:
        urls = [
            f"https://home.treasury.gov/resource-center/data-chart-center/interest-rates/daily-treasury-rates.csv/{yr}/all?field_tdr_date_value={yr}&type=daily_treasury_yield_curve&page&_format=csv",
            f"https://home.treasury.gov/resource-center/data-chart-center/interest-rates/daily-treasury-rates.csv/all/{yr}?type=daily_treasury_yield_curve&field_tdr_date_value_month={yr}&page&_format=csv",
        ]
        for url in urls:
            try:
                resp = session.get(url, headers=BROWSER_HEADERS, timeout=(5, 12))
                if resp.status_code == 200 and len(resp.text.strip()) > 100:
                    df_yr = pd.read_csv(io.StringIO(resp.text))
                    if not df_yr.empty and "Date" in df_yr.columns:
                        df_yr["Date"] = pd.to_datetime(df_yr["Date"], errors="coerce")
                        frames.append(df_yr.dropna(subset=["Date"]))
                        log(f"[TREASURY] Fetched {yr} ({len(df_yr)} rows)")
                        break
            except Exception as exc:
                log(f"[WARN] Treasury fetch error ({yr}): {exc}")

    if not frames:
        return {"tenors": [], "snapshots": []}

    df_all = pd.concat(frames, ignore_index=True)
    df_all = df_all.drop_duplicates(subset=["Date"], keep="last").sort_values("Date").reset_index(drop=True)

    df_save = df_all.copy()
    df_save["Date"] = df_save["Date"].dt.strftime("%Y-%m-%d")
    df_save.to_csv(TREASURY_CSV, index=False)

    candidate_tenors = ["1 Mo", "2 Mo", "3 Mo", "4 Mo", "6 Mo", "1 Yr", "2 Yr", "3 Yr", "5 Yr", "7 Yr", "10 Yr", "20 Yr", "30 Yr"]
    tenors = [t for t in candidate_tenors if t in df_all.columns]
    latest_dt = df_all["Date"].max()
    ytd_start = pd.Timestamp(year=latest_dt.year, month=1, day=1)

    def pick_row_on_or_before(target_dt: pd.Timestamp):
        sub = df_all[df_all["Date"] <= target_dt]
        return sub.iloc[-1] if not sub.empty else None

    def pick_first_of_year():
        sub = df_all[df_all["Date"] >= ytd_start]
        return sub.iloc[0] if not sub.empty else df_all.iloc[0]

    raw_benchmarks = [
        ("最新", df_all.iloc[-1]),
        ("1个月前", pick_row_on_or_before(latest_dt - pd.DateOffset(months=1))),
        ("3个月前", pick_row_on_or_before(latest_dt - pd.DateOffset(months=3))),
        ("6个月前", pick_row_on_or_before(latest_dt - pd.DateOffset(months=6))),
        ("年初至今", pick_first_of_year()),
    ]

    snapshots = []
    seen_dates = set()
    for label, row in raw_benchmarks:
        if row is None:
            continue
        d_str = row["Date"].strftime("%Y-%m-%d")
        if d_str in seen_dates:
            continue
        seen_dates.add(d_str)
        snapshots.append({
            "label": label,
            "date": d_str,
            "values": [clean_float(row[t], 2) for t in tenors],
        })

    return {"tenors": tenors, "snapshots": snapshots}


def scrub_factset_outliers(df: pd.DataFrame, spx_series: pd.Series) -> pd.DataFrame:
    """Remove regex mis-parses using SPX cross-validation and >5% single-week V-spike gate."""
    if df is None or df.empty:
        return pd.DataFrame(columns=["date", "forward_pe", "spx_price", "ntm_eps", "source"])

    clean = df.copy()
    clean["date"] = pd.to_datetime(clean["date"], errors="coerce")
    for col in ("forward_pe", "spx_price", "ntm_eps"):
        clean[col] = pd.to_numeric(clean[col], errors="coerce")
    clean = clean.dropna(subset=["date", "forward_pe", "spx_price", "ntm_eps"])
    clean = clean[(clean["forward_pe"] >= 10.0) & (clean["forward_pe"] <= 35.0)]
    clean = clean.drop_duplicates(subset=["date"], keep="last").sort_values("date").reset_index(drop=True)

    # 1. Cross-validate spx_price against actual ^GSPC close in [date - 4d, date]
    if spx_series is not None and not spx_series.empty:
        keep_mask = []
        for _, row in clean.iterrows():
            dt = row["date"]
            window = spx_series.loc[(spx_series.index >= dt - pd.Timedelta(days=5)) & (spx_series.index <= dt)]
            if not window.empty:
                actual_px = float(window.iloc[-1])
                dev = abs(float(row["spx_price"]) - actual_px) / actual_px
                if dev > 0.03:
                    log(f"[FACTSET][GATE] Dropping {dt.strftime('%Y-%m-%d')}: PDF SPX={row['spx_price']:.2f} deviates {dev*100:.1f}% from ^GSPC={actual_px:.2f}")
                    keep_mask.append(False)
                    continue
            keep_mask.append(True)
        clean = clean[keep_mask].reset_index(drop=True)

    # 2. >5% weekly jump / V-spike outlier gate
    if len(clean) >= 3:
        keep_idx = []
        vals = clean["ntm_eps"].tolist()
        dts = clean["date"].tolist()
        for i in range(len(clean)):
            v = vals[i]
            if 0 < i < len(clean) - 1:
                prev_v, next_v = vals[i - 1], vals[i + 1]
                # Neighbor consistency check (catches single-week regex glitches like 427 -> 377 -> 426)
                mid_ref = 0.5 * (prev_v + next_v)
                gap_days = (dts[i + 1] - dts[i - 1]).days
                if gap_days <= 35 and mid_ref > 0 and abs(v - mid_ref) / mid_ref > 0.05:
                    log(f"[FACTSET][GATE] Dropping >5% V-outlier on {dts[i].strftime('%Y-%m-%d')}: NTM EPS=${v:.2f} vs neighbors (${prev_v:.2f}, ${next_v:.2f})")
                    continue
            elif i == len(clean) - 1:
                prev_v = vals[i - 1]
                gap_days = (dts[i] - dts[i - 1]).days
                if gap_days <= 14 and prev_v > 0 and abs(v - prev_v) / prev_v > 0.05:
                    log(f"[FACTSET][GATE] Dropping >5% latest-week jump on {dts[i].strftime('%Y-%m-%d')}: NTM EPS=${v:.2f} vs prev ${prev_v:.2f}")
                    continue
            keep_idx.append(i)
        clean = clean.iloc[keep_idx].reset_index(drop=True)

    clean["date"] = clean["date"].dt.strftime("%Y-%m-%d")
    return clean


def update_factset_ntm_eps(session: requests.Session, spx_df: pd.DataFrame):
    """
    Backfill ~2.5 years of real weekly FactSet Earnings Insight PDFs in parallel,
    cross-verify SPX closing prices against ^GSPC, and enforce a >5% outlier gate.
    Returns (payload_dict, clean_dataframe).
    """
    try_seed_csv(EPS_CSV, "sp500_ntm_eps.csv", session)
    spx_series = pd.Series(dtype=float)
    if spx_df is not None and not spx_df.empty:
        spx_series = spx_df.set_index(pd.to_datetime(spx_df["date"]))["value"].sort_index()

    if os.path.exists(EPS_CSV):
        df_existing = scrub_factset_outliers(pd.read_csv(EPS_CSV), spx_series)
    else:
        df_existing = pd.DataFrame(columns=["date", "forward_pe", "spx_price", "ntm_eps", "source"])

    # Backfill 135 weeks (~2.6 years) until we have >= 60 clean weekly points; then incremental 6 weeks
    need_backfill = len(df_existing) < 60
    lookback_weeks = 135 if need_backfill else 6

    existing_dates = set(df_existing["date"].astype(str).tolist()) if not df_existing.empty else set()
    today = datetime.date.today()
    offset = (today.weekday() - 4) % 7
    latest_friday = today - datetime.timedelta(days=offset)
    target_fridays = [latest_friday - datetime.timedelta(weeks=i) for i in range(lookback_weeks)]
    missing_fridays = [fri for fri in target_fridays if fri.strftime("%Y-%m-%d") not in existing_dates]

    def fetch_single_week(fri: datetime.date):
        local_sess = get_retry_session(total_retries=1, backoff_factor=0.3)
        # Try Friday first; if holiday (e.g. Good Friday), fallback to Thursday
        candidates = [fri, fri - datetime.timedelta(days=1)]
        for cand in candidates:
            url = FACTSET_PDF_TEMPLATE.format(mmddyy=cand.strftime("%m%d%y"))
            try:
                resp = local_sess.get(url, headers=BROWSER_HEADERS, timeout=(4, 10))
                if resp.status_code != 200 or len(resp.content) < 5000:
                    continue
                reader = PdfReader(io.BytesIO(resp.content))
                forward_pe = None
                spx_price = None
                for page in reader.pages[:18]:
                    text = page.extract_text() or ""
                    if not forward_pe:
                        m_pe = re.search(
                            r"forward\s*12\s*[-– ]\s*month\s*P/E\s*ratio\s*[\w\s\(\),]*?is\s*(\d+\.\d+)",
                            text,
                            re.IGNORECASE,
                        )
                        if m_pe:
                            val_pe = float(m_pe.group(1))
                            if 10.0 <= val_pe <= 35.0:
                                forward_pe = val_pe
                    if not spx_price:
                        # Prefer the exact valuation sentence closing price
                        m_px = re.search(r"closing\s*price\s*of\s*([\d,]+\.\d+)", text, re.IGNORECASE)
                        if m_px:
                            spx_price = float(m_px.group(1).replace(",", ""))
                    if forward_pe and spx_price:
                        break

                if not forward_pe:
                    continue

                # Cross-validate SPX price against Yahoo Finance ^GSPC close in [cand - 4d, cand]
                ts_cand = pd.Timestamp(cand)
                actual_px = None
                if not spx_series.empty:
                    win = spx_series.loc[(spx_series.index >= ts_cand - pd.Timedelta(days=4)) & (spx_series.index <= ts_cand)]
                    if not win.empty:
                        # FactSet Friday report uses Thursday's closing price when cand is Friday
                        if cand.weekday() == 4 and len(win) >= 2 and win.index[-1] == ts_cand:
                            actual_px = float(win.iloc[-2])
                        else:
                            actual_px = float(win.iloc[-1])

                if actual_px is not None:
                    if spx_price is None or abs(spx_price - actual_px) / actual_px > 0.025:
                        spx_price = round(actual_px, 2)

                if forward_pe and spx_price:
                    return {
                        "date": cand.strftime("%Y-%m-%d"),
                        "forward_pe": round(forward_pe, 2),
                        "spx_price": round(spx_price, 2),
                        "ntm_eps": round(spx_price / forward_pe, 2),
                        "source": "FactSet Earnings Insight",
                    }
            except Exception:
                continue
        return None

    new_rows = []
    if missing_fridays:
        log(f"[FACTSET] Fetching {len(missing_fridays)} weekly PDFs ({'2.5y backfill' if need_backfill else 'incremental'}, 6 workers, 75s cap)...")
        t0 = time.monotonic()
        with ThreadPoolExecutor(max_workers=6) as pool:
            futs = {pool.submit(fetch_single_week, fri): fri for fri in missing_fridays}
            for fut in as_completed(futs):
                if time.monotonic() - t0 > 75.0:
                    log("[WARN] FactSet backfill hit 75s budget; saving fetched rows so far")
                    break
                try:
                    res = fut.result(timeout=18)
                    if res:
                        new_rows.append(res)
                except Exception:
                    pass
        log(f"[FACTSET] Parsed {len(new_rows)} new weekly FactSet reports")

    if new_rows:
        df_combined = pd.concat([df_existing, pd.DataFrame(new_rows)], ignore_index=True)
    else:
        df_combined = df_existing.copy()

    df_combined = scrub_factset_outliers(df_combined, spx_series)
    if not df_combined.empty:
        df_combined.to_csv(EPS_CSV, index=False)
        log(f"[FACTSET] Saved clean sp500_ntm_eps.csv: {len(df_combined)} weeks ({df_combined['date'].iloc[0]} -> {df_combined['date'].iloc[-1]})")

    if df_combined.empty:
        return {"dates": [], "forward_pe": [], "ntm_eps": [], "spx_price": [], "latest": None}, df_combined

    dates = df_combined["date"].astype(str).tolist()
    fpe = [clean_float(x, 2) for x in df_combined["forward_pe"].tolist()]
    eps = [clean_float(x, 2) for x in df_combined["ntm_eps"].tolist()]
    spx = [clean_float(x, 2) for x in df_combined["spx_price"].tolist()]
    payload = {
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
    return payload, df_combined


def update_cnn_fear_greed(session: requests.Session) -> dict:
    """Fetch CNN Fear & Greed Index with local CSV cache fallback (never fabricates data)."""
    df_existing = pd.DataFrame(columns=["date", "score", "rating"])
    if os.path.exists(CNN_FGI_CSV):
        try:
            df_existing = pd.read_csv(CNN_FGI_CSV)
        except Exception:
            pass

    url = "https://production.dataviz.cnn.io/index/fearandgreed/graphdata"
    headers = {
        "User-Agent": BROWSER_HEADERS["User-Agent"],
        "Accept": "application/json",
        "Referer": "https://www.cnn.com/",
    }
    try:
        resp = session.get(url, headers=headers, timeout=(5, 10))
        if resp.status_code == 200:
            data = resp.json()
            hist = data.get("fear_and_greed_historical", {}).get("data", [])
            if hist:
                df_new = pd.DataFrame(hist)
                df_new["date"] = pd.to_datetime(df_new["x"], unit="ms").dt.strftime("%Y-%m-%d")
                df_new["score"] = pd.to_numeric(df_new["y"], errors="coerce").round(1)
                df_new["rating"] = df_new.get("rating", "").astype(str)
                df_new = df_new[["date", "score", "rating"]].dropna(subset=["date", "score"])
                if not df_new.empty:
                    df_combined = pd.concat([df_existing, df_new], ignore_index=True)
                    df_combined = (
                        df_combined.drop_duplicates(subset=["date"], keep="last")
                        .sort_values("date")
                        .reset_index(drop=True)
                    )
                    df_combined.to_csv(CNN_FGI_CSV, index=False)
                    df_existing = df_combined
                    log(f"[CNN] Fear & Greed updated ({len(df_existing)} rows)")
        else:
            log(f"[WARN] CNN Fear & Greed HTTP {resp.status_code}; keeping cache")
    except Exception as exc:
        log(f"[WARN] CNN Fear & Greed error: {exc}")

    if df_existing.empty:
        return {"dates": [], "values": [], "latest": None, "latest_rating": None, "latest_date": None}

    df_existing = df_existing.sort_values("date").reset_index(drop=True)
    dates = df_existing["date"].astype(str).tolist()
    vals = [clean_float(x, 1) for x in df_existing["score"].tolist()]
    latest_rating = str(df_existing["rating"].iloc[-1]) if "rating" in df_existing.columns else ""
    return {
        "dates": dates,
        "values": vals,
        "latest": vals[-1],
        "latest_rating": latest_rating,
        "latest_date": dates[-1],
    }


def update_dix_data(session: requests.Session) -> dict:
    """Fetch SqueezeMetrics DIX & GEX CSV with local CSV cache fallback."""
    df_existing = pd.DataFrame(columns=["date", "dix_pct", "gex_bn"])
    if os.path.exists(DIX_CSV):
        try:
            df_existing = pd.read_csv(DIX_CSV)
        except Exception:
            pass

    url = "https://squeezemetrics.com/monitor/static/DIX.csv"
    try:
        resp = session.get(url, headers=BROWSER_HEADERS, timeout=(5, 10))
        if resp.status_code == 200 and len(resp.text.strip()) > 100:
            raw = pd.read_csv(io.StringIO(resp.text))
            if not raw.empty and "date" in raw.columns and "dix" in raw.columns:
                raw["date"] = pd.to_datetime(raw["date"], errors="coerce")
                raw = raw.dropna(subset=["date"])
                raw = raw[raw["date"] >= pd.Timestamp("2015-01-01")].copy()
                df_new = pd.DataFrame({
                    "date": raw["date"].dt.strftime("%Y-%m-%d"),
                    "dix_pct": (pd.to_numeric(raw["dix"], errors="coerce") * 100.0).round(2),
                    "gex_bn": (pd.to_numeric(raw["gex"], errors="coerce") / 1e9).round(2) if "gex" in raw.columns else np.nan,
                }).dropna(subset=["date", "dix_pct"])
                if not df_new.empty:
                    df_combined = pd.concat([df_existing, df_new], ignore_index=True)
                    df_combined = (
                        df_combined.drop_duplicates(subset=["date"], keep="last")
                        .sort_values("date")
                        .reset_index(drop=True)
                    )
                    df_combined.to_csv(DIX_CSV, index=False)
                    df_existing = df_combined
                    log(f"[DIX] Updated ({len(df_existing)} rows, latest {df_existing['date'].iloc[-1]})")
    except Exception as exc:
        log(f"[WARN] DIX fetch error: {exc}")

    if df_existing.empty:
        return {"dates": [], "dix_pct": [], "gex_bn": [], "latest": None}

    df_existing = df_existing.sort_values("date").reset_index(drop=True)
    dates = df_existing["date"].astype(str).tolist()
    dix_vals = [clean_float(x, 2) for x in df_existing["dix_pct"].tolist()]
    gex_vals = [clean_float(x, 2) for x in df_existing["gex_bn"].tolist()] if "gex_bn" in df_existing.columns else []
    return {
        "dates": dates,
        "dix_pct": dix_vals,
        "gex_bn": gex_vals,
        "latest": {
            "date": dates[-1],
            "dix_pct": dix_vals[-1],
            "gex_bn": gex_vals[-1] if gex_vals else None,
        },
    }


def fetch_sp500_symbols(session: requests.Session) -> list:
    """Dynamically fetch current S&P 500 constituent tickers from Wikipedia (fallback legacy CSV)."""
    url = "https://en.wikipedia.org/wiki/List_of_S%26P_500_companies"
    try:
        resp = session.get(url, headers=BROWSER_HEADERS, timeout=(5, 10))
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
                log(f"[BREADTH] Loaded {len(tickers)} S&P 500 tickers from Wikipedia")
                return tickers
    except Exception as exc:
        log(f"[WARN] Wikipedia S&P 500 list failed: {exc}")

    try:
        resp = session.get(f"{SEED_BASE_URL}/sp500_symbols.csv", headers=BROWSER_HEADERS, timeout=(5, 10))
        if resp.status_code == 200 and len(resp.text.strip()) > 20:
            df_sym = pd.read_csv(io.StringIO(resp.text))
            col = "Symbol" if "Symbol" in df_sym.columns else df_sym.columns[0]
            tickers = df_sym[col].astype(str).str.strip().str.replace(".", "-", regex=False).dropna().unique().tolist()
            log(f"[BREADTH] Loaded {len(tickers)} tickers from legacy fallback CSV")
            return tickers
    except Exception as exc:
        log(f"[WARN] Fallback symbol list failed: {exc}")
    return []


def load_seeded_breadth(session: requests.Session) -> pd.DataFrame:
    """Load local breadth CSV or seed historical 20/50/200MA series from legacy archive."""
    cols = ["date", "pct_above_20d", "pct_above_50d", "pct_above_60d", "pct_above_200d", "valid_count"]
    if os.path.exists(BREADTH_CSV):
        try:
            df = pd.read_csv(BREADTH_CSV)
            for c in cols:
                if c not in df.columns:
                    df[c] = np.nan
            return df[cols]
        except Exception:
            pass

    try:
        resp = session.get(f"{SEED_BASE_URL}/market_breadth.csv", headers=BROWSER_HEADERS, timeout=(5, 10))
        if resp.status_code == 200 and len(resp.text.strip()) > 50:
            df_old = pd.read_csv(io.StringIO(resp.text))
            date_col = "date" if "date" in df_old.columns else ("Date" if "Date" in df_old.columns else df_old.columns[0])
            seeded = pd.DataFrame({
                "date": pd.to_datetime(df_old[date_col], errors="coerce").dt.strftime("%Y-%m-%d"),
                "pct_above_20d": pd.to_numeric(df_old["pct_above_20ma"], errors="coerce") if "pct_above_20ma" in df_old.columns else np.nan,
                "pct_above_50d": pd.to_numeric(df_old["pct_above_50ma"], errors="coerce") if "pct_above_50ma" in df_old.columns else np.nan,
                "pct_above_60d": pd.to_numeric(df_old["pct_above_60ma"], errors="coerce") if "pct_above_60ma" in df_old.columns else np.nan,
                "pct_above_200d": pd.to_numeric(df_old["pct_above_200ma"], errors="coerce") if "pct_above_200ma" in df_old.columns else np.nan,
                "valid_count": 500,
            }).dropna(subset=["date"])
            if not seeded.empty:
                seeded.to_csv(BREADTH_CSV, index=False)
                log(f"[SEED] Bootstrapped market_breadth.csv ({len(seeded)} historical days)")
                return seeded[cols]
    except Exception as exc:
        log(f"[WARN] Could not seed historical breadth: {exc}")

    return pd.DataFrame(columns=cols)


def update_market_breadth(session: requests.Session) -> dict:
    """Compute S&P 500 market breadth (% > 20/50/60/200MA) and automatically patch historical gaps."""
    df_existing = load_seeded_breadth(session)
    tickers = fetch_sp500_symbols(session)

    # Detect whether 60MA or 2025 summer 50/200MA gaps still need one-time backfill
    need_gap_patch = False
    if df_existing.empty:
        need_gap_patch = True
    else:
        recent_2y = df_existing[df_existing["date"] >= (datetime.date.today() - datetime.timedelta(days=700)).strftime("%Y-%m-%d")]
        if recent_2y.empty or recent_2y["pct_above_60d"].isna().sum() > 20 or recent_2y["pct_above_200d"].isna().sum() > 5:
            need_gap_patch = True

    if tickers:
        lookback_days = 1050 if need_gap_patch else 320
        budget_sec = 140.0 if need_gap_patch else 100.0
        start_str = (datetime.date.today() - datetime.timedelta(days=lookback_days)).strftime("%Y-%m-%d")
        log(f"[BREADTH] Downloading {len(tickers)} tickers since {start_str} ({'gap backfill' if need_gap_patch else 'incremental'})...")
        close_frames = []
        batch_size = 50
        total_batches = (len(tickers) + batch_size - 1) // batch_size
        breadth_start = time.monotonic()

        for b_idx in range(total_batches):
            if time.monotonic() - breadth_start > budget_sec:
                log(f"[WARN] Breadth download hit {budget_sec:.0f}s budget at batch {b_idx}/{total_batches}; proceeding cleanly")
                break
            batch = tickers[b_idx * batch_size : (b_idx + 1) * batch_size]
            raw = run_with_timeout(
                lambda b=batch: yf.download(
                    b,
                    start=start_str,
                    auto_adjust=True,
                    progress=False,
                    threads=True,
                    timeout=14,
                ),
                timeout_sec=28,
                label=f"Breadth batch {b_idx + 1}/{total_batches}",
            )
            sub = extract_close_df(raw, batch)
            if not sub.empty:
                close_frames.append(sub)
            log(f"[BREADTH] Batch {b_idx + 1}/{total_batches} done ({len(sub.columns) if not sub.empty else 0} cols)")

        if close_frames:
            df_close = pd.concat(close_frames, axis=1)
            df_close = df_close.loc[:, ~df_close.columns.duplicated()].sort_index()

            ma20 = df_close.rolling(20, min_periods=18).mean()
            ma50 = df_close.rolling(50, min_periods=45).mean()
            ma60 = df_close.rolling(60, min_periods=50).mean()
            ma200 = df_close.rolling(200, min_periods=180).mean()

            def pct_above(ma_df):
                valid = df_close.notna() & ma_df.notna()
                return ((df_close > ma_df) & valid).sum(axis=1) / valid.sum(axis=1).replace(0, np.nan) * 100.0

            valid_cnt = (df_close.notna() & ma200.notna()).sum(axis=1)
            df_new = pd.DataFrame({
                "date": df_close.index.strftime("%Y-%m-%d"),
                "pct_above_20d": pct_above(ma20).round(2).values,
                "pct_above_50d": pct_above(ma50).round(2).values,
                "pct_above_60d": pct_above(ma60).round(2).values,
                "pct_above_200d": pct_above(ma200).round(2).values,
                "valid_count": valid_cnt.astype(int).values,
            }).dropna(subset=["pct_above_20d", "pct_above_50d", "pct_above_60d", "pct_above_200d"])
            df_new = df_new[df_new["valid_count"] >= 250]

            if not df_new.empty:
                if not df_existing.empty:
                    ex_idx = df_existing.drop_duplicates(subset=["date"], keep="last").set_index("date")
                    nw_idx = df_new.drop_duplicates(subset=["date"], keep="last").set_index("date")
                    merged_idx = nw_idx.combine_first(ex_idx).sort_index().reset_index()
                    df_combined = merged_idx[["date", "pct_above_20d", "pct_above_50d", "pct_above_60d", "pct_above_200d", "valid_count"]]
                else:
                    df_combined = df_new.sort_values("date").reset_index(drop=True)
                df_combined.to_csv(BREADTH_CSV, index=False)
                df_existing = df_combined
                log(f"[BREADTH] Updated: {len(df_existing)} days (60MA valid={df_existing['pct_above_60d'].notna().sum()}, latest {df_existing['date'].iloc[-1]})")

    if df_existing.empty:
        return {
            "dates": [],
            "pct_above_20d": [],
            "pct_above_50d": [],
            "pct_above_60d": [],
            "pct_above_200d": [],
            "latest": None,
        }

    df_existing = df_existing.sort_values("date").reset_index(drop=True)
    dates = df_existing["date"].astype(str).tolist()
    p20 = [clean_float(x, 2) for x in df_existing["pct_above_20d"].tolist()]
    p50 = [clean_float(x, 2) for x in df_existing["pct_above_50d"].tolist()]
    p60 = [clean_float(x, 2) for x in df_existing["pct_above_60d"].tolist()]
    p200 = [clean_float(x, 2) for x in df_existing["pct_above_200d"].tolist()]
    return {
        "dates": dates,
        "pct_above_20d": p20,
        "pct_above_50d": p50,
        "pct_above_60d": p60,
        "pct_above_200d": p200,
        "latest": {
            "date": dates[-1],
            "pct_above_20d": p20[-1],
            "pct_above_50d": p50[-1],
            "pct_above_60d": p60[-1],
            "pct_above_200d": p200[-1],
        },
    }


def compute_cicc_quadrant() -> dict:
    """Compute CICC 23-asset Win-Rate vs Odds tactical asset allocation quadrant."""
    symbols = [item["symbol"] for item in CICC_SECTOR_UNIVERSE]
    log(f"[CICC] Downloading {len(symbols)} ETFs (5y, threaded)...")
    raw = run_with_timeout(
        lambda: yf.download(
            symbols,
            period="5y",
            auto_adjust=True,
            progress=False,
            threads=True,
            timeout=15,
        ),
        timeout_sec=45,
        label="CICC 23-asset batch",
    )
    df_raw = extract_close_df(raw, symbols)
    if df_raw.empty:
        log("[WARN] CICC download returned empty")
        return {"as_of": None, "items": []}

    spy_close = df_raw["SPY"].dropna() if "SPY" in df_raw.columns else None
    as_of = None
    spy_bias200 = 0.0
    spy_ret_3m = 0.0
    if spy_close is not None and len(spy_close) > 60:
        as_of = pd.to_datetime(spy_close.index[-1]).strftime("%Y-%m-%d")
        ma200_spy = float(spy_close.rolling(200).mean().iloc[-1])
        curr_spy = float(spy_close.iloc[-1])
        spy_bias200 = float((curr_spy - ma200_spy) / ma200_spy * 100.0) if ma200_spy > 0 else 0.0
        idx_3m_spy = min(63, len(spy_close) - 1)
        spy_ret_3m = float((curr_spy - spy_close.iloc[-idx_3m_spy]) / spy_close.iloc[-idx_3m_spy] * 100.0)

    items = []
    for meta in CICC_SECTOR_UNIVERSE:
        sym = meta["symbol"]
        if sym not in df_raw.columns:
            continue
        close = pd.to_numeric(df_raw[sym], errors="coerce").dropna()
        if len(close) < 60:
            continue

        curr_price = float(close.iloc[-1])
        percentile_5y = float((close < curr_price).mean() * 100.0)
        ma200 = float(close.rolling(200).mean().iloc[-1]) if len(close) >= 200 else curr_price
        bias200 = float((curr_price - ma200) / ma200 * 100.0) if ma200 > 0 else 0.0

        rel_percentile_5y = percentile_5y
        rel_bias200 = bias200
        if spy_close is not None and len(spy_close) > 60:
            ratio_series = (close / spy_close.reindex(close.index).ffill()).dropna()
            if len(ratio_series) > 60:
                curr_ratio = float(ratio_series.iloc[-1])
                rel_percentile_5y = float((ratio_series < curr_ratio).mean() * 100.0)
                ma200_ratio = float(ratio_series.rolling(200).mean().iloc[-1]) if len(ratio_series) >= 200 else curr_ratio
                if ma200_ratio > 0:
                    rel_bias200 = float((curr_ratio - ma200_ratio) / ma200_ratio * 100.0)

        if sym in ("TLT", "IEF"):
            odds_score = float(np.clip(100.0 - percentile_5y - bias200 * 0.5, 5.0, 95.0))
        elif sym in ("GLD", "USO", "UUP", "HYG"):
            odds_score = float(np.clip(100.0 - percentile_5y * 0.70 - bias200 * 0.80, 5.0, 95.0))
        elif sym == "SPY":
            odds_score = float(np.clip(55.0 - spy_bias200 * 1.5, 20.0, 80.0))
        else:
            odds_rel = 100.0 - rel_percentile_5y
            odds_bias = 50.0 - (rel_bias200 * 1.2)
            odds_score = float(np.clip(odds_rel * 0.70 + odds_bias * 0.30, 5.0, 95.0))

        if len(close) >= 252:
            c21 = float(close.iloc[-21])
            c252 = float(close.iloc[-252])
            mom_12_1 = float((c21 - c252) / c252 * 100.0) if c252 > 0 else 0.0
        else:
            mom_12_1 = float((curr_price - float(close.iloc[0])) / float(close.iloc[0]) * 100.0)

        idx_3m = min(63, len(close) - 1)
        c3m = float(close.iloc[-idx_3m])
        ret_3m = float((curr_price - c3m) / c3m * 100.0) if c3m > 0 else 0.0
        rel_ret_3m = (ret_3m - spy_ret_3m) if sym not in ("SPY", "TLT", "IEF", "GLD") else 0.0

        ma50 = float(close.rolling(50).mean().iloc[-1]) if len(close) >= 50 else curr_price
        trend_pts = 0.0
        if curr_price > ma50:
            trend_pts += 5.0
        if ma50 > ma200:
            trend_pts += 5.0

        win_score = float(np.clip(50.0 + (mom_12_1 * 0.35) + (ret_3m * 0.30) + (rel_ret_3m * 0.25) + trend_pts, 10.0, 95.0))

        if win_score >= 50.0 and odds_score >= 50.0:
            quadrant, q_code, action = "第一象限: 戴维斯双击", "Q1", "积极进攻 / 重仓配置"
        elif win_score >= 50.0 and odds_score < 50.0:
            quadrant, q_code, action = "第二象限: 动量顺势", "Q2", "顺势持有 / 紧设止损防回调"
        elif win_score < 50.0 and odds_score < 50.0:
            quadrant, q_code, action = "第三象限: 戴维斯双杀", "Q3", "坚决回避 / 减仓或对冲"
        else:
            quadrant, q_code, action = "第四象限: 价值洼地", "Q4", "左侧定投 / 耐心等待拐点"

        if odds_score >= 75.0:
            val_tag = "深度低估"
        elif odds_score >= 55.0:
            val_tag = "相对低估"
        elif odds_score >= 45.0:
            val_tag = "估值合理"
        elif odds_score >= 25.0:
            val_tag = "相对高估"
        else:
            val_tag = "极度高估"

        items.append({
            "ticker": sym,
            "name": meta["name"],
            "category": meta["category"],
            "desc": meta["desc"],
            "price": clean_float(curr_price, 2),
            "odds_score": clean_float(odds_score, 1),
            "win_score": clean_float(win_score, 1),
            "composite_score": clean_float((odds_score + win_score) / 2.0, 1),
            "quadrant": quadrant,
            "q_code": q_code,
            "valuation_tag": val_tag,
            "action": action,
            "mom_12_1": clean_float(mom_12_1, 1),
            "ret_3m": clean_float(ret_3m, 1),
            "bias_200": clean_float(bias200, 1),
            "rel_percentile_5y": clean_float(rel_percentile_5y, 1),
            "percentile_5y": clean_float(percentile_5y, 1),
        })

    log(f"[CICC] Computed {len(items)}/{len(CICC_SECTOR_UNIVERSE)} assets")
    return {"as_of": as_of, "items": items}


def load_previous_payload() -> dict:
    """Load previous macro_data.json so transient API failures never wipe out valid charts."""
    if not os.path.exists(OUT_JSON):
        return {}
    try:
        with open(OUT_JSON, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception as exc:
        log(f"[WARN] Could not load previous {OUT_JSON}: {exc}")
        return {}


def main():
    os.makedirs(DATA_DIR, exist_ok=True)
    os.makedirs(OUT_DIR, exist_ok=True)
    fast_session = get_retry_session(total_retries=2, backoff_factor=0.6)
    prev_payload = load_previous_payload()
    prev_series = prev_payload.get("series", {}) if isinstance(prev_payload, dict) else {}

    log("=== Starting Verified US Macro Dashboard Data Pipeline ===")

    # 1. Parallel FRED fetch
    fred_dfs = fetch_all_fred_parallel()

    # Persist HY/IG OAS locally beyond FRED's rolling 3-year window
    fred_dfs["hy_oas"], fred_dfs["ig_oas"] = persist_credit_spreads(
        fred_dfs.get("hy_oas", pd.DataFrame()),
        fred_dfs.get("ig_oas", pd.DataFrame()),
    )

    series_payload = {}
    for key, (_sid, _start, _tr, digits) in FRED_SERIES_CONFIG.items():
        if key not in ("iorb_raw", "ioer_raw"):
            series_payload[key] = series_to_payload(fred_dfs.get(key, pd.DataFrame()), "date", "value", digits)

    # 2. Derived FRED series
    log("[CALC] Computing derived FRED series...")
    net_liq_df = compute_net_liquidity(
        fred_dfs.get("walcl", pd.DataFrame()),
        fred_dfs.get("tga", pd.DataFrame()),
        fred_dfs.get("rrp", pd.DataFrame()),
    )
    series_payload["net_liquidity"] = series_to_payload(net_liq_df, "date", "value", 3)

    iorb_combined, sofr_iorb_bps = compute_sofr_iorb(
        fred_dfs.get("sofr", pd.DataFrame()),
        fred_dfs.get("iorb_raw", pd.DataFrame()),
        fred_dfs.get("ioer_raw", pd.DataFrame()),
    )
    series_payload["iorb"] = series_to_payload(iorb_combined, "date", "value", 2)
    series_payload["sofr_iorb_bps"] = series_to_payload(sofr_iorb_bps, "date", "value", 1)

    series_payload["m2_yoy"] = series_to_payload(compute_yoy_auto(fred_dfs.get("m2", pd.DataFrame())), "date", "value", 2)
    series_payload["epu_ma30"] = series_to_payload(compute_rolling_ma(fred_dfs.get("epu", pd.DataFrame()), 30), "date", "value", 1)
    series_payload["risk_neutral_10y"] = series_to_payload(
        compute_risk_neutral_rate(fred_dfs.get("dgs10", pd.DataFrame()), fred_dfs.get("term_premium", pd.DataFrame())),
        "date",
        "value",
        2,
    )
    series_payload["busloans_yoy"] = series_to_payload(compute_yoy_auto(fred_dfs.get("busloans", pd.DataFrame())), "date", "value", 2)
    series_payload["core_capex_yoy"] = series_to_payload(compute_yoy_auto(fred_dfs.get("core_capex", pd.DataFrame())), "date", "value", 2)
    series_payload["psavert_ma12"] = series_to_payload(compute_rolling_ma(fred_dfs.get("psavert", pd.DataFrame()), 12), "date", "value", 2)

    # 3. Batched Yahoo Finance macro tickers
    yf_macro = fetch_yf_macro_batch(
        ["^GSPC", "^MOVE", "^SKEW", "HG=F", "GC=F", "CL=F", "HYG", "TLT", "DX-Y.NYB", "^VIX", "^TNX"],
        "2010-01-01",
    )
    spx_df = yf_macro["^GSPC"]
    move_df = yf_macro["^MOVE"]
    skew_df = yf_macro["^SKEW"]
    hg_df = yf_macro["HG=F"]
    gc_df = yf_macro["GC=F"]
    cl_df = yf_macro["CL=F"]
    hyg_df = yf_macro["HYG"]
    tlt_df = yf_macro["TLT"]

    series_payload["spx"] = series_to_payload(spx_df, "date", "value", 2)
    series_payload["move"] = series_to_payload(move_df, "date", "value", 1)
    series_payload["move_ma20"] = series_to_payload(compute_rolling_ma(move_df, 20), "date", "value", 1)
    series_payload["skew"] = series_to_payload(skew_df, "date", "value", 1)

    cg_df = compute_ratio(hg_df, gc_df, scale=1000.0, min_den=100.0)
    series_payload["copper_gold"] = series_to_payload(cg_df, "date", "value", 3)
    series_payload["copper_gold_ma50"] = series_to_payload(compute_rolling_ma(cg_df, 50), "date", "value", 3)

    ht_df = compute_ratio(hyg_df, tlt_df, scale=1.0, min_den=1.0)
    series_payload["hyg_tlt"] = series_to_payload(ht_df, "date", "value", 4)
    series_payload["hyg_tlt_ma50"] = series_to_payload(compute_rolling_ma(ht_df, 50), "date", "value", 4)

    go_df = compute_ratio(gc_df, cl_df, scale=1.0, min_den=10.0)
    series_payload["gold_oil"] = series_to_payload(go_df, "date", "value", 2)

    # Smart fallback for DXY / VIX / 10Y
    dxy_source = "FRED DTWEXBGS (廣義貿易加權美元指數)"
    if not series_payload.get("dxy", {}).get("dates"):
        if prev_series.get("dxy", {}).get("dates"):
            series_payload["dxy"] = prev_series["dxy"]
            dxy_source = prev_payload.get("meta", {}).get("dxy_source", dxy_source)
            log("[FALLBACK] Preserved cached dxy series")
        elif not yf_macro["DX-Y.NYB"].empty:
            series_payload["dxy"] = series_to_payload(yf_macro["DX-Y.NYB"], "date", "value", 2)
            dxy_source = "Yahoo Finance ICE DXY (DX-Y.NYB 備援)"
            log("[FALLBACK] Populated dxy from Yahoo Finance DX-Y.NYB")

    if not series_payload.get("vix", {}).get("dates") and not yf_macro["^VIX"].empty:
        series_payload["vix"] = series_to_payload(yf_macro["^VIX"], "date", "value", 2)
        log("[FALLBACK] Populated vix from Yahoo Finance ^VIX")

    dgs10_for_erp = fred_dfs.get("dgs10", pd.DataFrame())
    if not series_payload.get("dgs10", {}).get("dates") and not yf_macro["^TNX"].empty:
        dgs10_for_erp = yf_macro["^TNX"]
        series_payload["dgs10"] = series_to_payload(dgs10_for_erp, "date", "value", 2)
        log("[FALLBACK] Populated dgs10 from Yahoo Finance ^TNX")

    # 4. External official endpoints
    log("[TREASURY] Updating daily yield curve...")
    yield_curve = update_treasury_yield_curve(fast_session)
    if not yield_curve.get("tenors") and prev_payload.get("yield_curve", {}).get("tenors"):
        yield_curve = prev_payload["yield_curve"]

    log("[FACTSET] Updating S&P 500 NTM EPS & Forward P/E (with backfill & >5% outlier gate)...")
    factset_eps, factset_df = update_factset_ntm_eps(fast_session, spx_df)
    if not factset_eps.get("dates") and prev_payload.get("factset_eps", {}).get("dates"):
        factset_eps = prev_payload["factset_eps"]
        factset_df = pd.DataFrame({
            "date": factset_eps.get("dates", []),
            "ntm_eps": factset_eps.get("ntm_eps", []),
        })

    # Compute strict Point-in-Time ERP & Earnings Yield from real FactSet NTM EPS
    ey_pit_df, erp_pit_df, fpe_pit_df = compute_pit_erp(spx_df, dgs10_for_erp, factset_df)
    series_payload["earnings_yield"] = series_to_payload(ey_pit_df, "date", "value", 2)
    series_payload["erp"] = series_to_payload(erp_pit_df, "date", "value", 2)
    series_payload["forward_pe_daily"] = series_to_payload(fpe_pit_df, "date", "value", 2)

    # Preserve-on-failure guard across all series
    health_series = {}
    for k, val in list(series_payload.items()):
        if not val.get("dates") and prev_series.get(k, {}).get("dates"):
            series_payload[k] = prev_series[k]
            status = "cached_fallback"
            log(f"[FALLBACK] Preserved previous valid data for {k}")
        elif val.get("dates"):
            status = "ok"
        else:
            status = "empty"
        cur = series_payload[k]
        dates_arr = cur.get("dates", [])
        health_series[k] = {
            "status": status,
            "count": len(dates_arr),
            "first_date": dates_arr[0] if dates_arr else None,
            "latest_date": cur.get("latest_date"),
            "latest": cur.get("latest"),
        }

    log("[SENTIMENT] Updating CNN Fear & Greed and DIX...")
    cnn_fgi = update_cnn_fear_greed(fast_session)
    dix = update_dix_data(fast_session)

    # 5. CICC 23-asset quadrant
    cicc_quadrant = compute_cicc_quadrant()
    if not cicc_quadrant.get("items") and prev_payload.get("cicc_quadrant", {}).get("items"):
        cicc_quadrant = prev_payload["cicc_quadrant"]

    # 6. S&P 500 market breadth (auto-patches 60MA & summer 2025 gaps)
    market_breadth = update_market_breadth(fast_session)

    updated_utc = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    payload = {
        "meta": {
            "updated_utc": updated_utc,
            "source_summary": "FRED, US Treasury, FactSet, Yahoo Finance, SqueezeMetrics, CNN",
            "dxy_source": dxy_source,
            "fred_api_key_configured": bool(os.environ.get("FRED_API_KEY", "").strip()),
        },
        "series": series_payload,
        "yield_curve": yield_curve,
        "factset_eps": factset_eps,
        "cnn_fgi": cnn_fgi,
        "dix": dix,
        "market_breadth": market_breadth,
        "cicc_quadrant": cicc_quadrant,
    }

    with open(OUT_JSON, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, separators=(",", ":"), allow_nan=False)

    empty_keys = [k for k, v in health_series.items() if v["status"] == "empty"]
    dix_dates = dix.get("dates", [])
    fs_dates = factset_eps.get("dates", [])
    mb_dates = market_breadth.get("dates", [])
    mb_60_valid = sum(1 for x in market_breadth.get("pct_above_60d", []) if x is not None)
    cnn_dates = cnn_fgi.get("dates", [])

    health_report = {
        "updated_utc": updated_utc,
        "fred_api_key_configured": bool(os.environ.get("FRED_API_KEY", "").strip()),
        "dxy_source": dxy_source,
        "total_series": len(health_series),
        "ok_series": sum(1 for v in health_series.values() if v["status"] != "empty"),
        "empty_series": empty_keys,
        "modules": {
            "yield_curve_snapshots": len(yield_curve.get("snapshots", [])),
            "factset_eps": {
                "rows": len(fs_dates),
                "first_date": fs_dates[0] if fs_dates else None,
                "latest_date": fs_dates[-1] if fs_dates else None,
                "latest_ntm_eps": (factset_eps.get("latest") or {}).get("ntm_eps"),
            },
            "cnn_fgi": {
                "rows": len(cnn_dates),
                "first_date": cnn_dates[0] if cnn_dates else None,
                "latest_date": cnn_dates[-1] if cnn_dates else None,
                "latest": cnn_fgi.get("latest"),
            },
            "dix": {
                "rows": len(dix_dates),
                "first_date": dix_dates[0] if dix_dates else None,
                "latest_date": dix_dates[-1] if dix_dates else None,
                "latest_dix_pct": (dix.get("latest") or {}).get("dix_pct"),
            },
            "market_breadth": {
                "rows": len(mb_dates),
                "first_date": mb_dates[0] if mb_dates else None,
                "latest_date": mb_dates[-1] if mb_dates else None,
                "valid_60ma_days": mb_60_valid,
            },
            "cicc_quadrant": {
                "items": len(cicc_quadrant.get("items", [])),
                "as_of": cicc_quadrant.get("as_of"),
            },
        },
        "series": health_series,
    }
    with open(HEALTH_JSON, "w", encoding="utf-8") as f:
        json.dump(health_report, f, ensure_ascii=False, indent=2, allow_nan=False)

    size_kb = os.path.getsize(OUT_JSON) / 1024.0
    log(f"=== Pipeline Complete: wrote {OUT_JSON} ({size_kb:.1f} KB), empty={empty_keys} ===")


if __name__ == "__main__":
    main()
