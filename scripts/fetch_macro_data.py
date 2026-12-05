"""
US Macro Economy, Market Liquidity & CICC Quadrant Data Pipeline
Fetches 30+ official macro series (FRED, US Treasury, FactSet Earnings Insight,
Yahoo Finance, SqueezeMetrics DIX, CNN Fear & Greed), computes S&P 500 market
breadth (20/50/60/200MA) and the CICC 23-asset Win-Rate vs Odds quadrant, and
exports a compact static JSON to docs/data/macro_data.json for GitHub Pages.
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
CNN_FGI_CSV = os.path.join(DATA_DIR, "cnn_fgi.csv")
DIX_CSV = os.path.join(DATA_DIR, "dix.csv")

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
# transform: "raw", "to_trillions_from_m", "to_trillions_from_b", "auto_trillions",
#            "to_thousands", "yoy_pct", "mom_diff"
FRED_SERIES_CONFIG = {
    # 1. Liquidity & Fed Balance Sheet
    "walcl": ("WALCL", "2010-01-01", "to_trillions_from_m", 3),        # Fed Total Assets ($T)
    "tga": ("WTREGEN", "2010-01-01", "to_trillions_from_m", 3),        # Treasury General Account ($T)
    "rrp": ("RRPONTSYD", "2013-01-01", "to_trillions_from_b", 3),      # Overnight Reverse Repo ($T)
    "reserves": ("WRBWFRBL", "2010-01-01", "auto_trillions", 3),       # Bank Reserves ($T, fallback WRESBAL)
    "sofr": ("SOFR", "2018-04-01", "raw", 2),                          # SOFR (%)
    "iorb_raw": ("IORB", "2021-07-01", "raw", 2),                      # IORB (%) since Jul 2021
    "ioer_raw": ("IOER", "2018-04-01", "raw", 2),                      # IOER (%) pre-Jul 2021 backfill
    "m2": ("M2SL", "2000-01-01", "raw", 1),                            # Broad Money M2 ($B)
    # 2. Volatility & Policy Uncertainty
    "vix": ("VIXCLS", "2010-01-01", "raw", 2),                         # CBOE VIX
    "epu": ("USEPUINDXD", "2010-01-01", "raw", 1),                     # Economic Policy Uncertainty (Daily)
    # 3. Rates & Term Premium
    "dgs10": ("DGS10", "2010-01-01", "raw", 2),                        # 10Y Treasury (%)
    "dgs2": ("DGS2", "2010-01-01", "raw", 2),                          # 2Y Treasury (%)
    "dgs3mo": ("DGS3MO", "2010-01-01", "raw", 2),                      # 3M Treasury (%)
    "t10y2y": ("T10Y2Y", "2010-01-01", "raw", 2),                      # 10Y-2Y Spread (%)
    "t10y3m": ("T10Y3M", "2010-01-01", "raw", 2),                      # 10Y-3M Spread (%)
    "real10y": ("DFII10", "2010-01-01", "raw", 2),                     # 10Y TIPS Real Yield (%)
    "breakeven10y": ("T10YIE", "2010-01-01", "raw", 2),                # 10Y Breakeven Inflation (%)
    "term_premium": ("THREEFYTP10", "2010-01-01", "raw", 2),           # NY Fed ACM 10Y Term Premium (%)
    # 4. Credit & Banking Cycle
    "nfci": ("NFCI", "2010-01-01", "raw", 2),                          # Chicago Fed NFCI
    "hy_oas": ("BAMLH0A0HYM2", "2010-01-01", "raw", 2),                # US High Yield OAS (%)
    "ig_oas": ("BAMLC0A0CM", "2010-01-01", "raw", 2),                  # US Investment Grade OAS (%)
    "sloos": ("DRTSCIS", "2000-01-01", "raw", 1),                      # SLOOS Net % Tightening C&I Loans
    "busloans": ("BUSLOANS", "2000-01-01", "raw", 1),                  # Commercial & Industrial Loans ($B)
    # 5. Recession, Real Economy, Inflation & Consumer
    "unrate": ("UNRATE", "2000-01-01", "raw", 2),                      # Unemployment Rate (%)
    "sahm": ("SAHMREALTIME", "2000-01-01", "raw", 2),                  # Sahm Rule Indicator (pp)
    "icsa": ("ICSA", "2010-01-01", "to_thousands", 1),                 # Initial Jobless Claims (K)
    "ccsa": ("CCSA", "2010-01-01", "to_thousands", 1),                 # Continued Jobless Claims (K)
    "payems_mom": ("PAYEMS", "2005-01-01", "mom_diff", 1),             # Nonfarm Payrolls MoM (K)
    "core_capex": ("NEWORDER", "2000-01-01", "raw", 1),                # Core CapEx Orders ($M)
    "psavert": ("PSAVERT", "2000-01-01", "raw", 2),                    # Personal Saving Rate (%)
    "cpi_yoy": ("CPIAUCSL", "2000-01-01", "yoy_pct", 2),               # Headline CPI YoY (%)
    "core_cpi_yoy": ("CPILFESL", "2000-01-01", "yoy_pct", 2),          # Core CPI YoY (%)
    "core_pce_yoy": ("PCEPILFE", "2000-01-01", "yoy_pct", 2),          # Core PCE YoY (%)
    "wages_yoy": ("CES0500000003", "2006-01-01", "yoy_pct", 2),        # Average Hourly Earnings YoY (%)
    "dxy": ("DTWEXBGS", "2010-01-01", "raw", 2),                       # Nominal Broad US Dollar Index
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
    if df is None or df.empty or date_col not in df.columns or val_col not in df.columns:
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


def fetch_yf_close(symbol: str, start_date: str = "2010-01-01") -> pd.DataFrame:
    """Fetch daily Close series for a single Yahoo Finance ticker."""
    try:
        df = yf.Ticker(symbol).history(start=start_date, auto_adjust=True)
        if df is None or df.empty or "Close" not in df.columns:
            return pd.DataFrame(columns=["date", "value"])
        idx = pd.to_datetime(df.index)
        if getattr(idx, "tz", None) is not None:
            idx = idx.tz_localize(None)
        out = pd.DataFrame({"date": idx, "value": pd.to_numeric(df["Close"].values, errors="coerce")})
        return out.dropna().sort_values("date").reset_index(drop=True)
    except Exception as exc:
        print(f"[WARN] Failed to fetch yfinance {symbol}: {exc}")
        return pd.DataFrame(columns=["date", "value"])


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


def update_treasury_yield_curve(session: requests.Session) -> dict:
    """Fetch US Treasury official daily yield curves and build 5 benchmark snapshots."""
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
        resp = session.get(url, headers=headers, timeout=15)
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
                    print(f"[OK] CNN Fear & Greed updated ({len(df_existing)} rows, latest {df_existing['date'].iloc[-1]})")
        else:
            print(f"[WARN] CNN Fear & Greed returned HTTP {resp.status_code}; using cached CSV if available.")
    except Exception as exc:
        print(f"[WARN] CNN Fear & Greed fetch error: {exc}")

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
        resp = session.get(url, headers=BROWSER_HEADERS, timeout=20)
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
                    print(f"[OK] DIX updated ({len(df_existing)} rows, latest {df_existing['date'].iloc[-1]})")
    except Exception as exc:
        print(f"[WARN] DIX fetch error: {exc}")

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
    """Compute S&P 500 market breadth (% of constituents above 20D / 50D / 60D / 200D MA)."""
    cols = ["date", "pct_above_20d", "pct_above_50d", "pct_above_60d", "pct_above_200d", "valid_count"]
    df_existing = pd.DataFrame(columns=cols)
    if os.path.exists(BREADTH_CSV):
        try:
            df_existing = pd.read_csv(BREADTH_CSV)
        except Exception:
            pass

    has_200 = "pct_above_200d" in df_existing.columns and df_existing["pct_above_200d"].notna().sum() >= 120
    tickers = fetch_sp500_symbols(session)
    if tickers:
        # First run / backfill 200MA: ~760 calendar days (~520 trading days); incremental: 340 days
        lookback_days = 340 if has_200 else 760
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
                        close_frames.append(raw["Close"])
                elif "Close" in raw.columns:
                    close_frames.append(raw[["Close"]].rename(columns={"Close": batch[0]}))
            except Exception as exc:
                print(f"[WARN] Breadth batch {i // batch_size + 1} error: {exc}")
            time.sleep(0.25)

        if close_frames:
            df_close = pd.concat(close_frames, axis=1)
            df_close = df_close.loc[:, ~df_close.columns.duplicated()].sort_index()
            idx = pd.to_datetime(df_close.index)
            if getattr(idx, "tz", None) is not None:
                idx = idx.tz_localize(None)
            df_close.index = idx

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
    p50 = [clean_float(x, 2) for x in df_existing["pct_above_50d"].tolist()] if "pct_above_50d" in df_existing.columns else [None] * len(dates)
    p60 = [clean_float(x, 2) for x in df_existing["pct_above_60d"].tolist()]
    p200 = [clean_float(x, 2) for x in df_existing["pct_above_200d"].tolist()] if "pct_above_200d" in df_existing.columns else [None] * len(dates)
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
    df_raw = pd.DataFrame()
    try:
        raw = yf.download(symbols, period="5y", auto_adjust=True, progress=False, threads=False)
        if raw is not None and not raw.empty:
            if isinstance(raw.columns, pd.MultiIndex) and "Close" in raw.columns.get_level_values(0):
                df_raw = raw["Close"].copy()
            elif "Close" in raw.columns:
                df_raw = raw[["Close"]].copy()
    except Exception as exc:
        print(f"[WARN] Batch download failed for CICC quadrant: {exc}")

    spy_close = None
    spy_bias200 = 0.0
    spy_ret_3m = 0.0
    if not df_raw.empty and "SPY" in df_raw.columns:
        spy_close = df_raw["SPY"].dropna()
    else:
        s_df = fetch_yf_close("SPY", (datetime.date.today() - datetime.timedelta(days=1900)).strftime("%Y-%m-%d"))
        if not s_df.empty:
            spy_close = s_df.set_index("date")["value"]

    as_of = None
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
        close = pd.Series(dtype=float)
        if not df_raw.empty and sym in df_raw.columns:
            close = df_raw[sym].dropna()
        else:
            sub_df = fetch_yf_close(sym, (datetime.date.today() - datetime.timedelta(days=1900)).strftime("%Y-%m-%d"))
            if not sub_df.empty:
                close = sub_df.set_index("date")["value"]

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

    print(f"[OK] CICC quadrant calculated for {len(items)} / {len(CICC_SECTOR_UNIVERSE)} assets")
    return {"as_of": as_of, "items": items}


def main():
    os.makedirs(DATA_DIR, exist_ok=True)
    os.makedirs(OUT_DIR, exist_ok=True)
    session = get_retry_session()

    print("=== Starting Full US Macro Dashboard Data Pipeline ===")
    fred_dfs = {}
    series_payload = {}

    for key, (series_id, start_date, transform, digits) in FRED_SERIES_CONFIG.items():
        print(f"[FRED] Fetching {key} ({series_id}) ...")
        df_raw = fetch_fred_series(session, series_id, start_date)
        if key == "reserves" and df_raw.empty:
            print("[FRED] WRBWFRBL empty; falling back to WRESBAL ...")
            df_raw = fetch_fred_series(session, "WRESBAL", start_date)
        df_proc = apply_transform(df_raw, transform)
        fred_dfs[key] = df_proc
        if key not in ("iorb_raw", "ioer_raw"):
            series_payload[key] = series_to_payload(df_proc, "date", "value", digits)
        time.sleep(0.12)

    # Derived FRED series
    print("[CALC] Computing derived FRED series (Net Liquidity, SOFR-IORB, M2 YoY, Term Premium, EPU 30MA, Loans YoY, CapEx YoY, PSAVERT 12MA) ...")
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

    # Yahoo Finance macro & cross-asset series
    print("[YF] Fetching SPX, MOVE, SKEW, Copper, Gold, WTI Oil, HYG, TLT ...")
    spx_df = fetch_yf_close("^GSPC", "2010-01-01")
    move_df = fetch_yf_close("^MOVE", "2015-01-01")
    skew_df = fetch_yf_close("^SKEW", "2015-01-01")
    hg_df = fetch_yf_close("HG=F", "2015-01-01")
    gc_df = fetch_yf_close("GC=F", "2010-01-01")
    cl_df = fetch_yf_close("CL=F", "2010-01-01")
    hyg_df = fetch_yf_close("HYG", "2015-01-01")
    tlt_df = fetch_yf_close("TLT", "2015-01-01")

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

    # Filter extreme 2020 negative oil artifact (CL=F < $10) for clean ratio scale
    go_df = compute_ratio(gc_df, cl_df, scale=1.0, min_den=10.0)
    series_payload["gold_oil"] = series_to_payload(go_df, "date", "value", 2)

    print("[TREASURY] Updating daily yield curve 5-benchmark snapshots ...")
    yield_curve = update_treasury_yield_curve(session)

    print("[FACTSET] Updating S&P 500 NTM EPS & Forward P/E ...")
    factset_eps = update_factset_ntm_eps(session)

    print("[SENTIMENT] Updating CNN Fear & Greed and SqueezeMetrics DIX ...")
    cnn_fgi = update_cnn_fear_greed(session)
    dix = update_dix_data(session)

    print("[BREADTH] Updating S&P 500 market breadth (% > 20D / 50D / 60D / 200D MA) ...")
    market_breadth = update_market_breadth(session)

    print("[CICC] Computing 23-asset Win-Rate vs Odds quadrant ...")
    cicc_quadrant = compute_cicc_quadrant()

    payload = {
        "meta": {
            "updated_utc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
            "source_summary": "FRED, US Treasury, FactSet, Yahoo Finance, SqueezeMetrics, CNN",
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

    size_kb = os.path.getsize(OUT_JSON) / 1024.0
    print(f"=== Pipeline Complete: wrote {OUT_JSON} ({size_kb:.1f} KB) ===")


if __name__ == "__main__":
    main()
