# Macro Dashboard (Static Architecture for Google Sites)

Lightweight, fast-loading US macro economy, liquidity, and CICC 23-asset quadrant dashboard designed for **Google Sites** embedding via **GitHub Actions → Static JSON → GitHub Pages**.

## 6 Thematic Modules (30+ Indicators)

1. **Liquidity & Fed Balance Sheet:** US Treasury Yield Curve (5 benchmark lines), Fed Net Liquidity (`WALCL - TGA - RRP`) & Bank Reserves (`WRBWFRBL`), Net Liquidity vs S&P 500, `SOFR - IORB` Spread (bps), Fed Balance Sheet Components, Broad Money `M2` & YoY%.
2. **Volatility, Sentiment & Tail Risk:** CBOE `VIX`, ICE BofA `MOVE` (+ 20MA), CNN Fear & Greed Index (with cache fallback), Economic Policy Uncertainty `EPU` (+ 30MA), CBOE `SKEW`, SqueezeMetrics Dark Pool `DIX`.
3. **Rates Microstructure, Term Premium & Valuation:** NY Fed ACM 10Y Term Premium (`THREEFYTP10`) & Risk-Neutral Rate, 10Y TIPS Real Yield (`DFII10`) & Breakeven (`T10YIE`), Live Interactive S&P 500 ERP (anchored to FactSet NTM EPS), Key Yields (`10Y / 2Y / 3M`), FactSet Forward P/E & NTM EPS history, Copper/Gold & `HYG/TLT` ratios (+ 50MA).
4. **Credit Cycle, Banking & Market Breadth:** S&P 500 Market Breadth (`% > 20 / 50 / 60 / 200MA`), Chicago Fed `NFCI`, High Yield & Investment Grade OAS, Fed `SLOOS` Lending Standards (`DRTSCIS`), Commercial & Industrial Loans (`BUSLOANS` & YoY%).
5. **Recession Gauges, Real Economy & Consumer Resilience:** `10Y-2Y` & `10Y-3M` Spreads, Sahm Rule & Unemployment Rate (`UNRATE`), Initial & Continued Jobless Claims (`ICSA` / `CCSA`), Core CapEx Orders (`NEWORDER` & YoY%), Personal Saving Rate (`PSAVERT` + 12MA), Inflation (`CPI / Core CPI / Core PCE`) vs Average Hourly Earnings YoY, Gold/Oil Ratio, Broad US Dollar Index (`DTWEXBGS`), Nonfarm Payrolls MoM (`PAYEMS`).
6. **CICC 23-Asset Win-Rate vs Odds Quadrant:** Interactive ECharts 4-quadrant bubble radar + filterable tactical allocation table across 23 US sectors & macro ETFs.
