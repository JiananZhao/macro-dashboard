# Macro Dashboard (Unified Single-Iframe Architecture for Google Sites)

Lightweight, fast-loading US macro economy, liquidity, and CICC 23-asset allocation dashboard designed for **Google Sites** single full-page embedding via **GitHub Actions → Static JSON → GitHub Pages**.

## Unified Page (`docs/macro.html`)

Uses a collapsible sticky left sidebar with live green/yellow/red status dots, lazy rendering, and browser Cache API + `health.json` background revalidation so switching across all 8 views is instantaneous with zero iframe reload flicker:

- **宏觀監控分頁 (`#overview`–`#volatility`)**
  - `0. 晨間總覽`：6 clickable KPI cards + 2×2 core macro view
  - `1. 流動性與央行`：Net Liquidity & Reserves, Fed Components, SOFR-IORB, M2 (+ drawer)
  - `2. 利率與估值`：5-line Yield Curve, ACM 10Y Term Premium, TIPS Real Yield, Interactive S&P 500 ERP (+ drawer)
  - `3. 衰退與實體經濟`：10Y-2Y/3M Spreads, Unemployment & Sahm Rule, Jobless Claims, Inflation vs Wages (+ drawer)
  - `4. 信用與市場寬度`：S&P 500 20/50/60/200MA Breadth, HY/IG OAS, NFCI, SLOOS/BUSLOANS toggle
  - `5. 波動與極端情緒`：VIX, MOVE (+20MA), CNN Fear & Greed, EPU (+30MA) (+ SKEW/DIX drawer)
- **大類資產與板塊配置 (`#allocation`, `#cross`)**
  - `6. 中金 23 檔四象限`：Win-Rate vs Odds 4-quadrant bubble radar, top-3 diagnostic cards, and searchable/sortable 23-asset table
  - `7. 跨資產溫度計`：2×2 cross-asset ratios (`Copper/Gold`, `HYG/TLT`, `Gold/Oil`, `Broad USD / DXY`) with fullscreen `dataZoom` slider

*(Legacy standalone `docs/allocation.html` remains preserved for backward compatibility.)*
