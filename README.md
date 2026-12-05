# Macro Dashboard (Static Architecture for Google Sites)

Lightweight, fast-loading US macro economy & market liquidity dashboard designed to be embedded into Google Sites via **GitHub Actions → Static JSON → GitHub Pages**.

## Architecture

1. **Data Pipeline (`.github/workflows/update_macro.yml` + `scripts/fetch_macro_data.py`)**
   - Runs automatically every trading day (Mon–Fri, 09:00 UTC) and supports manual triggers (`workflow_dispatch`).
   - Fetches official data from FRED (API with automatic CSV fallback), US Treasury Daily Yield Curve, FactSet S&P 500 Earnings Insight PDF, and Yahoo Finance (S&P 500 index & constituent market breadth).
   - Outputs a compact pre-computed JSON file at `docs/data/macro_data.json`.
2. **Static Frontend (`docs/macro.html`)**
   - Pure HTML + ECharts 5, zero backend server cold-start.
   - Features KPI cockpit, 4 thematic modules (Liquidity & Fed, Rates & Yield Curve, Labor & Inflation, Credit & Breadth/Valuation), global timeframe switcher, and UI zoom controls (`A-` / `100%` / `A+`).
3. **Google Sites Integration**
   - Embedded via **Full page embed** pointing to `https://jiananzhao.github.io/macro-dashboard/macro.html`.

## Directory Layout

```text
macro-dashboard/
├── .github/workflows/update_macro.yml
├── scripts/fetch_macro_data.py
├── requirements.txt
├── data/                       # Lightweight incremental CSV caches (auto-generated)
└── docs/                       # GitHub Pages publishing root
    ├── .nojekyll
    ├── index.html
    ├── macro.html
    └── data/
        └── macro_data.json     # Auto-generated daily snapshot
```
