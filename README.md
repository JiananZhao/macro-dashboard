# Macro Dashboard (Static Multi-Page Architecture for Google Sites)

Lightweight, fast-loading US macro economy, liquidity, and CICC 23-asset allocation dashboard designed for **Google Sites** full-page embedding via **GitHub Actions → Static JSON → GitHub Pages**.

## Pages (Shared `docs/data/macro_data.json`)

1. **`docs/macro.html` — 美國宏觀經濟與流動性看板（Google Sites 第 2 頁）**
   - Collapsible left sidebar with live green/yellow/red status indicators and URL hash deep-linking (`#overview`, `#liquidity`, `#rates`, `#economy`, `#credit`, `#volatility`).
   - **0. 晨間總覽（Overview）**：6 clickable KPI cards + 2×2 core macro view.
   - **5 Thematic Macro Views**：Each strictly capped at a 2×2 core chart grid; secondary charts sit inside lazy-rendered collapsible drawers.
   - Fullscreen chart modal with interactive `dataZoom` slider, inline interpretation popovers, global timeframe controls (`1M–MAX`), font zoom (`A- / 100% / A+`), and Dark/Light theme toggle.
2. **`docs/allocation.html` — 大類資產與板塊輪動配置看板（Google Sites 第 3 頁）**
   - **Tab 1**：CICC 23-asset Win-Rate vs Odds 4-quadrant bubble radar + top-3 diagnostic cards + filterable, searchable, sortable full metrics table.
   - **Tab 2**：Cross-asset macro ratios 2×2 grid (`Copper/Gold`, `HYG/TLT`, `Gold/Oil`, `Broad USD / DXY`) with fullscreen zoom and interpretation popovers.
