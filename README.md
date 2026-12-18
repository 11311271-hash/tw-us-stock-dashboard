# 台股 + 美股即時看盤系統

使用 FastAPI、TailwindCSS 與 TradingView Lightweight Charts 打造的深色專業看盤網頁應用。

## 功能特色
- **台股即時報價**：優先串接臺灣證券交易所 MIS API（支援上市 `tse_` 與上櫃 `otc_`），盤後或單一標的失敗自動 fallback 至 `yfinance`。
- **美股報價**：透過 `yfinance` 取得最新報價與盤前 / 盤後交易價格及漲跌幅。
- **快取與低延遲**：後端提供 6 秒報價快取避免多人同時看盤被 API 封鎖；前端每 5 秒自動無閃爍更新。
- **多使用者獨立清單**：自選股清單儲存在瀏覽器 `localStorage`，預設包含台股 `2330`、`0050`、`2454` 與美股 `NVDA`、`AAPL`、`MSFT`、`QQQ`。
- **互動圖表**：支援當日分時走勢、5 日、近 1 個月與 3 個月日 K 線圖與十字線懸停查價。

## 本機啟動
- **Windows**：雙擊 `啟動看盤.bat`
- **Mac**：雙擊 `啟動看盤.command`（首次執行若提示權限不足，可於終端機執行 `chmod +x 啟動看盤.command`）

## Render 雲端部署
本專案已內含 `requirements.txt`、`render.yaml` 與 `Procfile`，可直接使用 Render Web Service 部署：
- Build Command: `pip install -r requirements.txt`
- Start Command: `uvicorn app:app --host 0.0.0.0 --port $PORT`
