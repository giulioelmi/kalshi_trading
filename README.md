# Kalshi Trading Bot (LA High Temp Edition 🌡️🤖)

An automated ML trading bot for Kalshi's **Los Angeles daily high-temperature** markets.

It pulls weather signals, predicts temperature error with XGBoost, estimates contract EV, and can place NO-side limit orders when edge is positive.

---

## What this project does

- Ingests weather data from NOAA / weather.gov sources.
- Engineers forecasting features (seasonality, lags, rolling windows, wind transforms).
- Uses an XGBoost model to adjust next-day forecast.
- Converts model output into contract probabilities and expected edge.
- Optionally places live orders through Kalshi's authenticated API.

---

## Tech stack

- **Language:** Python
- **ML:** XGBoost, NumPy, SciPy
- **Data:** pandas
- **APIs:** weather.gov + Kalshi Trade API
- **Security/Auth:** `cryptography` (request signing)
- **Automation-ready:** runs locally or on scheduled workflows

---

## Repo structure

- `train_test/` → model experiments + training notebooks.
- `backtesting/` → backtesting notebooks and utilities.
- `inference_KLAX/` → live inference + order placement pipeline.

---

## Quick start

```bash
pip install -r requirements.txt
python inference_KLAX/main.py
```

> Note: live order placement requires `KEY_ID` and `PRIVATE_KEY` environment variables.

---

## Returns graph (yes, absolutely ✅)

If you have your realized trade history, you can generate a clean cumulative PnL chart and embed it directly in this README.

### 1) Create a CSV file

Create `backtesting/returns.csv` with at least:

- `date` (YYYY-MM-DD)
- `pnl` (PnL per trade/day)

Example:

```csv
date,pnl
2025-07-01,0.42
2025-07-02,-0.10
2025-07-03,0.65
```

### 2) Generate the chart

```bash
python backtesting/plot_returns.py --input backtesting/returns.csv --output assets/returns.svg
```

### 3) Embed in README / LinkedIn screenshots

```md
![Cumulative returns](assets/returns.svg)
```

---

## Concise + funny LinkedIn post draft

Built a weather-powered trading bot that tries to outsmart LA heat *and* prediction markets. 🌞📈

I use NOAA/weather.gov data + feature engineering + an XGBoost error model to estimate fair probabilities for Kalshi temperature contracts, then execute only when expected edge is positive.

Tech stack: Python, pandas, NumPy/SciPy, XGBoost, cryptographic API signing, and a lot of coffee-fueled risk management.

Backtest result: strategy survived my code, my assumptions, and LA weather chaos — which is honestly the strongest benchmark.

#MachineLearning #MLOps #Quant #Python #DataScience #PredictionMarkets
