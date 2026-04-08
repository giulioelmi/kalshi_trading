# Kalshi Trading Bot 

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

