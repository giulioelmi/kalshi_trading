import base64
import os
import time
import uuid

import pandas as pd
import requests
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding
from dotenv import load_dotenv

def _load_private_key(pem_text: str):
    return serialization.load_pem_private_key(pem_text.encode("utf-8"), password=None)

def _sign(private_key, timestamp_ms: str, method: str, path: str) -> str:
    path_no_query = path.split("?")[0]
    msg = f"{timestamp_ms}{method.upper()}{path_no_query}".encode("utf-8")
    sig = private_key.sign(
        msg,
        padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=padding.PSS.DIGEST_LENGTH),
        hashes.SHA256(),
    )
    return base64.b64encode(sig).decode("utf-8")

def get_bet_info(df):
    """
    Return the best NO-side opportunity, or None when no tradable market exists.

    GitHub Actions was failing here when `edge_no_cents` contained only NaN
    values, because `idxmax()` returns NaN in that case and `.loc[NaN]` raises
    `KeyError: nan`.
    """
    required_columns = {"market_ticker", "p_no", "edge_no_cents"}
    missing_columns = required_columns.difference(df.columns)
    if missing_columns:
        raise ValueError(
            "Missing required market columns: "
            + ", ".join(sorted(missing_columns))
        )

    candidates = df.loc[
        df["market_ticker"].notna()
        & df["p_no"].notna()
        & df["edge_no_cents"].notna()
    ].copy()

    if candidates.empty:
        print("No tradable markets found: all edge_no_cents / p_no values are missing.")
        return None

    profitable = candidates.loc[candidates["edge_no_cents"] > 0]
    if profitable.empty:
        print("No positive-edge NO trades available; skipping order placement.")
        return None

    best_idx = profitable["edge_no_cents"].idxmax()
    if pd.isna(best_idx):
        print("No valid NO trade index available after filtering; skipping order placement.")
        return None

    return profitable.loc[best_idx]

def send_order(df):
    load_dotenv()  # loads local .env if present; no-op in GitHub Actions unless you create one

    PRIVATE_KEY = os.getenv("PRIVATE_KEY")
    KEY_ID = os.getenv("KEY_ID")

    if not PRIVATE_KEY or not KEY_ID:
        raise ValueError("Missing PRIVATE_KEY or KEY_ID (set as environment variables or in .env)")

    best_bet = get_bet_info(df)
    if best_bet is None:
        return None

    ticker = best_bet["market_ticker"]

    # Kalshi order prices are integer cents.
    # If best_bet["p_no"] is a probability 0..1, convert to cents:
    no_price = int(round(float(best_bet["p_no"]) * 100)) + 2
    no_price = max(1, min(99, no_price))

    path = "/trade-api/v2/portfolio/orders"
    url = "https://api.elections.kalshi.com" + path

    payload = {
        "ticker": ticker,
        "side": "no",
        "action": "buy",
        "type": "limit",
        "count": 1,
        "no_price": no_price,
        "client_order_id": str(uuid.uuid4()),
    }

    timestamp_ms = str(int(time.time() * 1000))
    private_key = _load_private_key(PRIVATE_KEY)
    signature = _sign(private_key, timestamp_ms, "POST", path)

    headers = {
        "Content-Type": "application/json",
        "KALSHI-ACCESS-KEY": KEY_ID,
        "KALSHI-ACCESS-TIMESTAMP": timestamp_ms,
        "KALSHI-ACCESS-SIGNATURE": signature,
    }

    resp = requests.post(url, json=payload, headers=headers, timeout=30)
    print(resp.status_code, resp.text)
    resp.raise_for_status()
    return resp.json()

