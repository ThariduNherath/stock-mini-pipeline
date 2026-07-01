"""
Task 1: Extractor
Fetches the latest intraday tick for each tracked symbol from Yahoo Finance
and writes the raw payload to local disk as JSON. The list of written file
paths is pushed to XCom so the transform task knows exactly what to process
this run (this is what keeps the pipeline a true "micro-batch" instead of
re-reading everything on disk every 5 minutes).
"""
import json
import os
from datetime import datetime, timezone

import yfinance as yf

SYMBOLS = ["AAPL", "TSLA", "GOOG"]
RAW_DIR = "/opt/airflow/data/raw"


def fetch_market_data(**context):
    os.makedirs(RAW_DIR, exist_ok=True)
    run_ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    written_files = []

    for symbol in SYMBOLS:
        try:
            ticker = yf.Ticker(symbol)
            # 1-minute granularity is the finest interval yfinance allows,
            # and only over a short trailing window (here: 1 trading day).
            hist = ticker.history(period="1d", interval="1m")

            if hist.empty:
                print(f"[extract] No data for {symbol} (market likely closed). Skipping.")
                continue

            latest = hist.iloc[-1]
            payload = {
                "symbol": symbol,
                "event_timestamp": hist.index[-1].to_pydatetime().isoformat(),
                "open": float(latest["Open"]),
                "high": float(latest["High"]),
                "low": float(latest["Low"]),
                "close": float(latest["Close"]),
                "volume": int(latest["Volume"]),
            }

            file_path = os.path.join(RAW_DIR, f"{symbol}_{run_ts}.json")
            with open(file_path, "w") as f:
                json.dump(payload, f)

            written_files.append(file_path)
            print(f"[extract] Wrote {file_path}")

        except Exception as e:
            # One bad symbol shouldn't take down the whole run
            print(f"[extract] Failed to fetch {symbol}: {e}")

    context["ti"].xcom_push(key="raw_files", value=written_files)
    return written_files


if __name__ == "__main__":
    # Quick manual test outside Airflow: python extract.py
    class _DummyTI:
        def xcom_push(self, key, value):
            print(f"(xcom_push skipped outside Airflow) {key} = {value}")

    fetch_market_data(ti=_DummyTI())
