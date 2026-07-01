"""
Task 2: Transformer
Reads the raw JSON payloads written by the extractor, standardizes the
timestamp, drops obviously broken readings (non-positive price, missing
volume), and hands back a list of clean records ready for loading.
"""
import json

import pandas as pd


def transform_market_data(**context):
    ti = context["ti"]
    raw_files = ti.xcom_pull(task_ids="extract_task", key="raw_files") or []

    if not raw_files:
        print("[transform] No raw files received from extract_task.")
        ti.xcom_push(key="clean_records", value=[])
        return []

    records = []
    for path in raw_files:
        with open(path) as f:
            records.append(json.load(f))

    df = pd.DataFrame(records)

    # Standardize timestamp dtype (drop tz info; warehouse stores naive UTC)
    df["event_timestamp"] = pd.to_datetime(df["event_timestamp"], utc=True).dt.tz_localize(None)

    # Drop tracking anomalies: non-positive prices or missing volume
    before = len(df)
    df = df[(df["open"] > 0) & (df["close"] > 0) & (df["volume"].notna())]
    dropped = before - len(df)
    if dropped:
        print(f"[transform] Dropped {dropped} anomalous row(s).")

    clean_records = df.to_dict(orient="records")
    # event_timestamp comes back as pandas.Timestamp; make it XCom/JSON safe
    for r in clean_records:
        r["event_timestamp"] = r["event_timestamp"].isoformat()

    ti.xcom_push(key="clean_records", value=clean_records)
    print(f"[transform] {len(clean_records)} clean record(s) ready for loading.")
    return clean_records


if __name__ == "__main__":
    print("This module pulls from XCom and is meant to run inside the DAG.")
