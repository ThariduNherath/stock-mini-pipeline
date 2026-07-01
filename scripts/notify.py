"""
Task 4: Notification
Checks the most recent pct_change for each symbol touched this run. If the
absolute move exceeds ALERT_THRESHOLD_PERCENT, logs an alert row into
pipeline_alerts and (if SLACK_WEBHOOK_URL is set) pushes a Slack message.
Email alerting can be added the same way using Airflow's EmailOperator
in the DAG, or smtplib here.
"""
import os

import requests
from sqlalchemy import create_engine
from sqlalchemy.sql import text

DB_USER = os.environ.get("WAREHOUSE_DB_USER", "stockuser")
DB_PASSWORD = os.environ.get("WAREHOUSE_DB_PASSWORD", "stockpass")
DB_HOST = os.environ.get("WAREHOUSE_DB_HOST", "warehouse-db")
DB_PORT = os.environ.get("WAREHOUSE_DB_PORT", "5432")
DB_NAME = os.environ.get("WAREHOUSE_DB_NAME", "stock_warehouse")
THRESHOLD = float(os.environ.get("ALERT_THRESHOLD_PERCENT", 3))
SLACK_WEBHOOK_URL = os.environ.get("SLACK_WEBHOOK_URL", "")

ENGINE_URL = f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"

LATEST_SQL = text("""
    SELECT symbol, event_timestamp, close_price, pct_change
    FROM stock_metrics
    WHERE symbol = :symbol
    ORDER BY event_timestamp DESC
    LIMIT 1
""")

INSERT_ALERT_SQL = text("""
    INSERT INTO pipeline_alerts (symbol, event_timestamp, pct_change, message)
    VALUES (:symbol, :event_timestamp, :pct_change, :message)
""")


def send_slack_alert(message: str):
    if not SLACK_WEBHOOK_URL:
        print("[notify] SLACK_WEBHOOK_URL not set, skipping Slack push.")
        return
    try:
        requests.post(SLACK_WEBHOOK_URL, json={"text": message}, timeout=5)
    except Exception as e:
        print(f"[notify] Slack webhook failed: {e}")


def check_and_alert(**context):
    ti = context["ti"]
    symbols = ti.xcom_pull(task_ids="load_task", key="symbols_touched") or []

    if not symbols:
        print("[notify] No symbols to check this run.")
        return

    engine = create_engine(ENGINE_URL)
    with engine.begin() as conn:
        for symbol in symbols:
            row = conn.execute(LATEST_SQL, {"symbol": symbol}).mappings().first()
            if row is None or row["pct_change"] is None:
                continue

            pct_change = float(row["pct_change"])
            if abs(pct_change) >= THRESHOLD:
                message = (
                    f"[ALERT] {symbol} moved {pct_change:+.2f}% "
                    f"(threshold ±{THRESHOLD}%) at {row['event_timestamp']}"
                )
                print(message)
                conn.execute(INSERT_ALERT_SQL, {
                    "symbol": symbol,
                    "event_timestamp": row["event_timestamp"],
                    "pct_change": pct_change,
                    "message": message,
                })
                send_slack_alert(message)
            else:
                print(f"[notify] {symbol} pct_change {pct_change:+.2f}% within threshold.")


if __name__ == "__main__":
    print("This module pulls from XCom and is meant to run inside the DAG.")