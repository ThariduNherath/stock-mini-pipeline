"""
Task 3: Loader
Upserts each clean record into the stock_metrics warehouse table using
ON CONFLICT ... DO UPDATE, which is what makes reruns/backfills idempotent
(re-running the same micro-batch updates the existing row instead of
duplicating it). Moving average and pct-change vs. the previous tick are
then recomputed inside Postgres via a window-function query, so derived
indicators stay correct even if rows are reloaded out of order.
"""
import os

from sqlalchemy import create_engine
from sqlalchemy.sql import text

DB_USER = os.environ.get("WAREHOUSE_DB_USER", "stockuser")
DB_PASSWORD = os.environ.get("WAREHOUSE_DB_PASSWORD", "stockpass")
DB_HOST = os.environ.get("WAREHOUSE_DB_HOST", "warehouse-db")
DB_PORT = os.environ.get("WAREHOUSE_DB_PORT", "5432")
DB_NAME = os.environ.get("WAREHOUSE_DB_NAME", "stock_warehouse")

ENGINE_URL = f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"

UPSERT_SQL = text("""
    INSERT INTO stock_metrics (symbol, event_timestamp, open_price, high_price, low_price, close_price, volume)
    VALUES (:symbol, :event_timestamp, :open, :high, :low, :close, :volume)
    ON CONFLICT (symbol, event_timestamp)
    DO UPDATE SET
        open_price  = EXCLUDED.open_price,
        high_price  = EXCLUDED.high_price,
        low_price   = EXCLUDED.low_price,
        close_price = EXCLUDED.close_price,
        volume      = EXCLUDED.volume
""")

# Recomputes moving_avg_5 / pct_change / volatility_pct for ALL rows of a
# symbol using window functions, so indicators stay correct on backfills.
RECOMPUTE_SQL = text("""
    WITH ordered AS (
        SELECT
            symbol,
            event_timestamp,
            close_price,
            AVG(close_price) OVER (
                PARTITION BY symbol ORDER BY event_timestamp
                ROWS BETWEEN 4 PRECEDING AND CURRENT ROW
            ) AS moving_avg_5,
            LAG(close_price) OVER (
                PARTITION BY symbol ORDER BY event_timestamp
            ) AS prev_close
        FROM stock_metrics
        WHERE symbol = :symbol
    )
    UPDATE stock_metrics sm
    SET moving_avg_5 = o.moving_avg_5,
        pct_change = CASE
            WHEN o.prev_close IS NULL OR o.prev_close = 0 THEN NULL
            ELSE ROUND(((o.close_price - o.prev_close) / o.prev_close) * 100, 4)
        END,
        volatility_pct = CASE
            WHEN o.prev_close IS NULL OR o.prev_close = 0 THEN NULL
            ELSE ROUND(ABS((o.close_price - o.prev_close) / o.prev_close) * 100, 4)
        END
    FROM ordered o
    WHERE sm.symbol = o.symbol AND sm.event_timestamp = o.event_timestamp
""")


def load_market_data(**context):
    ti = context["ti"]
    records = ti.xcom_pull(task_ids="transform_task", key="clean_records") or []

    if not records:
        print("[load] No clean records to load.")
        ti.xcom_push(key="symbols_touched", value=[])
        return []

    engine = create_engine(ENGINE_URL)
    symbols_touched = set()

    with engine.begin() as conn:
        for record in records:
            conn.execute(UPSERT_SQL, record)
            symbols_touched.add(record["symbol"])

        for symbol in symbols_touched:
            conn.execute(RECOMPUTE_SQL, {"symbol": symbol})

    print(f"[load] Upserted {len(records)} record(s) across {len(symbols_touched)} symbol(s).")

    ti.xcom_push(key="symbols_touched", value=list(symbols_touched))
    return list(symbols_touched)


if __name__ == "__main__":
    print("This module pulls from XCom and is meant to run inside the DAG.")