from __future__ import annotations

from datetime import datetime

from pyspark.sql import Row

from src.common.cdc import latest_cdc_frame


def test_latest_cdc_frame_keeps_most_recent_operation(spark):
    df = spark.createDataFrame(
        [
            Row(txn_id="T1", amount=10.0, op="I", op_ts=datetime(2025, 1, 1, 10, 0, 0), ingest_ts=datetime(2025, 1, 1, 10, 1, 0)),
            Row(txn_id="T1", amount=25.0, op="U", op_ts=datetime(2025, 1, 1, 10, 5, 0), ingest_ts=datetime(2025, 1, 1, 10, 6, 0)),
            Row(txn_id="T2", amount=50.0, op="I", op_ts=datetime(2025, 1, 1, 11, 0, 0), ingest_ts=datetime(2025, 1, 1, 11, 1, 0)),
        ]
    )

    latest = latest_cdc_frame(df, business_key="txn_id", ordering_columns=["op_ts", "ingest_ts"])
    rows = {row["txn_id"]: row.asDict() for row in latest.collect()}

    assert rows["T1"]["amount"] == 25.0
    assert rows["T1"]["op"] == "U"
    assert rows["T2"]["amount"] == 50.0
