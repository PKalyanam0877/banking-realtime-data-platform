from __future__ import annotations

from datetime import datetime

from pyspark.sql import Row, Window, functions as F


def test_gold_feature_rollups_shape(spark):
    tx = spark.createDataFrame(
        [
            Row(txn_id="T1", account_id="A1", customer_id="C1", region="us-east-1", txn_ts=datetime(2025, 1, 1, 10, 0, 0),
                amount=100.0, currency="USD", merchant_id="M1", merchant_country="US", channel="WEB", txn_type="PURCHASE",
                status="APPROVED", device_id="D1", is_deleted=False),
            Row(txn_id="T2", account_id="A1", customer_id="C1", region="us-east-1", txn_ts=datetime(2025, 1, 1, 10, 3, 0),
                amount=150.0, currency="USD", merchant_id="M2", merchant_country="CA", channel="WEB", txn_type="PURCHASE",
                status="DECLINED", device_id="D2", is_deleted=False),
        ]
    )

    epoch_seconds = F.col("txn_ts").cast("long")
    window_5m = Window.partitionBy("account_id").orderBy(epoch_seconds).rangeBetween(-300, 0)

    out = tx.withColumn("tx_count_5m", F.count("*").over(window_5m))
    latest = out.orderBy(F.col("txn_ts").desc()).first()

    assert latest["tx_count_5m"] == 2
