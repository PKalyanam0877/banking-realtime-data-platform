from __future__ import annotations

from datetime import datetime

from pyspark.sql import Row

from src.common.quality import run_basic_contract_checks


def test_quality_contracts_pass_for_valid_dataset(spark):
    df = spark.createDataFrame(
        [
            Row(
                txn_id="T1",
                account_id="A1",
                txn_ts=datetime(2025, 1, 1, 10, 0, 0),
                amount=25.0,
                currency="USD",
                op="I",
                event_type="AUTH",
            )
        ]
    )

    results = run_basic_contract_checks(
        df=df,
        required_columns=["txn_id", "account_id", "txn_ts", "amount", "currency", "op"],
        allowed_ops=["I", "U", "D"],
        allowed_currencies=["USD"],
        completeness_threshold=0.99,
    )

    assert all(item.passed for item in results)
