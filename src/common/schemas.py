from __future__ import annotations

from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


def transaction_cdc_schema() -> StructType:
    return StructType(
        [
            StructField("txn_id", StringType(), False),
            StructField("account_id", StringType(), False),
            StructField("customer_id", StringType(), False),
            StructField("txn_ts", TimestampType(), False),
            StructField("amount", DoubleType(), False),
            StructField("currency", StringType(), False),
            StructField("merchant_id", StringType(), True),
            StructField("merchant_country", StringType(), True),
            StructField("channel", StringType(), True),
            StructField("txn_type", StringType(), True),
            StructField("status", StringType(), True),
            StructField("device_id", StringType(), True),
            StructField("event_type", StringType(), True),
            StructField("region", StringType(), False),
            StructField("source_system", StringType(), False),
            StructField("op", StringType(), False),
            StructField("op_ts", TimestampType(), False),
            StructField("is_test_record", BooleanType(), True),
        ]
    )


def account_cdc_schema() -> StructType:
    return StructType(
        [
            StructField("account_id", StringType(), False),
            StructField("customer_id", StringType(), False),
            StructField("account_status", StringType(), True),
            StructField("risk_rating", StringType(), True),
            StructField("kyc_status", StringType(), True),
            StructField("segment", StringType(), True),
            StructField("country_code", StringType(), True),
            StructField("region", StringType(), False),
            StructField("source_system", StringType(), False),
            StructField("updated_at", TimestampType(), False),
            StructField("op", StringType(), False),
            StructField("op_ts", TimestampType(), False),
        ]
    )
