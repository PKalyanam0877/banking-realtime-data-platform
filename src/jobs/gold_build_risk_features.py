from __future__ import annotations

import argparse

from pyspark.sql import Window
from pyspark.sql import functions as F

from src.common.config import load_config
from src.common.logging_utils import configure_logging
from src.common.spark import build_spark_session


LOGGER = configure_logging("gold_build_risk_features")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold risk feature mart.")
    parser.add_argument("--config", required=True)
    parser.add_argument("--transactions-path", required=True)
    parser.add_argument("--accounts-path", required=True)
    parser.add_argument("--target-path", required=True)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    config = load_config(args.config)
    spark = build_spark_session(
        app_name="gold-build-risk-features",
        shuffle_partitions=int(config.spark.get("shuffle_partitions", 16)),
        adaptive_enabled=bool(config.spark.get("adaptive_enabled", True)),
    )

    tx = (
        spark.read.format("delta").load(args.transactions_path)
        .filter(~F.col("is_deleted"))
        .filter(F.col("status").isin(["APPROVED", "DECLINED", "SETTLED"]))
    )
    accounts = spark.read.format("delta").load(args.accounts_path).filter(~F.col("is_deleted"))

    epoch_seconds = F.col("txn_ts").cast("long")
    window_5m = Window.partitionBy("account_id").orderBy(epoch_seconds).rangeBetween(-300, 0)
    window_1h = Window.partitionBy("account_id").orderBy(epoch_seconds).rangeBetween(-3600, 0)
    window_24h = Window.partitionBy("account_id").orderBy(epoch_seconds).rangeBetween(-86400, 0)

    tx_features = (
        tx.withColumn("tx_count_5m", F.count("*").over(window_5m))
        .withColumn("spend_1h", F.sum("amount").over(window_1h))
        .withColumn("declined_count_24h", F.sum(F.when(F.col("status") == "DECLINED", 1).otherwise(0)).over(window_24h))
        .withColumn("cross_border_count_24h", F.sum(F.when(F.col("merchant_country") != "US", 1).otherwise(0)).over(window_24h))
        .withColumn("distinct_merchants_24h", F.approx_count_distinct("merchant_id").over(window_24h))
        .withColumn("distinct_devices_24h", F.approx_count_distinct("device_id").over(window_24h))
        .withColumn("high_value_txn_flag", F.when(F.col("amount") >= 10000, 1).otherwise(0))
        .withColumn("snapshot_date", F.to_date("txn_ts"))
    )

    gold = (
        tx_features.join(accounts, on=["account_id", "customer_id", "region"], how="left")
        .select(
            "snapshot_date",
            "txn_id",
            "txn_ts",
            "account_id",
            "customer_id",
            "region",
            "amount",
            "currency",
            "merchant_id",
            "merchant_country",
            "channel",
            "txn_type",
            "status",
            "device_id",
            "tx_count_5m",
            "spend_1h",
            "declined_count_24h",
            "cross_border_count_24h",
            "distinct_merchants_24h",
            "distinct_devices_24h",
            "high_value_txn_flag",
            "risk_rating",
            "kyc_status",
            "segment",
            "country_code",
            F.current_timestamp().alias("feature_generated_ts"),
        )
    )

    LOGGER.info("Writing gold risk features to %s", args.target_path)
    (
        gold.write.format("delta")
        .mode("overwrite")
        .partitionBy("snapshot_date")
        .save(args.target_path)
    )
    LOGGER.info("Gold risk feature build completed.")


if __name__ == "__main__":
    main()
