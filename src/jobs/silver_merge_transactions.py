from __future__ import annotations

import argparse

from pyspark.sql import functions as F

from src.common.cdc import latest_cdc_frame, merge_cdc_to_delta
from src.common.config import load_config
from src.common.logging_utils import configure_logging
from src.common.spark import build_spark_session


LOGGER = configure_logging("silver_merge_transactions")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Merge transaction CDC into silver Delta table.")
    parser.add_argument("--config", required=True)
    parser.add_argument("--bronze-path", required=True)
    parser.add_argument("--silver-path", required=True)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    config = load_config(args.config)
    spark = build_spark_session(
        app_name="silver-merge-transactions",
        shuffle_partitions=int(config.spark.get("shuffle_partitions", 16)),
        adaptive_enabled=bool(config.spark.get("adaptive_enabled", True)),
    )

    bronze_df = spark.read.format("delta").load(args.bronze_path)

    latest_df = latest_cdc_frame(
        bronze_df,
        business_key="txn_id",
        ordering_columns=["op_ts", "ingest_ts"],
    )

    silver_source = (
        latest_df
        .select(
            "txn_id",
            "account_id",
            "customer_id",
            "txn_ts",
            "txn_date",
            "amount",
            "currency",
            "merchant_id",
            "merchant_country",
            "channel",
            "txn_type",
            "status",
            "device_id",
            "event_type",
            "region",
            "source_system",
            "op",
            "op_ts",
            "record_hash",
        )
        .withColumn("record_start_ts", F.current_timestamp())
        .withColumn("record_updated_ts", F.current_timestamp())
        .withColumn("is_deleted", F.when(F.col("op") == F.lit("D"), F.lit(True)).otherwise(F.lit(False)))
    )

    merge_cdc_to_delta(
        spark=spark,
        source_df=silver_source,
        target_path=args.silver_path,
        business_key="txn_id",
        partition_columns=["txn_date", "region"],
        mutable_columns=[
            "account_id",
            "customer_id",
            "txn_ts",
            "txn_date",
            "amount",
            "currency",
            "merchant_id",
            "merchant_country",
            "channel",
            "txn_type",
            "status",
            "device_id",
            "event_type",
            "region",
            "source_system",
            "op",
            "op_ts",
            "record_hash",
        ],
    )
    LOGGER.info("Silver transaction merge complete: %s", args.silver_path)


if __name__ == "__main__":
    main()
