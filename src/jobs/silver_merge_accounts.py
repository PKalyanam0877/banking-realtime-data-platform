from __future__ import annotations

import argparse

from pyspark.sql import functions as F

from src.common.cdc import latest_cdc_frame, merge_cdc_to_delta
from src.common.config import load_config
from src.common.logging_utils import configure_logging
from src.common.schemas import account_cdc_schema
from src.common.spark import build_spark_session


LOGGER = configure_logging("silver_merge_accounts")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Merge account CDC into silver Delta table.")
    parser.add_argument("--config", required=True)
    parser.add_argument("--bronze-path", required=True, help="Can point to raw JSON or bronze Delta path.")
    parser.add_argument("--silver-path", required=True)
    parser.add_argument("--source-format", default="json", choices=["json", "parquet", "delta"])
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    config = load_config(args.config)
    spark = build_spark_session(
        app_name="silver-merge-accounts",
        shuffle_partitions=int(config.spark.get("shuffle_partitions", 16)),
        adaptive_enabled=bool(config.spark.get("adaptive_enabled", True)),
    )

    if args.source_format == "delta":
        account_df = spark.read.format("delta").load(args.bronze_path)
    elif args.source_format == "parquet":
        account_df = spark.read.schema(account_cdc_schema()).parquet(args.bronze_path)
    else:
        account_df = spark.read.schema(account_cdc_schema()).json(args.bronze_path)

    latest_df = latest_cdc_frame(account_df, business_key="account_id", ordering_columns=["op_ts", "updated_at"])

    silver_source = (
        latest_df
        .withColumn("record_start_ts", F.current_timestamp())
        .withColumn("record_updated_ts", F.current_timestamp())
        .withColumn("is_deleted", F.when(F.col("op") == F.lit("D"), F.lit(True)).otherwise(F.lit(False)))
    )

    merge_cdc_to_delta(
        spark=spark,
        source_df=silver_source,
        target_path=args.silver_path,
        business_key="account_id",
        partition_columns=["region"],
        mutable_columns=[
            "customer_id",
            "account_status",
            "risk_rating",
            "kyc_status",
            "segment",
            "country_code",
            "region",
            "source_system",
            "updated_at",
            "op",
            "op_ts",
        ],
    )
    LOGGER.info("Silver account merge complete: %s", args.silver_path)


if __name__ == "__main__":
    main()
