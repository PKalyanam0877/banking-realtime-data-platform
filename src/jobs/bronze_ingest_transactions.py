from __future__ import annotations

import argparse

from pyspark.sql import functions as F

from src.common.cdc import with_record_hash
from src.common.config import load_config
from src.common.logging_utils import configure_logging
from src.common.quality import assert_quality, run_basic_contract_checks, run_great_expectations_sample
from src.common.schemas import transaction_cdc_schema
from src.common.spark import build_spark_session


LOGGER = configure_logging("bronze_ingest_transactions")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Bronze ingestion for transaction CDC.")
    parser.add_argument("--config", required=True)
    parser.add_argument("--source-path", required=True)
    parser.add_argument("--target-path", required=True)
    parser.add_argument("--source-format", default="json", choices=["json", "parquet"])
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    config = load_config(args.config)

    spark = build_spark_session(
        app_name="bronze-ingest-transactions",
        shuffle_partitions=int(config.spark.get("shuffle_partitions", 16)),
        adaptive_enabled=bool(config.spark.get("adaptive_enabled", True)),
    )

    LOGGER.info("Reading source data from %s", args.source_path)
    reader = spark.read
    if args.source_format == "json":
        df = reader.schema(transaction_cdc_schema()).json(args.source_path)
    else:
        df = reader.schema(transaction_cdc_schema()).parquet(args.source_path)

    df = (
        df.withColumn("ingest_ts", F.current_timestamp())
        .withColumn("ingest_date", F.to_date(F.current_timestamp()))
        .withColumn("txn_date", F.to_date("txn_ts"))
        .withColumn("source_file", F.input_file_name())
    )

    df = with_record_hash(
        df,
        columns=[
            "txn_id",
            "account_id",
            "customer_id",
            "txn_ts",
            "amount",
            "currency",
            "status",
            "op",
            "op_ts",
        ],
    )

    quality_results = run_basic_contract_checks(
        df=df,
        required_columns=["txn_id", "account_id", "txn_ts", "amount", "currency", "op", "op_ts"],
        allowed_ops=config.quality.get("allowed_ops", ["I", "U", "D"]),
        allowed_currencies=config.quality.get("allowed_currencies", ["USD"]),
        completeness_threshold=float(config.quality.get("completeness_threshold", 0.99)),
    )
    assert_quality(quality_results)
    run_great_expectations_sample(df, sample_rows=int(config.quality.get("sample_rows_for_gx", 5000)))

    LOGGER.info("Writing bronze transactions to %s", args.target_path)
    (
        df.write.format("delta")
        .mode("append")
        .partitionBy("ingest_date", "region")
        .save(args.target_path)
    )
    LOGGER.info("Bronze ingestion completed successfully.")


if __name__ == "__main__":
    main()
