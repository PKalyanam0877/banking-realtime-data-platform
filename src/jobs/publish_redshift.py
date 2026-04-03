from __future__ import annotations

import argparse
from uuid import uuid4

from src.common.config import load_config
from src.common.logging_utils import configure_logging
from src.common.redshift import execute_sql, redshift_connection
from src.common.spark import build_spark_session


LOGGER = configure_logging("publish_redshift")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Publish gold risk features into Redshift.")
    parser.add_argument("--config", required=True)
    parser.add_argument("--gold-path", required=True)
    parser.add_argument("--snapshot-date", required=True)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    config = load_config(args.config)
    spark = build_spark_session("publish-redshift")

    redshift_cfg = config.redshift
    staging_path = f"{redshift_cfg['staging_s3_path'].rstrip('/')}/{args.snapshot_date}/{uuid4().hex}"

    LOGGER.info("Reading gold snapshot from %s", args.gold_path)
    gold_df = (
        spark.read.format("delta").load(args.gold_path)
        .filter(f"snapshot_date = '{args.snapshot_date}'")
    )

    LOGGER.info("Writing parquet stage for Redshift COPY: %s", staging_path)
    gold_df.write.mode("overwrite").parquet(staging_path)

    create_sql = f"""
    create schema if not exists {redshift_cfg['schema']};

    create table if not exists {redshift_cfg['schema']}.risk_features (
        snapshot_date date,
        txn_id varchar(64),
        txn_ts timestamp,
        account_id varchar(64),
        customer_id varchar(64),
        region varchar(16),
        amount double precision,
        currency varchar(8),
        merchant_id varchar(64),
        merchant_country varchar(8),
        channel varchar(32),
        txn_type varchar(32),
        status varchar(32),
        device_id varchar(128),
        tx_count_5m integer,
        spend_1h double precision,
        declined_count_24h integer,
        cross_border_count_24h integer,
        distinct_merchants_24h integer,
        distinct_devices_24h integer,
        high_value_txn_flag integer,
        risk_rating varchar(32),
        kyc_status varchar(32),
        segment varchar(32),
        country_code varchar(8),
        feature_generated_ts timestamp
    );
    """

    delete_sql = f"""
    delete from {redshift_cfg['schema']}.risk_features
    where snapshot_date = '{args.snapshot_date}';
    """

    copy_sql = f"""
    copy {redshift_cfg['schema']}.risk_features
    from '{staging_path}'
    iam_role '{redshift_cfg['iam_role']}'
    format as parquet;
    """

    with redshift_connection(
        host=redshift_cfg["host"],
        port=int(redshift_cfg["port"]),
        database=redshift_cfg["database"],
        user=redshift_cfg["user"],
        password=redshift_cfg["password"],
    ) as connection:
        execute_sql(connection, create_sql)
        execute_sql(connection, delete_sql)
        execute_sql(connection, copy_sql)

    LOGGER.info("Redshift publish completed for snapshot_date=%s", args.snapshot_date)


if __name__ == "__main__":
    main()
