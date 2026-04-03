from __future__ import annotations

from typing import Iterable

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F


def with_record_hash(df: DataFrame, columns: Iterable[str]) -> DataFrame:
    hash_expr = F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in columns]), 256)
    return df.withColumn("record_hash", hash_expr)


def latest_cdc_frame(df: DataFrame, business_key: str, ordering_columns: list[str]) -> DataFrame:
    order_exprs = [F.col(col_name).desc() for col_name in ordering_columns]
    window = Window.partitionBy(business_key).orderBy(*order_exprs)
    return (
        df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def ensure_delta_table(spark: SparkSession, target_path: str, df: DataFrame, partition_columns: list[str]) -> None:
    if DeltaTable.isDeltaTable(spark, target_path):
        return
    (
        df.limit(0)
        .write.format("delta")
        .mode("overwrite")
        .partitionBy(*partition_columns)
        .save(target_path)
    )


def merge_cdc_to_delta(
    spark: SparkSession,
    source_df: DataFrame,
    target_path: str,
    business_key: str,
    partition_columns: list[str],
    mutable_columns: list[str],
) -> None:
    ensure_delta_table(spark, target_path, source_df, partition_columns)
    delta_table = DeltaTable.forPath(spark, target_path)

    update_map = {col_name: f"src.{col_name}" for col_name in mutable_columns}
    update_map.update(
        {
            "record_updated_ts": "current_timestamp()",
            "is_deleted": "CASE WHEN src.op = 'D' THEN true ELSE false END",
        }
    )

    insert_map = {col_name: f"src.{col_name}" for col_name in source_df.columns}
    insert_map.update(
        {
            "record_start_ts": "current_timestamp()",
            "record_updated_ts": "current_timestamp()",
            "is_deleted": "CASE WHEN src.op = 'D' THEN true ELSE false END",
        }
    )

    (
        delta_table.alias("tgt")
        .merge(source_df.alias("src"), f"tgt.{business_key} = src.{business_key}")
        .whenMatchedUpdate(set=update_map)
        .whenNotMatchedInsert(values=insert_map)
        .execute()
    )
