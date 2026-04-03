from __future__ import annotations

from dataclasses import dataclass
from typing import Sequence

import great_expectations as gx
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass(frozen=True)
class QualityCheckResult:
    check_name: str
    passed: bool
    details: str


def run_basic_contract_checks(
    df: DataFrame,
    required_columns: Sequence[str],
    allowed_ops: Sequence[str],
    allowed_currencies: Sequence[str],
    completeness_threshold: float,
) -> list[QualityCheckResult]:
    results: list[QualityCheckResult] = []

    missing_columns = [column for column in required_columns if column not in df.columns]
    results.append(
        QualityCheckResult(
            check_name="required_columns_present",
            passed=not missing_columns,
            details="missing=" + ",".join(missing_columns) if missing_columns else "ok",
        )
    )

    total_rows = df.count()
    non_null_key_rows = df.filter(
        F.col("txn_id").isNotNull() & F.col("account_id").isNotNull() & F.col("txn_ts").isNotNull()
    ).count()
    completeness_ratio = (non_null_key_rows / total_rows) if total_rows else 1.0
    results.append(
        QualityCheckResult(
            check_name="key_completeness_threshold",
            passed=completeness_ratio >= completeness_threshold,
            details=f"ratio={completeness_ratio:.4f}",
        )
    )

    invalid_ops = df.filter(~F.col("op").isin(list(allowed_ops))).count()
    results.append(
        QualityCheckResult(
            check_name="allowed_operations",
            passed=invalid_ops == 0,
            details=f"invalid_ops={invalid_ops}",
        )
    )

    invalid_currency = df.filter(~F.col("currency").isin(list(allowed_currencies))).count()
    results.append(
        QualityCheckResult(
            check_name="allowed_currencies",
            passed=invalid_currency == 0,
            details=f"invalid_currency_rows={invalid_currency}",
        )
    )

    negative_amounts = df.filter((F.col("amount") < 0) & (~F.col("event_type").isin(["REVERSAL", "REFUND"]))).count()
    results.append(
        QualityCheckResult(
            check_name="negative_amount_policy",
            passed=negative_amounts == 0,
            details=f"unexpected_negative_amount_rows={negative_amounts}",
        )
    )

    return results


def assert_quality(results: Sequence[QualityCheckResult]) -> None:
    failed = [item for item in results if not item.passed]
    if failed:
        formatted = "; ".join(f"{item.check_name}: {item.details}" for item in failed)
        raise ValueError(f"Quality validation failed: {formatted}")


def run_great_expectations_sample(df: DataFrame, sample_rows: int = 5000) -> None:
    """
    Great Expectations contract on a bounded sample.
    Heavy-volume checks remain in Spark; GX is used here for schema and value expectations
    that are easy to audit and portable across environments.
    """
    sample_pdf = df.limit(sample_rows).toPandas()
    if sample_pdf.empty:
        return

    context = gx.get_context(mode="ephemeral")
    data_source = context.data_sources.add_pandas(name="banking_sample_source")
    asset = data_source.add_dataframe_asset(name="sample_batch")
    batch_definition = asset.add_batch_definition_whole_dataframe("sample_batch_definition")
    batch = batch_definition.get_batch(batch_parameters={"dataframe": sample_pdf})
    validator = batch.get_validator()

    validator.expect_column_to_exist("txn_id")
    validator.expect_column_to_exist("account_id")
    validator.expect_column_values_to_not_be_null("txn_id")
    validator.expect_column_values_to_not_be_null("account_id")
    validator.expect_column_values_to_be_in_set("op", ["I", "U", "D"])
    validator.expect_column_values_to_be_between("amount", min_value=-1000000, max_value=1000000)

    result = validator.validate()
    if not result.success:
        raise ValueError("Great Expectations sample validation failed.")
