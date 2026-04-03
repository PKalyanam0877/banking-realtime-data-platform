# Pipeline Design - Enterprise Banking Transaction Platform

## 1. Objective

Create an auditable, scalable, low-latency platform for ingesting and reconciling high-volume banking transactions and account updates.

### Target Characteristics

- **Volume:** 100M+ transactions/day
- **Latency:** sub-15 minute near real-time availability in silver
- **Availability:** 99.9% monthly pipeline success target
- **RPO/RTO:** region-aware design with reproducible ingestion
- **Compliance:** encryption, least privilege, lineage, access segmentation

## 2. Design Principles

1. **Append-only bronze**
   - never mutate source history
   - retain raw plus normalized metadata for audit

2. **Idempotent silver merges**
   - late-arriving CDC supported using `op_ts`
   - latest operation per business key wins
   - deletes represented by `is_deleted`

3. **Gold serves business outcomes**
   - risk, reporting, and ML datasets separated from raw ingestion concerns

4. **Validation at every boundary**
   - schema, nullability, distributions, and freshness checks
   - failed batches quarantined instead of silently published

5. **Infrastructure as code**
   - environment promotion using Terraform + CI/CD

## 3. Data Flow

```mermaid
sequenceDiagram
    participant Source as Source Systems
    participant Landing as S3 Landing
    participant Lambda as Landing Router Lambda
    participant Airflow as Airflow MWAA
    participant Glue as Glue Spark Jobs
    participant Delta as Delta Lake
    participant GX as Great Expectations
    participant RS as Redshift

    Source->>Landing: CDC files + micro-batches
    Landing->>Lambda: S3 event notification
    Lambda->>Landing: normalize path / enrich metadata
    Airflow->>Glue: start bronze ingest
    Glue->>Delta: append bronze Delta table
    Airflow->>Glue: start silver merge
    Glue->>Delta: merge latest state
    Airflow->>GX: quality validation
    Airflow->>Glue: build gold features
    Glue->>Delta: write gold mart
    Airflow->>RS: publish curated snapshot
```

## 4. Storage and Partitioning Strategy

### Bronze Transactions
- Format: Delta Lake on S3
- Partition columns:
  - `ingest_date`
  - `region`

Reasoning:
- aligns with operational reload windows
- supports easy backfills
- limits small file proliferation

### Silver Transactions
- Format: Delta Lake
- Partition columns:
  - `txn_date`
  - `region`

Reasoning:
- supports temporal filtering for reporting and feature engineering

### Gold Risk Features
- Format: Delta Lake
- Partition columns:
  - `snapshot_date`

Reasoning:
- consumer-friendly snapshots for BI, model scoring, and reconciliation

## 5. CDC Merge Semantics

For both transactions and accounts:

- deduplicate by business key + highest `op_ts`
- `D` operations soft-delete the row
- `U` operations overwrite mutable columns
- maintain:
  - `record_start_ts`
  - `record_updated_ts`
  - `is_deleted`
  - `source_system`
  - `record_hash`

This provides traceability and simplifies audit walkthroughs.

## 6. Error Handling

### Landing Errors
Malformed files are copied to:
- `s3://.../quarantine/source=<name>/ingest_date=<yyyy-mm-dd>/`

### Bronze Errors
Schema violations:
- fail data contract
- write invalid batch metadata to audit prefix
- emit alert to SNS / PagerDuty connector

### Silver Merge Errors
- merge retries are enabled in orchestration
- failed batch can be replayed due to bronze immutability

## 7. Data Quality

### Examples
- required columns present
- `amount >= 0` for debit-like transaction types unless reversal
- `currency` in approved ISO list
- `op` in `I,U,D`
- freshness threshold for latest ingestion
- duplicate key rate below tolerance
- completeness on `txn_id`, `account_id`, `txn_ts`

We use:
- **Great Expectations** for data contracts and expectation suites
- **PyTest** for unit and regression validation on transforms

## 8. Security Controls

- SSE-KMS encryption for all buckets
- Redshift encryption enabled
- Glue, Lambda, and MWAA roles scoped by path and service
- Lake Formation ready for column / table governance
- PII fields masked or restricted at serving layer
- no secrets hardcoded; use environment variables / secret manager references

## 9. Downstream Consumers

### Analytics / Reporting
- Redshift reporting schemas for finance, operations, and risk analysts

### ML / Fraud
- gold feature tables exported to feature pipelines / SageMaker

### Audit / Reconciliation
- bronze history and silver change logic support explainability

## 10. Why This Looks Enterprise

This design goes beyond “read CSV and write parquet.” It reflects real ownership:

- multiple zones and domains
- CDC merge logic
- recoverability
- validation framework
- environment promotion
- IAM / encryption posture
- orchestration and supportability
- reusable code structure
