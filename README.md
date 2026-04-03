# Real-Time Enterprise Banking Risk Lakehouse

A portfolio-grade banking data engineering project that simulates an enterprise platform for ingesting, reconciling, validating, and serving **100M+ daily financial transactions** with **batch + near real-time** pipelines on AWS.

This repository is intentionally built to mirror the kind of ownership described in senior / enterprise data engineering roles:

- AWS Glue + PySpark ETL for bronze, silver, and gold layers
- S3 + Delta Lake lakehouse design with CDC merge patterns
- Airflow orchestration with retries, SLA-aware task flow, and alert hooks
- Great Expectations + PyTest for data contracts and production validation
- Redshift publish workflow for analytics and regulatory reporting
- Lambda-based landing-zone normalization for multi-region ingestion
- Terraform + GitHub Actions + Jenkins for CI/CD and infrastructure promotion
- SOX-aligned security posture with IAM, KMS, encryption, and Lake Formation-ready patterns

## Business Problem

A retail and commercial bank receives transaction events from card processors, core banking systems, online banking, ACH rails, and branch systems. Source systems publish **CDC files** and **micro-batch transaction drops** into regional landing buckets.

The bank must:

1. ingest source data with low latency,
2. reconcile frequent account and transaction updates,
3. maintain auditable Delta tables,
4. create ML-ready fraud / risk features,
5. publish curated datasets to Redshift for BI and regulatory reporting,
6. enforce data quality, encryption, lineage, and access controls.

## Reference Architecture

```mermaid
flowchart LR
    A[Core Banking CDC] --> B[S3 Regional Landing]
    C[Card Processor Drops] --> B
    D[Online Banking Events] --> B

    B --> E[Lambda Landing Router]
    E --> F[S3 Standardized Raw Zone]

    F --> G[Airflow / MWAA DAG]
    G --> H[Glue Spark Job - Bronze Ingest]
    H --> I[Delta Bronze on S3]

    I --> J[Glue Spark Job - Silver CDC Merge]
    J --> K[Delta Silver Transactions]
    J --> L[Delta Silver Accounts]

    K --> M[Glue Spark Job - Gold Risk Features]
    L --> M
    M --> N[Delta Gold Risk Mart]

    N --> O[Glue Publish Job]
    O --> P[Redshift Reporting Schemas]

    I --> Q[Great Expectations + PyTest Contracts]
    K --> Q
    N --> R[SageMaker Fraud / Risk Scoring]
    G --> S[SNS / PagerDuty / Ops Alerts]
```

## Data Domains

### Transaction CDC
Incoming records may contain inserts, updates, reversals, chargebacks, or deletes.

Key fields:

- `txn_id`
- `account_id`
- `customer_id`
- `txn_ts`
- `amount`
- `currency`
- `merchant_id`
- `merchant_country`
- `channel`
- `txn_type`
- `status`
- `device_id`
- `event_type`
- `op` (`I`, `U`, `D`)
- `op_ts`
- `source_system`

### Account CDC
Captures account master changes used for fraud and risk context.

Key fields:

- `account_id`
- `customer_id`
- `account_status`
- `risk_rating`
- `kyc_status`
- `segment`
- `country_code`
- `updated_at`
- `op`
- `op_ts`

## Lakehouse Layers

### Bronze
Immutable append-only landing history with ingestion metadata.

### Silver
Business-clean, deduplicated, latest-state Delta tables merged from CDC streams.

### Gold
ML-ready fraud and risk mart with temporal aggregations:
- 5-minute transaction counts
- 1-hour spend
- 24-hour merchant diversity
- 24-hour cross-border counts
- rolling failed transaction metrics
- account context from silver dimensions

## Repository Structure

```text
banking-realtime-risk-platform/
├── airflow/dags/
├── conf/
├── docs/
├── expectations/
├── infra/terraform/
├── lambda/landing_router/
├── scripts/
├── src/common/
├── src/jobs/
├── tests/
├── .github/workflows/
├── Jenkinsfile
├── Makefile
├── docker-compose.yml
├── pyproject.toml
└── requirements.txt
```

## Main Pipelines

### 1. Landing Router Lambda
Normalizes region-specific landing paths and emits audit metadata.

### 2. Bronze Ingestion Job
Reads micro-batch CDC drops from S3, enforces schema, adds metadata, and writes Delta bronze partitions.

### 3. Silver CDC Merge Jobs
Performs de-duplication and upserts using `MERGE` with latest-operation semantics.

### 4. Gold Risk Feature Job
Builds account-level risk aggregates for fraud analytics, BI, and downstream ML.

### 5. Redshift Publish Job
Exports gold data to S3 staging and uses Redshift `COPY` to load curated marts.

## Operational Features

- retry-safe writes and idempotent merge logic
- partitioning + Delta optimize strategy
- schema drift detection
- audit columns and record hashing
- metrics and alert hooks
- configurable batch windows by environment
- reusable Spark helpers and validation framework

## Local Development

### 1. Create environment

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 2. Generate demo CDC data

```bash
python scripts/generate_sample_data.py --output ./sample_data
```

### 3. Run jobs locally

```bash
python -m src.jobs.bronze_ingest_transactions   --config conf/dev.yaml   --source-path ./sample_data/transactions_cdc   --target-path ./warehouse/bronze/transactions

python -m src.jobs.silver_merge_transactions   --config conf/dev.yaml   --bronze-path ./warehouse/bronze/transactions   --silver-path ./warehouse/silver/transactions

python -m src.jobs.silver_merge_accounts   --config conf/dev.yaml   --bronze-path ./sample_data/accounts_cdc   --silver-path ./warehouse/silver/accounts

python -m src.jobs.gold_build_risk_features   --config conf/dev.yaml   --transactions-path ./warehouse/silver/transactions   --accounts-path ./warehouse/silver/accounts   --target-path ./warehouse/gold/risk_features
```

### 4. Run tests

```bash
pytest -q
```

## Example Resume Mapping

You can truthfully adapt this project into bullets like:

- Designed and implemented an AWS-based banking lakehouse using Glue, S3, Delta Lake, Redshift, Airflow, Lambda, and Terraform to ingest and reconcile CDC transaction data for fraud and risk analytics.
- Built near real-time PySpark pipelines with Delta `MERGE` patterns, reusable validation checks, and production-style orchestration, monitoring, and CI/CD.
- Modeled bronze, silver, and gold datasets with auditable schemas, partition strategy, and data quality controls to support analytics, reporting, and ML-ready fraud features.

## GitHub Push

```bash
git init
git add .
git commit -m "Initial commit: enterprise banking real-time risk lakehouse"
git branch -M main
git remote add origin <your-repo-url>
git push -u origin main
```

## Important Notes

This project is optimized for **portfolio depth and interview storytelling**. It is not a toy pipeline: it includes production patterns, reusable abstractions, validation, orchestration, infra, and documentation so you can explain architecture, trade-offs, and operational ownership in interviews.
