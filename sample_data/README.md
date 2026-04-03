# Generated Raw Data

This folder contains raw CDC files generated for the `banking-realtime-risk-platform` project.

## Included datasets
- `transactions_cdc/` — near real-time transaction CDC micro-batches in JSONL
- `accounts_cdc/` — account CDC batches in JSONL
- `quarantine_examples/` — intentionally malformed sample files for error-handling demos

## Highlights
- 2,000 accounts across 2,445 account CDC events
- 32,374 unique transactions across 35,154 transaction CDC events
- Inserts, updates, deletes, and late-arriving events
- Fraud/risk-like behavior: high-value payments, repeated declines, cross-border merchants, bursty activity

## Pipeline paths
- Transactions source path: `./sample_data/transactions_cdc`
- Accounts source path: `./sample_data/accounts_cdc`

## Do not use for the normal pipeline run
- `./sample_data/quarantine_examples`
