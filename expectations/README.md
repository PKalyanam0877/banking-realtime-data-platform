# Great Expectations Assets

This folder is where production expectation suites, checkpoints, and validation results would live when connected to a persistent GX context.

In this portfolio project, runtime validations are executed from `src/common/quality.py` using:

- Spark-native high-volume checks for completeness and policy validation
- Great Expectations sample-based contracts for auditable rule enforcement

For a real deployment, add:
- expectation suites per table and layer
- validation checkpoints
- Data Docs publication to S3
