from __future__ import annotations

import argparse
import json
import random
from datetime import datetime, timedelta
from pathlib import Path
from uuid import uuid4


REGIONS = ["us-east-1", "us-west-2"]
CHANNELS = ["MOBILE", "WEB", "ATM", "BRANCH", "POS"]
TXN_TYPES = ["PURCHASE", "TRANSFER", "ATM_WITHDRAWAL", "PAYMENT"]
STATUSES = ["APPROVED", "DECLINED", "SETTLED"]
COUNTRIES = ["US", "CA", "GB", "DE", "IN"]
RISK_RATINGS = ["LOW", "MEDIUM", "HIGH"]


def transaction_record(i: int, base_time: datetime) -> dict:
    txn_id = f"TXN-{i:08d}"
    account_id = f"ACC-{random.randint(1, 1500):06d}"
    customer_id = f"CUST-{random.randint(1, 1000):06d}"
    txn_ts = base_time - timedelta(minutes=random.randint(0, 180))
    amount = round(random.uniform(5, 25000), 2)
    merchant_country = random.choice(COUNTRIES)

    return {
        "txn_id": txn_id,
        "account_id": account_id,
        "customer_id": customer_id,
        "txn_ts": txn_ts.isoformat(),
        "amount": amount,
        "currency": "USD",
        "merchant_id": f"MER-{random.randint(1, 250):05d}",
        "merchant_country": merchant_country,
        "channel": random.choice(CHANNELS),
        "txn_type": random.choice(TXN_TYPES),
        "status": random.choice(STATUSES),
        "device_id": f"DEV-{random.randint(1, 5000):06d}",
        "event_type": "AUTH",
        "region": random.choice(REGIONS),
        "source_system": "card_processor",
        "op": random.choice(["I", "U"]),
        "op_ts": (txn_ts + timedelta(seconds=random.randint(1, 120))).isoformat(),
        "is_test_record": False,
    }


def account_record(i: int, base_time: datetime) -> dict:
    account_id = f"ACC-{i:06d}"
    customer_id = f"CUST-{random.randint(1, 1000):06d}"
    updated_at = base_time - timedelta(minutes=random.randint(0, 1440))

    return {
        "account_id": account_id,
        "customer_id": customer_id,
        "account_status": random.choice(["ACTIVE", "BLOCKED", "PENDING_REVIEW"]),
        "risk_rating": random.choice(RISK_RATINGS),
        "kyc_status": random.choice(["COMPLETE", "PENDING", "EXPIRED"]),
        "segment": random.choice(["RETAIL", "SMB", "CORPORATE"]),
        "country_code": "US",
        "region": random.choice(REGIONS),
        "source_system": "core_banking",
        "updated_at": updated_at.isoformat(),
        "op": random.choice(["I", "U"]),
        "op_ts": (updated_at + timedelta(seconds=random.randint(1, 120))).isoformat(),
    }


def write_jsonl(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row) + "\n")


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate sample banking CDC data.")
    parser.add_argument("--output", required=True)
    parser.add_argument("--tx-count", type=int, default=5000)
    parser.add_argument("--account-count", type=int, default=1500)
    args = parser.parse_args()

    output = Path(args.output)
    now = datetime.utcnow()

    tx_rows = [transaction_record(i, now) for i in range(args.tx_count)]
    acct_rows = [account_record(i, now) for i in range(1, args.account_count + 1)]

    batch_id = uuid4().hex[:10]
    write_jsonl(output / "transactions_cdc" / f"transactions_batch_{batch_id}.json", tx_rows)
    write_jsonl(output / "accounts_cdc" / f"accounts_batch_{batch_id}.json", acct_rows)
    print(f"Sample data generated under {output}")


if __name__ == "__main__":
    main()
