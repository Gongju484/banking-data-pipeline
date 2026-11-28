import os
import sys
from datetime import datetime

import pandas as pd
from sqlalchemy import create_engine, text

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.db_config import get_connection_string

SUSPICIOUS_AMOUNT = 48000


def transform(run_date=None):
    run_date = run_date or datetime.now().strftime("%Y-%m-%d")
    engine = create_engine(get_connection_string())

    customers = pd.read_sql("SELECT * FROM staging.stg_customers", engine)
    accounts = pd.read_sql("SELECT * FROM staging.stg_accounts", engine)
    txns = pd.read_sql("SELECT * FROM staging.stg_transactions", engine)

    # ---- 1. remove exact duplicate transactions ----
    before = len(txns)
    txns = txns.drop_duplicates(subset="txn_id", keep="first")
    print(f"Removed {before - len(txns)} duplicate transactions")

    # ---- 2. find bad rows and give each a reason ----
    valid_accounts = set(accounts["account_id"])
    reasons = pd.Series("", index=txns.index)
    reasons[txns["amount"].isna()] = "NULL_AMOUNT"
    reasons[txns["amount"] < 0] = "NEGATIVE_AMOUNT"
    reasons[~txns["account_id"].isin(valid_accounts)] = "INVALID_ACCOUNT"

    bad_mask = reasons != ""
    rejected = txns[bad_mask].copy()
    rejected["reject_reason"] = reasons[bad_mask]
    rejected["run_date"] = run_date
    good = txns[~bad_mask].copy()

    # ---- 3. flag suspicious transactions ----
    good["txn_date"] = pd.to_datetime(good["txn_timestamp"]).dt.date
    good["is_suspicious"] = good["amount"] > SUSPICIOUS_AMOUNT

    # ---- 4. load into audit and warehouse (idempotent) ----
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM audit.rejected_records WHERE run_date = :d"), {"d": run_date})
        conn.execute(text("TRUNCATE warehouse.fact_transactions, warehouse.dim_account, warehouse.dim_customer CASCADE"))

    rejected[["txn_id", "account_id", "amount", "reject_reason", "run_date"]].to_sql(
        "rejected_records", engine, schema="audit", if_exists="append", index=False)

    customers.drop(columns="load_date").drop_duplicates("customer_id").to_sql(
        "dim_customer", engine, schema="warehouse", if_exists="append", index=False)
    accounts.drop(columns="load_date").drop_duplicates("account_id").to_sql(
        "dim_account", engine, schema="warehouse", if_exists="append", index=False)
    good[["txn_id", "account_id", "txn_type", "amount", "channel",
          "txn_timestamp", "txn_date", "status", "is_suspicious"]].to_sql(
        "fact_transactions", engine, schema="warehouse", if_exists="append", index=False)

    print(f"Rejected: {len(rejected)} | Loaded to fact: {len(good)} | "
          f"Suspicious: {int(good['is_suspicious'].sum())}")


if __name__ == "__main__":
    transform()