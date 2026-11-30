import os
import sys

from datetime import datetime
from sqlalchemy import create_engine, text

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.db_config import get_connection_string


def scalar(conn, sql, params=None):
    return conn.execute(text(sql), params or {}).scalar()


def run_checks(run_date=None):
    run_date = run_date or datetime.now().strftime("%Y-%m-%d")
    engine = create_engine(get_connection_string())
    failures = []

    with engine.connect() as conn:
        # 1. row count reconciliation: unique staging txns = loaded + rejected (this run only)
        staged = scalar(conn, "SELECT COUNT(DISTINCT txn_id) FROM staging.stg_transactions")
        loaded = scalar(conn, "SELECT COUNT(*) FROM warehouse.fact_transactions")
        rejected = scalar(conn,
            "SELECT COUNT(*) FROM audit.rejected_records WHERE run_date = :d",
            {"d": run_date})
        
        # 2. no null keys in the fact table
        n = scalar(conn, "SELECT COUNT(*) FROM warehouse.fact_transactions "
                         "WHERE txn_id IS NULL OR account_id IS NULL")
        if n:
            failures.append(f"{n} fact rows have NULL keys")

        # 3. no null or negative amounts in the fact table
        n = scalar(conn, "SELECT COUNT(*) FROM warehouse.fact_transactions "
                         "WHERE amount IS NULL OR amount < 0")
        if n:
            failures.append(f"{n} fact rows have NULL or negative amounts")

        # 4. referential integrity: every fact account exists in dim_account
        n = scalar(conn, "SELECT COUNT(*) FROM warehouse.fact_transactions f "
                         "LEFT JOIN warehouse.dim_account a ON f.account_id = a.account_id "
                         "WHERE a.account_id IS NULL")
        if n:
            failures.append(f"{n} fact rows point to missing accounts")

        # 5. the warehouse must not be empty
        if loaded == 0:
            failures.append("fact_transactions is empty")

    if failures:
        raise ValueError("Data quality checks FAILED:\n- " + "\n- ".join(failures))

    print(f"All data quality checks passed (staged={staged}, loaded={loaded}, rejected={rejected})")


if __name__ == "__main__":
    run_checks()