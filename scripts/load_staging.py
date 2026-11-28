import os
import sys
from datetime import datetime

import pandas as pd
from sqlalchemy import create_engine, text

# let Python find the config folder when run from the project root
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.db_config import get_connection_string

LANDING_DIR = os.path.join("data", "landing")

# file prefix -> staging table
TABLES = {
    "customers": "stg_customers",
    "accounts": "stg_accounts",
    "transactions": "stg_transactions",
}


def load_staging(run_date=None):
    run_date = run_date or datetime.now().strftime("%Y-%m-%d")
    engine = create_engine(get_connection_string())

    for prefix, table in TABLES.items():
        file_path = os.path.join(LANDING_DIR, f"{prefix}_{run_date}.csv")
        if not os.path.exists(file_path):
            raise FileNotFoundError(f"Missing file: {file_path}")

        df = pd.read_csv(file_path)

        # clear old rows so re-running the same day doesn't create duplicates
        with engine.begin() as conn:
            conn.execute(text(f"TRUNCATE TABLE staging.{table}"))

        df.to_sql(table, engine, schema="staging", if_exists="append", index=False)
        print(f"Loaded {len(df)} rows into staging.{table}")


if __name__ == "__main__":
    load_staging()