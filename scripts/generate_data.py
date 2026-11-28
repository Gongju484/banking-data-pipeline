import os
import random
from datetime import datetime, timedelta

import pandas as pd
from faker import Faker

fake = Faker("en_IN")
LANDING_DIR = os.path.join("data", "landing")

CITIES = ["Chennai", "Mumbai", "Delhi", "Bengaluru", "Hyderabad", "Kolkata", "Pune"]
BRANCHES = ["BR001", "BR002", "BR003", "BR004", "BR005"]
CHANNELS = ["ATM", "UPI", "NEFT", "CARD"]
TXN_TYPES = ["DEPOSIT", "WITHDRAWAL", "TRANSFER", "PAYMENT"]


def generate(run_date=None, n_customers=200, n_txns=2000):
    run_date = run_date or datetime.now().strftime("%Y-%m-%d")
    os.makedirs(LANDING_DIR, exist_ok=True)

    # ---------- customers ----------
    customers = pd.DataFrame({
        "customer_id": [f"C{i:05d}" for i in range(1, n_customers + 1)],
        "name": [fake.name() for _ in range(n_customers)],
        "city": [random.choice(CITIES) for _ in range(n_customers)],
        "join_date": [fake.date_between(start_date="-5y", end_date="-30d")
                      for _ in range(n_customers)],
        "kyc_status": [random.choice(["VERIFIED", "VERIFIED", "VERIFIED", "PENDING"])
                       for _ in range(n_customers)],
    })

    # ---------- accounts (one per customer) ----------
    accounts = pd.DataFrame({
        "account_id": [f"A{i:06d}" for i in range(1, n_customers + 1)],
        "customer_id": customers["customer_id"],
        "account_type": [random.choice(["SAVINGS", "CURRENT"]) for _ in range(n_customers)],
        "opening_balance": [round(random.uniform(1000, 200000), 2) for _ in range(n_customers)],
        "branch": [random.choice(BRANCHES) for _ in range(n_customers)],
    })

    # ---------- transactions ----------
    base = datetime.strptime(run_date, "%Y-%m-%d")
    account_ids = accounts["account_id"].tolist()
    txns = pd.DataFrame({
        "txn_id": [f"T{run_date.replace('-', '')}{i:06d}" for i in range(1, n_txns + 1)],
        "account_id": [random.choice(account_ids) for _ in range(n_txns)],
        "txn_type": [random.choice(TXN_TYPES) for _ in range(n_txns)],
        "amount": [round(random.uniform(50, 50000), 2) for _ in range(n_txns)],
        "channel": [random.choice(CHANNELS) for _ in range(n_txns)],
        "txn_timestamp": [base + timedelta(seconds=random.randint(0, 86399))
                          for _ in range(n_txns)],
        "status": [random.choice(["SUCCESS"] * 9 + ["FAILED"]) for _ in range(n_txns)],
    })

    # ---------- inject dirty data ----------
    n = len(txns)
    txns.loc[random.sample(range(n), int(n * 0.01)), "amount"] = None          # null amounts
    txns.loc[random.sample(range(n), int(n * 0.01)), "amount"] = -999.0        # negative amounts
    txns.loc[random.sample(range(n), int(n * 0.01)), "account_id"] = "A999999" # invalid accounts
    dupes = txns.sample(int(n * 0.02))                                         # duplicate rows
    txns = pd.concat([txns, dupes], ignore_index=True).sample(frac=1).reset_index(drop=True)

    # ---------- save ----------
    for name, df in [("customers", customers), ("accounts", accounts), ("transactions", txns)]:
        final = os.path.join(LANDING_DIR, f"{name}_{run_date}.csv")
        tmp = final + ".tmp"
        df.to_csv(tmp, index=False)
        os.replace(tmp, final)
    print(f"Generated files for {run_date}: "
          f"{len(customers)} customers, {len(accounts)} accounts, {len(txns)} transactions")


if __name__ == "__main__":
    generate()