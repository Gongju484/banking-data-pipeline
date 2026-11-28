CREATE TABLE IF NOT EXISTS audit.rejected_records (
    reject_id       SERIAL PRIMARY KEY,
    txn_id          VARCHAR(30),
    account_id      VARCHAR(20),
    amount          NUMERIC(15,2),
    reject_reason   TEXT,
    run_date        DATE,
    rejected_at     TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS warehouse.dim_customer (
    customer_id  VARCHAR(20) PRIMARY KEY,
    name         TEXT,
    city         TEXT,
    join_date    DATE,
    kyc_status   VARCHAR(20)
);

CREATE TABLE IF NOT EXISTS warehouse.dim_account (
    account_id       VARCHAR(20) PRIMARY KEY,
    customer_id      VARCHAR(20) REFERENCES warehouse.dim_customer(customer_id),
    account_type     VARCHAR(20),
    opening_balance  NUMERIC(15,2),
    branch           VARCHAR(20)
);

CREATE TABLE IF NOT EXISTS warehouse.fact_transactions (
    txn_id          VARCHAR(30) PRIMARY KEY,
    account_id      VARCHAR(20) REFERENCES warehouse.dim_account(account_id),
    txn_type        VARCHAR(20),
    amount          NUMERIC(15,2),
    channel         VARCHAR(20),
    txn_timestamp   TIMESTAMP,
    txn_date        DATE,
    status          VARCHAR(20),
    is_suspicious   BOOLEAN DEFAULT FALSE
);