CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS warehouse;
CREATE SCHEMA IF NOT EXISTS reporting;
CREATE SCHEMA IF NOT EXISTS audit;

CREATE TABLE IF NOT EXISTS staging.stg_customers (
    customer_id   VARCHAR(20),
    name          TEXT,
    city          TEXT,
    join_date     DATE,
    kyc_status    VARCHAR(20),
    load_date     DATE DEFAULT CURRENT_DATE
);

CREATE TABLE IF NOT EXISTS staging.stg_accounts (
    account_id       VARCHAR(20),
    customer_id      VARCHAR(20),
    account_type     VARCHAR(20),
    opening_balance  NUMERIC(15,2),
    branch           VARCHAR(20),
    load_date        DATE DEFAULT CURRENT_DATE
);

CREATE TABLE IF NOT EXISTS staging.stg_transactions (
    txn_id         VARCHAR(30),
    account_id     VARCHAR(20),
    txn_type       VARCHAR(20),
    amount         NUMERIC(15,2),
    channel        VARCHAR(20),
    txn_timestamp  TIMESTAMP,
    status         VARCHAR(20),
    load_date      DATE DEFAULT CURRENT_DATE
);