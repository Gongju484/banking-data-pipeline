# Automated Banking Transactions Data Pipeline

An end-to-end ETL pipeline that ingests daily banking transaction files, validates and cleans them, loads them into a PostgreSQL star-schema warehouse, and produces analytics and fraud-monitoring reports. The whole workflow is orchestrated by **Apache Airflow** on a daily schedule.

---

## 1. Problem statement

A bank receives transaction data every day (deposits, withdrawals, transfers, card payments). Raw data is often dirty: duplicate records, missing or negative amounts, and transactions linked to accounts that do not exist. Reports built on such data are unreliable.

This project automates the full flow: **extract → stage → clean and validate → load to warehouse → quality check → report**, and makes sure bad records are never silently lost. They are stored in an audit table with the reason for rejection.

---

## 2. Architecture

```
 Daily CSV files          Staging (raw)            Transform                Warehouse               Reporting
 ┌──────────────┐      ┌────────────────┐      ┌───────────────┐      ┌──────────────────┐      ┌─────────────────┐
 │ customers    │      │ stg_customers  │      │ remove dupes  │      │ dim_customer     │      │ daily_channel_  │
 │ accounts     │ ───► │ stg_accounts   │ ───► │ validate rows │ ───► │ dim_account      │ ───► │   summary       │
 │ transactions │      │ stg_transactions│     │ flag suspicious│     │ fact_transactions│      │ top_customers   │
 └──────────────┘      └────────────────┘      └──────┬────────┘      └──────────────────┘      │ suspicious_txns │
                                                      │                                         │ account_balance │
                                                      ▼                                         └─────────────────┘
                                              audit.rejected_records
                                              (bad rows + reason)
```

**Airflow DAG: `banking_etl_pipeline` (schedule: daily)**

```
generate_data → load_staging → transform → data_quality_check → build_reports
```

| Task | What it does |
|---|---|
| `generate_data` | Creates the day's raw CSVs with Faker, with deliberately injected dirty data. Files are written atomically (temp file, then rename) so a half-written file is never read. |
| `load_staging` | Loads the raw CSVs as-is into the `staging` schema. Truncates first, so re-runs are safe. |
| `transform` | Removes duplicate transactions, rejects invalid rows to `audit.rejected_records`, flags suspicious transactions, and loads clean data into the warehouse. |
| `data_quality_check` | Runs validation rules. The task **fails** if any rule fails, so bad data never reaches the reports. |
| `build_reports` | Creates or refreshes the reporting views. |

---

## 3. Tech stack

| Area | Tools |
|---|---|
| Language | Python 3.11 (pandas, SQLAlchemy, psycopg2, Faker) |
| Database | PostgreSQL 19 |
| Orchestration | Apache Airflow 3 (running in WSL) |
| Editor | Visual Studio Code |
| Environment | Windows 11 + WSL (Ubuntu) |

---

## 4. Project structure

```
banking_pipeline/
├── dags/
│   └── banking_etl_dag.py        # Airflow DAG definition
├── scripts/
│   ├── __init__.py
│   ├── generate_data.py          # creates daily CSVs with dirty data
│   ├── load_staging.py           # CSV -> staging tables
│   ├── transform.py              # clean, validate, flag, load warehouse
│   └── data_quality.py           # quality checks (fail the DAG on error)
├── sql/
│   ├── 01_create_staging.sql     # schemas + staging tables
│   ├── 02_create_warehouse.sql   # audit + warehouse tables
│   └── 03_create_reports.sql     # reporting views
├── config/
│   ├── __init__.py
│   └── db_config.py              # DB connection (reads environment variables)
├── data/
│   ├── landing/                  # daily CSVs arrive here
│   ├── processed/
│   └── rejected/
├── screenshots/                  # images used in this README
├── requirements.txt
└── README.md
```

---

## 5. Database design

Database: `banking_db`, split into four schemas.

| Schema | Purpose | Objects |
|---|---|---|
| `staging` | Raw data exactly as received | `stg_customers`, `stg_accounts`, `stg_transactions` |
| `warehouse` | Clean, modelled data (star schema) | `dim_customer`, `dim_account`, `fact_transactions` |
| `audit` | Rejected rows with reasons | `rejected_records` |
| `reporting` | Business-facing views | `daily_channel_summary`, `top_customers`, `suspicious_transactions`, `account_balance_summary` |

---

## 6. Data cleaning and validation rules

**Transform step**

| Rule | Action |
|---|---|
| Duplicate `txn_id` | Keep the first, drop the rest |
| `amount` is NULL | Reject with reason `NULL_AMOUNT` |
| `amount` is negative | Reject with reason `NEGATIVE_AMOUNT` |
| `account_id` not in accounts | Reject with reason `INVALID_ACCOUNT` |
| `amount` above threshold (48,000) | Load, but flag `is_suspicious = TRUE` |

**Data quality check step** (the DAG fails if any of these fail)

1. **Row-count reconciliation:** unique staged transactions = loaded + rejected
2. No NULL keys (`txn_id`, `account_id`) in the fact table
3. No NULL or negative amounts in the fact table
4. **Referential integrity:** every fact row points to an existing account
5. The fact table is not empty

---

## 7. Reports

| View | Business question |
|---|---|
| `reporting.daily_channel_summary` | How many transactions and how much value per day and channel (ATM, CARD, NEFT, UPI)? |
| `reporting.top_customers` | Who are the top 20 customers by transaction value? |
| `reporting.suspicious_transactions` | Which high-value transactions need review? |
| `reporting.account_balance_summary` | What is each account's current balance (opening balance + successful deposits - other successful transactions)? |

---

## 8. Design highlights

- **Idempotent tasks:** staging is truncated and the audit table is cleared per run date before loading, so a retry or re-run never creates duplicates.
- **Retries:** each task retries 2 times with a 2-minute delay.
- **`max_active_runs=1`:** prevents two runs from touching the same files and tables at once.
- **Atomic file writes:** CSVs are written to a temp file and renamed, so readers never see a half-written file.
- **No silent data loss:** every rejected record is kept in `audit.rejected_records` with a reason.
- **Quality gate:** the pipeline stops before reporting if validation fails.
- **Layered design:** separate staging, warehouse, audit and reporting schemas.

---

## 9. How to run

### Prerequisites
- Windows with WSL (Ubuntu), Python 3.11+, PostgreSQL, VS Code
- Apache Airflow 3 installed in a virtual environment inside WSL

### Step 1: Python environment (Windows)
```powershell
python -m venv venv
venv\Scripts\activate
pip install -r requirements.txt
```

### Step 2: Create the database and tables
```powershell
psql -U postgres -p 5433 -c "CREATE DATABASE banking_db;"
psql -U postgres -p 5433 -d banking_db -f sql/01_create_staging.sql
psql -U postgres -p 5433 -d banking_db -f sql/02_create_warehouse.sql
psql -U postgres -p 5433 -d banking_db -f sql/03_create_reports.sql
```
Use the port your PostgreSQL server listens on (mine is 5433).

### Step 3: Configure the database connection
Connection settings are read from environment variables (see `config/db_config.py`):

| Variable | Meaning |
|---|---|
| `DB_HOST` | Database host (from WSL this is the Windows host IP) |
| `DB_PORT` | Database port |
| `DB_NAME` | Database name (`banking_db`) |
| `DB_USER` | Database user |
| `DB_PASSWORD` | Database password |

### Step 4: Test the pipeline scripts without Airflow (optional)
```powershell
python scripts/generate_data.py
python scripts/load_staging.py
python scripts/transform.py
python scripts/data_quality.py
```

### Step 5: Run with Airflow (WSL)
Link the DAG into Airflow's dags folder:
```bash
ln -s /mnt/c/<path-to-project>/dags/banking_etl_dag.py ~/airflow/dags/banking_etl_dag.py
```

In **three separate WSL terminals**, activate the Airflow environment, export the DB settings, and start one process in each:
```bash
source <path-to>/airflow_venv/bin/activate
export DB_HOST=$(ip route show | grep default | awk '{print $3}')
export DB_PORT=5433
export DB_PASSWORD=<your-db-password>

airflow scheduler       # terminal 1
airflow api-server      # terminal 2
airflow dag-processor   # terminal 3
```

Open `http://localhost:8080`, log in, enable **banking_etl_pipeline**, and click **Trigger**.

### Step 6: Verify the results
```sql
SELECT COUNT(*) FROM warehouse.fact_transactions;
SELECT reject_reason, COUNT(*) FROM audit.rejected_records GROUP BY reject_reason;
SELECT * FROM reporting.daily_channel_summary;
SELECT * FROM reporting.top_customers LIMIT 5;
```

---

## 10. Screenshots

### 1. Airflow DAG: Graph view
![Airflow graph view](screenshots/01_airflow_graph.png)

*The `banking_etl_pipeline` DAG with five tasks running in sequence: generate_data → load_staging → transform → data_quality_check → build_reports. All tasks completed successfully, and the run finished in 47 seconds.*

### 2. Airflow DAG run: Task instances
![Airflow task instances](screenshots/02_task_instances.png)

*A successful DAG run with each task's state and duration. The grid on the left shows the history of earlier runs, and the latest run is fully green.*

### 3. Raw dirty data, rejected records and warehouse load
![Staging, rejected records and warehouse counts](screenshots/03_terminal_part1.png)

*Staging keeps the raw data exactly as received. It contains NULL amounts, negative amounts (-999) and transactions linked to the invalid account A999999. The transform step does not delete these rows. It routes them to `audit.rejected_records` with a reason (NULL_AMOUNT, NEGATIVE_AMOUNT, INVALID_ACCOUNT), 20 rows each. The warehouse then holds 1,940 clean transactions, of which 81 are flagged as suspicious.*

### 4. Reporting layer
![Reporting views](screenshots/04_terminal_part2.png)

*Analytics views built on the clean warehouse data. `daily_channel_summary` shows transaction count and total value per channel (ATM, CARD, NEFT, UPI), and `top_customers` ranks customers by total transaction value.*

> Data is randomly generated on every run, so exact counts differ between runs. In the run above, 1,940 loaded + 60 rejected = 2,000 unique transactions, which is exactly what the reconciliation check verifies.

---

## 11. Challenges faced and how I solved them

| Challenge | Cause | Solution |
|---|---|---|
| Could not log in to PostgreSQL | Several PostgreSQL versions were installed on different ports, and the password for the one I was connecting to was forgotten | Identified the right server by port, reset the password via a temporary `pg_hba.conf` change, then restored secure authentication |
| Airflow in WSL could not reach PostgreSQL on Windows | `localhost` inside WSL is not Windows, and `/etc/resolv.conf` gave a non-host address | Found the Windows host IP using `ip route`, set `DB_HOST` as an environment variable, and allowed the connection in PostgreSQL and the firewall |
| `load_staging` failed with a CSV parsing error | A manual run and a scheduled run for the same date wrote to the same CSV file at the same time, corrupting it | Added `max_active_runs=1` and made CSV writes atomic (temp file, then rename) |
| Too many transactions flagged as suspicious (about 19%) | Threshold was too low for the generated amount range | Raised the threshold to 48,000, flagging about 4% |
| Pandas error in the data generator | `random.choice` does not accept a pandas Series | Converted the column to a list first |

---

## 12. Future improvements

- Add `dim_date` and `dim_channel` tables to complete the star schema
- Email or Slack alerts when `data_quality_check` fails
- Process files incrementally with upsert logic instead of full reloads
- Use PySpark for the transform step to handle larger volumes
- Move credentials to Airflow Connections or a secrets manager
- Containerise the whole setup with Docker Compose
- Add unit tests for the transform and quality-check functions

---

## 13. Author

**Deepthi Srinivasan**
Data Engineering course project
GitHub: `Gonju484` | LinkedIn: `https://www.linkedin.com/in/deepthi-srinivasan-98aa20242/`
