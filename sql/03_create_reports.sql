CREATE OR REPLACE VIEW reporting.daily_channel_summary AS
SELECT txn_date, channel,
       COUNT(*)    AS txn_count,
       SUM(amount) AS total_amount
FROM warehouse.fact_transactions
WHERE status = 'SUCCESS'
GROUP BY txn_date, channel
ORDER BY txn_date, channel;

CREATE OR REPLACE VIEW reporting.top_customers AS
SELECT c.customer_id, c.name, c.city,
       COUNT(*)      AS txn_count,
       SUM(f.amount) AS total_value
FROM warehouse.fact_transactions f
JOIN warehouse.dim_account a  ON f.account_id = a.account_id
JOIN warehouse.dim_customer c ON a.customer_id = c.customer_id
WHERE f.status = 'SUCCESS'
GROUP BY c.customer_id, c.name, c.city
ORDER BY total_value DESC
LIMIT 20;

CREATE OR REPLACE VIEW reporting.suspicious_transactions AS
SELECT f.txn_id, f.account_id, f.txn_type, f.amount, f.channel, f.txn_timestamp
FROM warehouse.fact_transactions f
WHERE f.is_suspicious
ORDER BY f.amount DESC;

CREATE OR REPLACE VIEW reporting.account_balance_summary AS
SELECT a.account_id, a.account_type, a.branch, a.opening_balance,
       a.opening_balance
         + COALESCE(SUM(CASE WHEN f.txn_type = 'DEPOSIT' THEN f.amount ELSE -f.amount END), 0)
         AS current_balance
FROM warehouse.dim_account a
LEFT JOIN warehouse.fact_transactions f
       ON a.account_id = f.account_id AND f.status = 'SUCCESS'
GROUP BY a.account_id, a.account_type, a.branch, a.opening_balance;