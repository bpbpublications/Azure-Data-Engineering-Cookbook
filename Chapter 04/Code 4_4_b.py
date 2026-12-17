%sql
-- Create temp views for each dataset with header option
CREATE OR REPLACE TEMP VIEW users AS
SELECT * FROM csv.`abfss://silver@stgazdeci.dfs.core.windows.net/cleaned_users` 
WITH (
  header = "true"
);

CREATE OR REPLACE TEMP VIEW transactions AS
SELECT * FROM csv.`abfss://raw@stgazdeci.dfs.core.windows.net/transactions.csv`
WITH (
  header = "true"
);

CREATE OR REPLACE TEMP VIEW campaigns AS
SELECT * FROM csv.`abfss://raw@stgazdeci.dfs.core.windows.net/campaigns.csv`
WITH (
  header = "true"
);

-- Standardize column names (example: id → user_id, uid → user_id)
CREATE OR REPLACE TEMP VIEW users_std AS
SELECT id AS user_id, name, email, country
FROM users;

CREATE OR REPLACE TEMP VIEW transactions_std AS
SELECT uid AS user_id, txn_id, amount, campaign_id
FROM transactions;

-- Inner join: Users with transactions
CREATE OR REPLACE TEMP VIEW user_txn AS
SELECT u.user_id, u.name, u.email, u.country,
       t.txn_id, t.amount, t.campaign_id
FROM users_std u
INNER JOIN transactions_std t
ON u.user_id = t.user_id;

-- Left join: Enrich with campaign metadata
CREATE OR REPLACE TABLE silver_enriched_users_data
USING delta
AS
SELECT ut.*, c.campaign_name, c.start_date, c.end_date
FROM user_txn ut
LEFT JOIN campaigns c
ON ut.campaign_id = c.campaign_id;

-- Select enriched_users_data
SELECT * FROM silver_enriched_users_data
