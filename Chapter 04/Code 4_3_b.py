%sql
-- Create temp view from the raw DataFrame with header
CREATE OR REPLACE TEMP VIEW users_raw AS
SELECT * 
FROM csv.`abfss://raw@stgazdeci.dfs.core.windows.net/users.csv`
WITH (
  header = "true"
);

-- Remove nulls in critical fields
CREATE OR REPLACE TEMP VIEW users_step1 AS
SELECT *
FROM users_raw
WHERE email IS NOT NULL 
  AND signup_date IS NOT NULL;

-- Replace nulls with defaults
CREATE OR REPLACE TEMP VIEW users_step2 AS
SELECT 
    id,
    COALESCE(LOWER(TRIM(email)), '') AS email,
    TO_DATE(signup_date, 'yyyy-MM-dd') AS signup_date,
    COALESCE(TRIM(country), 'Unknown') AS country,
    COALESCE(referral_code, 'N/A') AS referral_code,
    CAST(age AS INT) AS age
FROM users_step1;

-- Drop duplicates
CREATE OR REPLACE TEMP VIEW users_clean AS
SELECT id, email, min(signup_date), country, referral_code, age
FROM users_step2
GROUP BY id, email, country, referral_code, age;

-- Preview data
SELECT * FROM users_clean ORDER BY id;
