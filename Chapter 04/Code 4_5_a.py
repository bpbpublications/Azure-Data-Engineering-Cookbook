%sql

-- Create temp views for each dataset with header option
CREATE OR REPLACE TEMP VIEW enriched_users_data AS
SELECT * FROM delta.`abfss://silver@stgazdeci.dfs.core.windows.net/enriched_users_data`;

SELECT
    campaign_id,
    campaign_name,
    COUNT(DISTINCT user_id) AS UniqueUsers,
    COUNT(DISTINCT txn_id) AS TotalTransactions,
    SUM(amount) AS TotalRevenue,
    AVG(amount) AS AvgTransaction,
    MAX(amount) AS MaxTransaction,
    MIN(amount) AS MinTransaction
FROM enriched_users_data
GROUP BY campaign_id, campaign_name;