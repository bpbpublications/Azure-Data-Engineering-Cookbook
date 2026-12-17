# Load DataFrames from CSVs with headers
df_users = spark.read.format("csv").option("header", True).load(
    "abfss://silver@stgazdeci.dfs.core.windows.net/cleaned_users"
)
df_txn = spark.read.format("csv").option("header", True).load(
    "abfss://raw@stgazdeci.dfs.core.windows.net/transactions.csv"
)
df_campaign = spark.read.format("csv").option("header", True).load(
    "abfss://raw@stgazdeci.dfs.core.windows.net/campaigns.csv"
)

# Register DataFrames as Temp Views
df_users.createOrReplaceTempView("users")
df_txn.createOrReplaceTempView("transactions")
df_campaign.createOrReplaceTempView("campaigns")

# SparkSQL query: join users and transactions, enrich with campaigns
df_enriched = spark.sql("""
    SELECT u.id as user_id, u.name, u.email, u.country,
           t.txn_id, t.amount, t.campaign_id,
           c.campaign_name, c.start_date, c.end_date
    FROM users u
    INNER JOIN transactions t
        ON u.id = t.uid
    LEFT JOIN campaigns c
        ON t.campaign_id = c.campaign_id
""")

# Validate the results
df_enriched.printSchema()
df_enriched.show()