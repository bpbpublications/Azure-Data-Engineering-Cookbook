from pyspark.sql.functions import col, trim, lower, coalesce, to_date, lit

df_users_raw = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "false") \
    .load("abfss://raw@stgazdeci.dfs.core.windows.net/users.csv")


# Step 1: Remove nulls in critical fields
df_users_step1 = df_users_raw.filter(
    col("email").isNotNull() & col("signup_date").isNotNull()
)

# Step 2: Trim/standardize fields and replace nulls with defaults
df_users_step2 = df_users_step1.select(
    col("id"),
    lower(trim(col("email"))).alias("email"),
    to_date(col("signup_date"), "yyyy-MM-dd").alias("signup_date"),
    coalesce(trim(col("country")), lit("Unknown")).alias("country"),
    coalesce(col("referral_code"), lit("N/A")).alias("referral_code"),
    col("age").cast("int").alias("age")
)

# Step 3: Drop duplicates
df_users_clean = df_users_step2.dropDuplicates(["email"])

# Step 4: Validate schema and preview
df_users_clean.printSchema()
display(df_users_clean.orderBy("id"))