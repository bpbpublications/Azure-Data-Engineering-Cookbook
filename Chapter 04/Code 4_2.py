df_raw = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "false") \
    .load("abfss://raw@stgazdeci.dfs.core.windows.net/users.csv")

df_raw.show(5)



df_clean = df_raw.dropna(subset=["email", "signup_date"])


df_clean = df_clean.fillna({
    "country": "Unknown",
    "referral_code": "N/A"
})


from pyspark.sql.functions import trim, lower, col
df_clean = df_clean.withColumn("email", trim(lower(col("email")))) \
                   .withColumn("country", trim(col("country")))



from pyspark.sql.functions import to_date
df_clean = df_clean.withColumn("signup_date", to_date(col("signup_date"), "yyyy-MM-dd"))


df_clean = df_clean.withColumn("age", col("age").cast("int"))


df_clean = df_clean.dropDuplicates(["email"])


df_clean.printSchema()
df_clean.orderBy("id").display()


df_clean.coalesce(1).write.format("csv") \
    .option("header", "true") \
    .mode("overwrite") \
    .save("abfss://silver@stgazdeci.dfs.core.windows.net/cleaned_users/")