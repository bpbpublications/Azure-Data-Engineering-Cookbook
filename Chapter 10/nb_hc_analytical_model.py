# Notebook to build healthcare analytical model

from pyspark.sql.functions import col, concat_ws, datediff
dim_patient_df = (
    spark.read.table("patients_std")
    .select(
        "patient_id",
        concat_ws(" ", col("first_name"), col("last_name")).alias("full_name"),
        "gender",
        "city",
        "state",
        "date_of_birth"
    )
)
dim_patient_df.write.mode("overwrite").format("delta").saveAsTable("dim_patient")

dim_provider_df = (
    spark.read.table("providers_std")
    .select(
        "provider_id",
        "provider_name",
        "specialization",
        "department",
        "city",
        "provider_type"
    )
)
dim_provider_df.write.mode("overwrite").format("delta").saveAsTable("dim_provider")

fact_encounters_df = (
    spark.read.table("encounters_std")
    .select(
        "encounter_id",
        "patient_id",
        "provider_id",
        "encounter_date",
        "visit_cost",
        "admission_flag",
        datediff(col("discharge_date"), col("encounter_date")).alias("length_of_stay")
    )
)
fact_encounters_df.write.mode("overwrite").format("delta").saveAsTable("fact_encounters")