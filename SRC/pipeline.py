import json
import os
import re

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType


os.environ["PYSPARK_PYTHON"] = os.path.join(os.getcwd(), "venv", "Scripts", "python.exe")
os.environ["PYSPARK_DRIVER_PYTHON"] = os.environ["PYSPARK_PYTHON"]


def format_phone(phone):
    if phone is None:
        return None
    digits = re.sub(r"\D", "", phone)
    if len(digits) == 10:
        return f"{digits[:3]}-{digits[3:6]}-{digits[6:]}"
    return None


def process_partner(spark, cfg):
    df = (
        spark.read
        .option("header", "true")
        .option("delimiter", cfg["delimiter"])
        .csv(cfg["file_path"])
    )

    for source_col, target_col in cfg["column_mapping"].items():
        df = df.withColumnRenamed(source_col, target_col)

    phone_udf = F.udf(format_phone, StringType())

    df = (
        df
        .withColumn("first_name", F.initcap(F.col("first_name")))
        .withColumn("last_name", F.initcap(F.col("last_name")))
        .withColumn("email", F.lower(F.col("email")))
        .withColumn("phone", phone_udf(F.col("phone")))
        .withColumn("dob", F.to_date(F.col("dob"), cfg["dob_format"]))
        .withColumn("partner_code", F.lit(cfg["partner_code"]))
        .filter(F.col("external_id").isNotNull())
    )

    return df.select(
        "external_id",
        "first_name",
        "last_name",
        "dob",
        "email",
        "phone",
        "partner_code"
    )


def main():
    spark = SparkSession.builder.appName(
        "HealthcareEligibilityPipeline"
    ).getOrCreate()

    with open("config/partners.json") as f:
        partner_configs = json.load(f)

    final_df = None
    for cfg in partner_configs:
        partner_df = process_partner(spark, cfg)
        final_df = partner_df if final_df is None else final_df.unionByName(partner_df)

    final_df.show(truncate=False)

    output_dir = os.path.abspath("output/unified_eligibility")
    os.makedirs(output_dir, exist_ok=True)

    output_file = os.path.join(output_dir, "unified_eligibility.csv")

    (
        final_df
        .coalesce(1)
        .toPandas()
        .to_csv(output_file, index=False)
    )

    spark.stop()


if __name__ == "__main__":
    main()
