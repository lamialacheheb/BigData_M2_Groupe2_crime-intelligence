"""
Crime Intelligence - preparation pipeline (Task 1 as a standalone script).

Reads the raw Chicago Crimes CSV with an explicit schema, applies the cleaning
rules documented in the notebook (Task 1), adds the derived time columns and
writes two Parquet versions to data/processed/:
    - crimes_clean.parquet          (used by the whole notebook)
    - crimes_clean_by_year.parquet  (partitioned by year, used in Task 8)

Usage (from the repository root, virtual environment active):
    python src/crime_pipeline.py
or
    spark-submit src/crime_pipeline.py
"""

import os
import sys
from pathlib import Path

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

from pyspark.sql import SparkSession, functions as F, types as T

ROOT = Path(__file__).resolve().parents[1]
RAW_CSV = ROOT / "data" / "raw" / "crimes_2021_2025.csv"
OUT = ROOT / "data" / "processed"

CRIME_SCHEMA = T.StructType([
    T.StructField("id", T.LongType()),
    T.StructField("case_number", T.StringType()),
    T.StructField("date", T.StringType()),
    T.StructField("block", T.StringType()),
    T.StructField("iucr", T.StringType()),
    T.StructField("primary_type", T.StringType()),
    T.StructField("description", T.StringType()),
    T.StructField("location_description", T.StringType()),
    T.StructField("arrest", T.BooleanType()),
    T.StructField("domestic", T.BooleanType()),
    T.StructField("beat", T.StringType()),
    T.StructField("district", T.StringType()),
    T.StructField("ward", T.IntegerType()),
    T.StructField("community_area", T.IntegerType()),
    T.StructField("fbi_code", T.StringType()),
    T.StructField("x_coordinate", T.DoubleType()),
    T.StructField("y_coordinate", T.DoubleType()),
    T.StructField("year", T.IntegerType()),
    T.StructField("updated_on", T.StringType()),
    T.StructField("latitude", T.DoubleType()),
    T.StructField("longitude", T.DoubleType()),
])

# 22 active police districts (13, 21 and 23 no longer exist)
VALID_DISTRICTS = [f"{d:03d}" for d in range(1, 26) if d not in (13, 21, 23)]
TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSS"


def build_spark():
    return (SparkSession.builder.master("local[*]").appName("crime-intelligence-pipeline")
            .config("spark.driver.memory", "4g")
            .config("spark.sql.shuffle.partitions", 16)
            .config("spark.sql.session.timeZone", "America/Chicago")
            .getOrCreate())


def clean_crimes(raw):
    """Apply cleaning rules R1-R7 (see notebook, Task 1)."""
    df = (raw
          .withColumn("district", F.lpad(F.trim("district"), 3, "0"))
          .withColumn("ts", F.to_timestamp("date", TS_FORMAT))
          .withColumn("updated_ts", F.to_timestamp("updated_on", TS_FORMAT)))

    in_city = F.col("latitude").between(41.6, 42.1) & F.col("longitude").between(-87.95, -87.5)
    outside = F.col("latitude").isNotNull() & F.col("longitude").isNotNull() & ~in_city
    bad_area = F.col("community_area").isNull() | ~F.col("community_area").between(1, 77)
    bad_district = F.col("district").isNull() | ~F.col("district").isin(VALID_DISTRICTS)
    hms = F.date_format("ts", "HH:mm:ss")

    df = (df
          .dropDuplicates(["id"])                                                         # R1
          .filter(F.col("ts").isNotNull()
                  & F.col("ts").between(F.lit("2021-01-01"), F.lit("2025-12-31 23:59:59")))  # R2
          .withColumn("latitude", F.when(outside, None).otherwise(F.col("latitude")))      # R3
          .withColumn("longitude", F.when(outside, None).otherwise(F.col("longitude")))
          .withColumn("x_coordinate", F.when(outside, None).otherwise(F.col("x_coordinate")))
          .withColumn("y_coordinate", F.when(outside, None).otherwise(F.col("y_coordinate")))
          .withColumn("community_area", F.when(bad_area, None).otherwise(F.col("community_area")))  # R4
          .withColumn("district", F.when(bad_district, None).otherwise(F.col("district")))          # R5
          .withColumn("midnight_exact", hms == "00:00:00")                                # R6
          .withColumn("noon_exact", hms == "12:00:00")
          .withColumn("default_time", F.col("midnight_exact") | F.col("noon_exact"))
          .withColumn("first_of_month", F.dayofmonth("ts") == 1)
          .withColumn("has_coords", F.col("latitude").isNotNull())
          .withColumn("year", F.year("ts"))                                               # R7
          .withColumn("event_date", F.to_date("ts"))
          .withColumn("month", F.month("ts"))
          .withColumn("year_month", F.date_format("ts", "yyyy-MM"))
          .withColumn("dow", F.dayofweek("ts"))
          .withColumn("dow_name", F.date_format("ts", "E"))
          .withColumn("hour", F.hour("ts"))
          .withColumn("is_weekend", F.col("dow").isin(1, 7))
          .withColumn("is_night", (F.col("hour") >= 22) | (F.col("hour") < 6))
          .withColumn("period", F.when(F.col("year") <= 2022, "P1_2021_2022")
                                 .when(F.col("year") >= 2024, "P2_2024_2025").otherwise("T_2023")))
    return df.select(
        "id", "case_number", "ts", "event_date", "year", "month", "year_month", "dow", "dow_name", "hour",
        "is_weekend", "is_night", "midnight_exact", "noon_exact", "default_time", "first_of_month", "period",
        "block", "iucr", "primary_type", "description", "location_description", "arrest", "domestic", "beat",
        "district", "ward", "community_area", "fbi_code", "x_coordinate", "y_coordinate", "latitude",
        "longitude", "has_coords", "updated_ts")


def main():
    if not RAW_CSV.exists():
        sys.exit(f"Missing {RAW_CSV}. Run: python src/download_data.py")
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    raw = spark.read.csv(str(RAW_CSV), header=True, schema=CRIME_SCHEMA, escape='"')
    clean = clean_crimes(raw)
    OUT.mkdir(parents=True, exist_ok=True)
    clean.write.mode("overwrite").parquet(str(OUT / "crimes_clean.parquet"))
    clean.write.mode("overwrite").partitionBy("year").parquet(str(OUT / "crimes_clean_by_year.parquet"))
    n_raw, n_clean = raw.count(), spark.read.parquet(str(OUT / "crimes_clean.parquet")).count()
    print(f"Raw rows: {n_raw:,} | clean rows: {n_clean:,} | written to {OUT}")
    spark.stop()


if __name__ == "__main__":
    main()
