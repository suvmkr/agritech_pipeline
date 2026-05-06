"""
Silver Layer - Data Cleaning, Validation & Schema Evolution
Reads from Bronze Parquet (mergeSchema handles new columns like humidity).
Fills nulls, removes invalid rows, deduplicates (CDC logic).
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col
import os

def get_spark():
    return SparkSession.builder \
        .appName("AgriTech-Silver") \
        .config("spark.sql.parquet.mergeSchema", "true") \
        .getOrCreate()

def clean_to_silver(bronze_path: str, silver_path: str):
    """
    Reads Bronze Parquet with schema merging enabled.
    Cleans, deduplicates, and writes to Silver partitioned by field_id.
    """
    spark = get_spark()

    try:
        # mergeSchema=true handles Day2 adding 'humidity' column
        df = spark.read.option("mergeSchema", "true").parquet(bronze_path)
        print(f"[Silver] Records from Bronze: {df.count()}")
        df.printSchema()

        # --- Null filling (schema evolution: humidity may be null for Day1 rows) ---
        df_clean = df.fillna({
            "moisture": 0,
            "temperature": 0,
            "humidity": -1       # -1 signals "not available" for old sensors
        })

        # --- Validation: drop rows with clearly bad data ---
        df_clean = df_clean.filter(
            (col("temperature") >= -50) & (col("temperature") <= 60) &
            (col("moisture") >= 0)      & (col("moisture") <= 100)
        )
        print(f"[Silver] Records after validation: {df_clean.count()}")

        # --- CDC Deduplication (keep latest record per sensor+timestamp) ---
        df_clean = df_clean.dropDuplicates(["sensor_id", "timestamp"])
        print(f"[Silver] Records after dedup: {df_clean.count()}")

        # --- Partitioned write for efficient downstream reads ---
        df_clean.write \
            .mode("overwrite") \
            .partitionBy("field_id") \
            .parquet(silver_path)
        print(f"[Silver] Clean data written to: {silver_path}")

    except Exception as e:
        print(f"[Silver] ERROR during cleaning: {e}")
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    BASE_DIR = os.path.dirname(os.path.abspath(__file__))
    clean_to_silver(
        bronze_path=os.path.join(BASE_DIR, "bronze/"),
        silver_path=os.path.join(BASE_DIR, "silver/")
    )
