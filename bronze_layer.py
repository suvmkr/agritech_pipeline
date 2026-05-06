"""
Bronze Layer - Raw Data Ingestion
Reads raw CSV sensor data and writes it as Parquet (append mode).
Handles schema evolution via mergeSchema.
"""
import glob

from pyspark.sql import SparkSession
from pyspark.sql.functions import col
import os

def get_spark():
    return SparkSession.builder \
        .appName("AgriTech-Bronze") \
        .config("spark.sql.parquet.mergeSchema", "true") \
        .getOrCreate()

def ingest_to_bronze(input_path: str, bronze_path: str, last_processed: str = None):
    """
    Reads CSV files from input_path and appends to bronze Parquet store.
    Supports incremental ingestion via last_processed timestamp.
    """
    spark = get_spark()

    try:
        # Read all CSV files with schema inference
        sensor_files = glob.glob(os.path.join(input_path, "sensor_*.csv"))
        df = spark.read.csv(sensor_files, header=True, inferSchema=True)
        print(f"[Bronze] Raw records read: {df.count()}")
        df.printSchema()

        # Incremental ingestion: filter rows newer than last_processed
        if last_processed:
            df = df.filter(col("timestamp") > last_processed)
            print(f"[Bronze] Records after watermark filter ({last_processed}): {df.count()}")

        # Write to Bronze (append mode preserves history)
        df.write.mode("append").parquet(bronze_path)
        print(f"[Bronze] Data written to: {bronze_path}")

    except Exception as e:
        print(f"[Bronze] ERROR during ingestion: {e}")
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    BASE_DIR = os.path.dirname(os.path.abspath(__file__))
    ingest_to_bronze(
        input_path=os.path.join(BASE_DIR, "data/"),
        bronze_path=os.path.join(BASE_DIR, "bronze/"),
        last_processed="2024-01-01"   # Change to None for full load
    )
