"""
Gold Layer - Business Logic, Anomaly Detection & Aggregation
Joins Silver data with field metadata (broadcast join for small table).
Flags anomalies: High Temp (>35°C) and Low Moisture (<40%).
Aggregates per field for dashboard consumption.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import when, avg, max, min, col, broadcast, count
import os

def get_spark():
    return SparkSession.builder \
        .appName("AgriTech-Gold") \
        .config("spark.sql.parquet.mergeSchema", "true") \
        .getOrCreate()

def transform_to_gold(silver_path: str, metadata_path: str, gold_path: str):
    """
    Reads Silver data, enriches with field metadata, detects anomalies,
    and writes aggregated Gold layer.
    """
    spark = get_spark()

    try:
        # --- Read Silver data ---
        df_silver = spark.read.option("mergeSchema", "true").parquet(silver_path)
        print(f"[Gold] Records from Silver: {df_silver.count()}")

        # --- Load small metadata table ---
        field_df = spark.read.csv(metadata_path, header=True, inferSchema=True)
        print(f"[Gold] Field metadata records: {field_df.count()}")

        # --- Broadcast join: field_df is small, avoids shuffle ---
        df_enriched = df_silver.join(broadcast(field_df), on="field_id", how="left")

        # --- Anomaly Detection ---
        df_gold = df_enriched.withColumn(
            "alert",
            when(col("temperature") > 35, "High Temp")
            .when(col("moisture") < 40, "Low Moisture")
            .otherwise("Normal")
        )

        # --- Show sample with alerts ---
        print("[Gold] Sample anomaly detections:")
        df_gold.select("sensor_id", "field_id", "field_name", "crop_type",
                        "temperature", "moisture", "humidity", "alert", "timestamp") \
               .show(truncate=False)

        # --- Aggregation per field (for dashboard/reports) ---
        df_agg = df_gold.groupBy("field_id", "field_name", "crop_type").agg(
            avg("temperature").alias("avg_temperature"),
            max("temperature").alias("max_temperature"),
            min("temperature").alias("min_temperature"),
            avg("moisture").alias("avg_moisture"),
            min("moisture").alias("min_moisture"),
            count(when(col("alert") == "High Temp", True)).alias("high_temp_alerts"),
            count(when(col("alert") == "Low Moisture", True)).alias("low_moisture_alerts"),
            count("*").alias("total_readings")
        )

        print("[Gold] Aggregated field insights:")
        df_agg.show(truncate=False)

        # --- Write Gold layer ---
        df_gold.write.mode("overwrite").partitionBy("field_id").parquet(
            os.path.join(gold_path, "sensor_alerts/")
        )
        df_agg.write.mode("overwrite").parquet(
            os.path.join(gold_path, "field_aggregates/")
        )
        print(f"[Gold] Outputs written to: {gold_path}")

    except Exception as e:
        print(f"[Gold] ERROR during transformation: {e}")
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    BASE_DIR = os.path.dirname(os.path.abspath(__file__))
    transform_to_gold(
        silver_path=os.path.join(BASE_DIR, "silver/"),
        metadata_path=os.path.join(BASE_DIR, "data/field_metadata.csv"),
        gold_path=os.path.join(BASE_DIR, "gold/")
    )
