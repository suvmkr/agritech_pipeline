"""
DAG Orchestration with Prefect
Chains Bronze → Silver → Gold as Prefect tasks/flows.
Run locally: python pipeline_dag.py
Deploy to Prefect Cloud/Server: prefect deploy
"""

from prefect import flow, task
from prefect.logging import get_run_logger
import subprocess
import sys
import os

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

# ─────────────────────────────────────────────
# Helper to run a Python module as a subprocess
# (avoids SparkSession conflicts in one process)
# ─────────────────────────────────────────────
def run_script(script_name: str):
    result = subprocess.run(
        [sys.executable, os.path.join(BASE_DIR, script_name)],
        capture_output=True,
        text=True
    )
    if result.returncode != 0:
        raise RuntimeError(f"{script_name} failed:\n{result.stderr}")
    return result.stdout


# ─────────────────────────────────────────────
# Prefect Tasks
# ─────────────────────────────────────────────

@task(name="Bronze-Ingestion", retries=2, retry_delay_seconds=10)
def bronze_task():
    logger = get_run_logger()
    logger.info("▶ Starting Bronze ingestion...")
    out = run_script("bronze_layer.py")
    logger.info(out)
    logger.info("✅ Bronze layer complete.")

@task(name="Silver-Cleaning", retries=2, retry_delay_seconds=10)
def silver_task():
    logger = get_run_logger()
    logger.info("▶ Starting Silver cleaning...")
    out = run_script("silver_layer.py")
    logger.info(out)
    logger.info("✅ Silver layer complete.")

@task(name="Gold-Transformation", retries=2, retry_delay_seconds=10)
def gold_task():
    logger = get_run_logger()
    logger.info("▶ Starting Gold transformation...")
    out = run_script("gold_layer.py")
    logger.info(out)
    logger.info("✅ Gold layer complete.")


# ─────────────────────────────────────────────
# Prefect Flow (the DAG)
# ─────────────────────────────────────────────

@flow(name="AgriTech-Pipeline", log_prints=True)
def agritech_pipeline():
    """
    End-to-end smart agriculture pipeline:
    IoT Sensors → Bronze → Silver → Gold
    """
    bronze_task()
    silver_task()
    gold_task()
    print("🌾 AgriTech pipeline completed successfully!")


if __name__ == "__main__":
    agritech_pipeline()
