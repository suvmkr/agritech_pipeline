# 🌾 AgriTech AI-Powered Data Pipeline

An end-to-end smart agriculture data pipeline using **PySpark**, **Prefect**, and **GitHub Actions**.

---

## 📁 Project Structure

```
agritech_pipeline/
├── data/
│   ├── sensor_day1.csv          # Day 1 sensor data
│   ├── sensor_day2.csv          # Day 2 data with new 'humidity' column
│   └── field_metadata.csv       # Field info for broadcast join
├── bronze/                      # Raw Parquet (auto-created)
├── silver/                      # Cleaned Parquet (auto-created)
├── gold/                        # Business logic Parquet (auto-created)
├── bronze_layer.py              # Step 1: Raw ingestion
├── silver_layer.py              # Step 2: Cleaning + schema evolution
├── gold_layer.py                # Step 3: Anomaly detection + aggregation
├── pipeline_dag.py              # Prefect DAG orchestration
├── tests/
│   └── test_pipeline.py         # Pytest test suite
├── .github/workflows/
│   └── ci.yml                   # GitHub Actions CI/CD
├── requirements.txt
└── README.md
```

---

## ⚙️ Prerequisites

| Tool | Version | Install |
|------|---------|---------|
| Python | 3.9–3.11 | [python.org](https://python.org) |
| Java JDK | 11 or 17 | `brew install openjdk@11` or [adoptium.net](https://adoptium.net) |
| pip | latest | bundled with Python |

> ⚠️ **PySpark requires Java.** Make sure `java -version` works in your terminal before installing.

---

## 🚀 Setup (VS Code)

### 1. Clone / open in VS Code
```bash
cd agritech_pipeline
code .
```

### 2. Create virtual environment
```bash
python -m venv venv
# Activate:
source venv/bin/activate        # Mac/Linux
venv\Scripts\activate           # Windows
```

### 3. Install dependencies
```bash
pip install -r requirements.txt
```

### 4. Set JAVA_HOME (if PySpark can't find Java)
```bash
# Mac (example)
export JAVA_HOME=$(/usr/libexec/java_home -v 11)

# Windows (example, adjust path)
set JAVA_HOME=C:\Program Files\Java\jdk-11
```

---

## ▶️ Running the Pipeline

### Option A — Run each layer individually
```bash
python bronze_layer.py     # Ingest CSVs → bronze/
python silver_layer.py     # Clean data → silver/
python gold_layer.py       # Alerts + aggregates → gold/
```

### Option B — Run full pipeline via Prefect DAG
```bash
python pipeline_dag.py
```

You will see:
```
▶ Starting Bronze ingestion...
✅ Bronze layer complete.
▶ Starting Silver cleaning...
✅ Silver layer complete.
▶ Starting Gold transformation...
✅ Gold layer complete.
🌾 AgriTech pipeline completed successfully!
```

---

## 🧪 Running Tests

```bash
pytest tests/ -v
```

Expected output:
```
PASSED tests/test_pipeline.py::TestBronzeLayer::test_csv_files_exist
PASSED tests/test_pipeline.py::TestBronzeLayer::test_sensor_day1_schema
PASSED tests/test_pipeline.py::TestBronzeLayer::test_sensor_day2_has_humidity
PASSED tests/test_pipeline.py::TestSilverLayer::test_fillna_works
PASSED tests/test_pipeline.py::TestSilverLayer::test_deduplication
...
```

---

## 🔁 GitHub Actions CI/CD

Push your code to GitHub and CI runs automatically:

```bash
git init
git add .
git commit -m "Initial AgriTech pipeline"
git remote add origin https://github.com/YOUR_USERNAME/agritech-pipeline.git
git push -u origin main
```

The workflow (`.github/workflows/ci.yml`) will:
1. Set up Python 3.10 + Java 11
2. Install dependencies
3. Run `flake8` linting
4. Run `pytest` with coverage report

---

## 🔄 Pipeline Architecture

```
IoT Sensors (CSV)
      │
      ▼
[Bronze Layer]  ← Raw ingestion, append-only, incremental watermark
      │
      ▼
[Silver Layer]  ← fillna, validation, deduplication, partitioned by field_id
      │
      ▼
[Gold Layer]    ← Broadcast join + anomaly detection + field aggregates
      │
      ▼
Business Output (Parquet ready for dashboards)
```

### Anomaly Rules
| Alert | Condition |
|-------|-----------|
| High Temp | temperature > 35°C |
| Low Moisture | moisture < 40% |
| Normal | everything else |

---

## 📦 Key Concepts Used

| Concept | Where |
|---------|-------|
| Incremental ingestion (watermark) | `bronze_layer.py` |
| Schema evolution (`mergeSchema`) | `silver_layer.py`, `gold_layer.py` |
| CDC deduplication | `silver_layer.py` |
| Broadcast join optimization | `gold_layer.py` |
| Partition pruning | `silver_layer.py`, `gold_layer.py` |
| Prefect DAG orchestration | `pipeline_dag.py` |
| GitHub Actions CI/CD | `.github/workflows/ci.yml` |
| pytest unit tests | `tests/test_pipeline.py` |
