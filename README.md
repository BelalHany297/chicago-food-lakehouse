# Chicago Food Inspections: Spark Lakehouse Pipeline

End-to-end Apache Spark + Delta Lake pipeline built on the City of Chicago Food Inspections dataset (`4ijn-s7e5`).

Pipeline architecture:
`CSV (Raw) -> Parquet (Partitioned & Compressed) -> Bronze Delta -> Silver Delta -> Gold Delta`

## Environment

- **OS:** Windows
- **Python:** 3.11 (virtual environment in `.venv`)
- **Java:** 1.8.0_441
- **PySpark:** 3.5.3
- **Delta Lake:** `delta-spark` 3.2.0
- **Hadoop Windows helper:** `winutils.exe` and `hadoop.dll` placed in `C:\hadoop\bin` (set via `HADOOP_HOME` inside `src/spark_session.py`)

## Project Structure

```text
chicago-food-lakehouse/
|-- .gitignore
|-- requirements.txt
|-- README.md
|-- REPORT.md
|-- src/
|   |-- __init__.py
|   |-- config.py
|   |-- spark_session.py
|   |-- 01_csv_to_parquet.py
|   |-- 02_lakehouse_pipeline.py
|   |-- 03_analysis_kpis.py
|   `-- 04_incremental_and_perf.py
|-- outputs/
|   |-- step1_benchmarks.json
|   |-- step4_benchmarks.json
|   |-- step1_log.txt ... step4_log.txt
|   `-- charts/*.png
`-- screenshots/
    `-- 01_dataset_download.png ... 07_optimization_plans.png
```

Raw CSV, generated Parquet files, and Delta tables live inside `data/` and are excluded via `.gitignore`.

## Setup & Run Instructions

1. **Create and activate a Python 3.11 virtual environment**
```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

2. **Download the dataset** (not included in Git)
```powershell
New-Item -ItemType Directory -Force -Path "data\raw"
curl.exe -L -o "data\raw\food_inspections.csv" "https://data.cityofchicago.org/api/v3/views/4ijn-s7e5/export.csv?accessType=DOWNLOAD"
```
   (Original page: https://data.cityofchicago.org/Health-Human-Services/Food-Inspections/4ijn-s7e5)

3. **Run the pipeline scripts in order**
```powershell
python -u src\01_csv_to_parquet.py | Tee-Object -FilePath outputs\step1_log.txt
python -u src\02_lakehouse_pipeline.py | Tee-Object -FilePath outputs\step2_log.txt
python -u src\03_analysis_kpis.py | Tee-Object -FilePath outputs\step3_log.txt
python -u src\04_incremental_and_perf.py | Tee-Object -FilePath outputs\step4_log.txt
```

Each script prints logs to the console and saves results/charts under `outputs/` and tables under `data/`.
