from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
RAW_CSV = BASE_DIR / "data" / "raw" / "food_inspections.csv"

PARQUET_DIR = BASE_DIR / "data" / "parquet"
PARQUET_UNPART = PARQUET_DIR / "unpartitioned"
PARQUET_SNAPPY = PARQUET_DIR / "partitioned_snappy"
PARQUET_GZIP = PARQUET_DIR / "partitioned_gzip"
PARQUET_ZSTD = PARQUET_DIR / "partitioned_zstd"

DELTA_DIR = BASE_DIR / "data" / "delta"
BRONZE_PATH = DELTA_DIR / "bronze_inspections"
SILVER_PATH = DELTA_DIR / "silver_inspections"
SILVER_VIOLATIONS_PATH = DELTA_DIR / "silver_violations"
QUARANTINE_PATH = DELTA_DIR / "silver_quarantine"
DQ_RESULTS_PATH = DELTA_DIR / "dq_validation_results"
OPS_DEMO_PATH = DELTA_DIR / "silver_ops_demo"
INCREMENTAL_PATH = DELTA_DIR / "incremental_inspections"

GOLD_DIR = DELTA_DIR / "gold"
OUTPUTS_DIR = BASE_DIR / "outputs"
CHARTS_DIR = OUTPUTS_DIR / "charts"

# Set to None for the full dataset, or a year like 2020 if RAM is tight
MIN_YEAR_SUBSET = None


def posix(path: Path) -> str:
    return path.resolve().as_posix()


def dir_size_mb(path: Path) -> float:
    if not path.exists():
        return 0.0
    if path.is_file():
        return round(path.stat().st_size / (1024 * 1024), 2)
    total = sum(
        f.stat().st_size
        for f in path.rglob("*")
        if f.is_file() and not f.name.endswith(".crc")
    )
    return round(total / (1024 * 1024), 2)
