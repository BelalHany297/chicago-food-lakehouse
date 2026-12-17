import json
import time
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from config import (
    MIN_YEAR_SUBSET, OUTPUTS_DIR, PARQUET_GZIP, PARQUET_SNAPPY,
    PARQUET_UNPART, PARQUET_ZSTD, RAW_CSV, dir_size_mb, posix
)
from spark_session import get_spark

RAW_SCHEMA = StructType([
    StructField("Inspection ID", IntegerType(), True),
    StructField("DBA Name", StringType(), True),
    StructField("AKA Name", StringType(), True),
    StructField("License #", StringType(), True),
    StructField("Facility Type", StringType(), True),
    StructField("Risk", StringType(), True),
    StructField("Address", StringType(), True),
    StructField("City", StringType(), True),
    StructField("State", StringType(), True),
    StructField("Zip", StringType(), True),
    StructField("Inspection Date", StringType(), True),
    StructField("Inspection Type", StringType(), True),
    StructField("Results", StringType(), True),
    StructField("Violations", StringType(), True),
    StructField("Latitude", DoubleType(), True),
    StructField("Longitude", DoubleType(), True),
    StructField("Location", StringType(), True),
])

RENAME_MAP = {
    "Inspection ID": "inspection_id",
    "DBA Name": "dba_name",
    "AKA Name": "aka_name",
    "License #": "license_number",
    "Facility Type": "facility_type",
    "Risk": "risk",
    "Address": "address",
    "City": "city",
    "State": "state",
    "Zip": "zip",
    "Inspection Date": "inspection_date_raw",
    "Inspection Type": "inspection_type",
    "Results": "results",
    "Violations": "violations",
    "Latitude": "latitude",
    "Longitude": "longitude",
    "Location": "location",
}


def timed_query(label: str, df, show_plan: bool = False, show_top: int = 0):
    if show_plan:
        print(f"\n--- Execution Plan: {label} ---")
        df.explain("formatted")
    start = time.perf_counter()
    rows = df.collect()
    elapsed = time.perf_counter() - start
    print(f"[{label}] {elapsed:.3f}s | {len(rows)} rows")
    if show_top > 0 and rows:
        print(f"  Sample top {min(show_top, len(rows))} rows:")
        for r in rows[:show_top]:
            print(f"    {r.asDict()}")
    return round(elapsed, 4), rows


def main():
    OUTPUTS_DIR.mkdir(parents=True, exist_ok=True)
    spark = get_spark("Step1_CSV_to_Parquet")

    # 1. Load CSV with explicit schema
    csv_raw = (
        spark.read
        .option("header", "true")
        .option("escape", '"')
        .option("multiLine", "true")
        .schema(RAW_SCHEMA)
        .csv(posix(RAW_CSV))
    )

    csv_df = csv_raw
    for old, new in RENAME_MAP.items():
        csv_df = csv_df.withColumnRenamed(old, new)

    csv_df = (
        csv_df
        .withColumn("inspection_date", F.to_date(F.trim("inspection_date_raw"), "MM/dd/yyyy"))
        .withColumn("inspection_year", F.year("inspection_date"))
    )

    if MIN_YEAR_SUBSET is not None:
        csv_df = csv_df.filter(F.col("inspection_year") >= MIN_YEAR_SUBSET)

    print("=== Explicit Schema (with parsed date columns) ===")
    csv_df.printSchema()

    date_stats = csv_df.agg(
        F.count("*").alias("total_rows"),
        F.min("inspection_date").alias("min_date"),
        F.max("inspection_date").alias("max_date"),
        F.sum(F.when(F.col("inspection_date").isNull(), 1).otherwise(0)).alias("null_dates"),
    ).collect()[0]
    print(
        f"Dataset stats: total_rows={date_stats['total_rows']}, "
        f"range={date_stats['min_date']} to {date_stats['max_date']}, "
        f"null_dates={date_stats['null_dates']}"
    )

    # 2. Write Parquet variants (unpartitioned + 3 compression codecs)
    print("\nWriting Parquet variants (this may take 1-2 minutes)...")
    t0 = time.perf_counter()
    csv_df.write.mode("overwrite").option("compression", "snappy").parquet(posix(PARQUET_UNPART))
    unpart_write_s = round(time.perf_counter() - t0, 2)
    unpart_size_mb = dir_size_mb(PARQUET_UNPART)

    codec_results = []
    for codec, target_path in [
        ("snappy", PARQUET_SNAPPY),
        ("gzip", PARQUET_GZIP),
        ("zstd", PARQUET_ZSTD),
    ]:
        t0 = time.perf_counter()
        (
            csv_df.write
            .mode("overwrite")
            .option("compression", codec)
            .partitionBy("inspection_year")
            .parquet(posix(target_path))
        )
        write_s = round(time.perf_counter() - t0, 2)
        size_mb = dir_size_mb(target_path)
        codec_results.append({"codec": codec, "size_mb": size_mb, "write_time_s": write_s})

    csv_size_mb = dir_size_mb(RAW_CSV)
    print("\n=== Storage Comparison ===")
    print(f"Raw CSV:                         {csv_size_mb:.2f} MB")
    print(f"Parquet (unpartitioned, snappy): {unpart_size_mb:.2f} MB | write: {unpart_write_s}s")
    for r in codec_results:
        ratio = round(csv_size_mb / r["size_mb"], 2) if r["size_mb"] else 0
        savings = round((1 - r["size_mb"] / csv_size_mb) * 100, 1) if csv_size_mb else 0
        print(
            f"Parquet (partitioned, {r['codec']:<6}):   {r['size_mb']:.2f} MB | "
            f"{ratio}x smaller ({savings}% saved) | write: {r['write_time_s']}s"
        )

    # 3. Three equivalent analytical queries on CSV vs Parquet (snappy, partitioned)
    pq_df = spark.read.parquet(posix(PARQUET_SNAPPY))
    target_year = date_stats["max_date"].year - 1

    def q1_outcomes_by_year_risk(df):
        return (
            df.groupBy("inspection_year", "risk", "results")
            .count()
            .orderBy("inspection_year", "risk", "results")
        )

    def q2_single_year_facility_fails(df):
        return (
            df.filter((F.col("inspection_year") == target_year) & (F.col("results") == "Fail"))
            .groupBy("facility_type")
            .count()
            .orderBy(F.desc("count"))
            .limit(15)
        )

    def q3_zip_pass_fail(df):
        return (
            df.filter(F.col("zip").isNotNull())
            .groupBy("zip")
            .agg(
                F.count("*").alias("total"),
                F.sum(F.when(F.col("results") == "Fail", 1).otherwise(0)).alias("fails"),
            )
            .filter(F.col("total") >= 100)
            .withColumn("fail_rate_pct", F.round(F.col("fails") * 100.0 / F.col("total"), 2))
            .orderBy(F.desc("fail_rate_pct"))
            .limit(15)
        )

    print(f"\n=== Query Benchmark (CSV vs Partitioned Parquet Snappy | target_year={target_year}) ===")
    _ = pq_df.limit(5).collect()

    timings = {}
    for name, fn in [
        ("Q1_OutcomesByYearRisk", q1_outcomes_by_year_risk),
        ("Q2_SingleYearFacilityFails", q2_single_year_facility_fails),
        ("Q3_ZipFailRate", q3_zip_pass_fail),
    ]:
        show_plan = name == "Q2_SingleYearFacilityFails"
        t_csv, _ = timed_query(f"CSV - {name}", fn(csv_df), show_plan=show_plan)
        t_pq, _ = timed_query(
            f"Parquet - {name}",
            fn(pq_df),
            show_plan=show_plan,
            show_top=(5 if show_plan or name == "Q3_ZipFailRate" else 0),
        )
        speedup = round(t_csv / t_pq, 2) if t_pq else 0
        print(f"  => Speedup: {speedup}x")
        timings[name] = {"csv_s": t_csv, "parquet_s": t_pq, "speedup_x": speedup}

    summary = {
        "rows": int(date_stats["total_rows"]),
        "min_date": str(date_stats["min_date"]),
        "max_date": str(date_stats["max_date"]),
        "null_dates": int(date_stats["null_dates"]),
        "target_year": int(target_year),
        "csv_size_mb": csv_size_mb,
        "unpartitioned_snappy_mb": unpart_size_mb,
        "unpartitioned_write_s": unpart_write_s,
        "codecs": codec_results,
        "timings": timings,
    }
    out_file = OUTPUTS_DIR / "step1_benchmarks.json"
    out_file.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(f"\nSaved benchmark summary to {out_file}")
    spark.stop()


if __name__ == "__main__":
    main()
