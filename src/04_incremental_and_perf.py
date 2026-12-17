import json
import time
from datetime import timedelta
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from config import INCREMENTAL_PATH, OUTPUTS_DIR, PARQUET_SNAPPY, PARQUET_UNPART, SILVER_PATH, posix
from spark_session import get_spark


def run_timed(label: str, df, show_plan: bool = False):
    if show_plan:
        print(f"\n--- explain('formatted'): {label} ---")
        df.explain("formatted")
    t0 = time.perf_counter()
    res = df.collect()
    dt = round(time.perf_counter() - t0, 4)
    print(f"[{label}] {dt:.3f}s ({len(res)} rows)")
    return dt


def upsert_batch(spark, path: str, batch_df):
    target = DeltaTable.forPath(spark, path)
    (
        target.alias("t")
        .merge(batch_df.alias("s"), "t.inspection_id = s.inspection_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def main():
    OUTPUTS_DIR.mkdir(parents=True, exist_ok=True)
    spark = get_spark("Step4_Incremental_and_Perf")
    silver = spark.read.format("delta").load(posix(SILVER_PATH))

    # ---------------------------------------------------------
    # 1. SPLIT INTO 3 DATE-BASED BATCHES (no subqueries needed)
    # ---------------------------------------------------------
    min_max = silver.agg(
        F.min("inspection_date").alias("min_d"),
        F.max("inspection_date").alias("max_d"),
    ).collect()[0]
    min_d, max_d = min_max["min_d"], min_max["max_d"]

    cuts = silver.select(
        F.expr(f"CAST(percentile_approx(datediff(inspection_date, DATE '{min_d}'), 0.33) AS INT)").alias("d1"),
        F.expr(f"CAST(percentile_approx(datediff(inspection_date, DATE '{min_d}'), 0.66) AS INT)").alias("d2"),
    ).collect()[0]
    cut1 = min_d + timedelta(days=int(cuts["d1"]))
    cut2 = min_d + timedelta(days=int(cuts["d2"]))

    b1 = silver.filter(F.col("inspection_date") <= F.lit(cut1))
    b2 = silver.filter((F.col("inspection_date") > F.lit(cut1)) & (F.col("inspection_date") <= F.lit(cut2)))
    b3 = silver.filter(F.col("inspection_date") > F.lit(cut2))

    b1_cnt, b2_cnt, b3_cnt = b1.count(), b2.count(), b3.count()
    print("=== Incremental Loading (3 Date-Based Batches) ===")
    print(f"Batch 1 [{min_d} .. {cut1}]: {b1_cnt} rows")
    print(f"Batch 2 ({cut1} .. {cut2}]: {b2_cnt} rows")
    print(f"Batch 3 ({cut2} .. {max_d}]: {b3_cnt} rows")

    inc_path = posix(INCREMENTAL_PATH)
    # Initial load: Batch 1
    (
        b1.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("inspection_year")
        .save(inc_path)
    )
    c1 = spark.read.format("delta").load(inc_path).count()
    print(f"After Batch 1 (initial overwrite):   {c1} rows")

    # Incremental load: Batch 2
    upsert_batch(spark, inc_path, b2)
    c2 = spark.read.format("delta").load(inc_path).count()
    print(f"After Batch 2 (incremental MERGE):   {c2} rows")

    # Incremental load: Batch 3
    upsert_batch(spark, inc_path, b3)
    c3 = spark.read.format("delta").load(inc_path).count()
    print(f"After Batch 3 (incremental MERGE):   {c3} rows")

    # 2. IDEMPOTENCY TEST: Rerun Batch 2
    upsert_batch(spark, inc_path, b2)
    inc_final = spark.read.format("delta").load(inc_path)
    c_rerun = inc_final.count()
    distinct_ids = inc_final.select("inspection_id").distinct().count()
    assert c_rerun == c3 == distinct_ids, (
        f"Duplicate detected! rerun={c_rerun}, prev={c3}, distinct={distinct_ids}"
    )
    print(f"Idempotency PASSED (Batch 2 rerun):  rows={c_rerun}, distinct_ids={distinct_ids}")

    print("\n=== Incremental Table History ===")
    (
        DeltaTable.forPath(spark, inc_path)
        .history()
        .select("version", "timestamp", "operation", "operationMetrics")
        .show(truncate=False)
    )

    # ---------------------------------------------------------
    # 3. OPTIMIZATION A: PARTITION PRUNING
    # ---------------------------------------------------------
    target_year = max_d.year - 1
    unpart_df = spark.read.parquet(posix(PARQUET_UNPART))
    part_df = spark.read.parquet(posix(PARQUET_SNAPPY))
    _ = unpart_df.limit(1).collect()
    _ = part_df.limit(1).collect()

    print(f"\n=== Optimization A: Partition Pruning (inspection_year = {target_year}) ===")
    t_unpart = run_timed(
        "BEFORE - Unpartitioned Parquet",
        unpart_df.filter(F.col("inspection_year") == target_year).groupBy("risk").count(),
        show_plan=True,
    )
    t_part = run_timed(
        "AFTER - Partitioned Parquet",
        part_df.filter(F.col("inspection_year") == target_year).groupBy("risk").count(),
        show_plan=True,
    )
    print(f"Partition Pruning timing: {t_unpart:.3f}s -> {t_part:.3f}s")

    # ---------------------------------------------------------
    # 4. OPTIMIZATION B: SORT-MERGE JOIN vs BROADCAST HASH JOIN
    # ---------------------------------------------------------
    risk_dim = spark.createDataFrame([
        ("Risk 1 (High)", 1, "Frequent"),
        ("Risk 2 (Medium)", 2, "Moderate"),
        ("Risk 3 (Low)", 3, "Periodic"),
        ("All", 0, "Special"),
        ("Unknown", -1, "Unclassified"),
    ], ["risk", "priority_rank", "cadence_label"])

    print("\n=== Optimization B: SortMergeJoin vs BroadcastHashJoin ===")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    smj_q = (
        silver.join(risk_dim, on="risk", how="left")
        .groupBy("cadence_label", "results")
        .count()
    )
    t_smj = run_timed("BEFORE - SortMergeJoin", smj_q, show_plan=True)

    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10485760")
    bhj_q = (
        silver.join(F.broadcast(risk_dim), on="risk", how="left")
        .groupBy("cadence_label", "results")
        .count()
    )
    t_bhj = run_timed("AFTER - BroadcastHashJoin", bhj_q, show_plan=True)
    print(f"Broadcast Join timing: {t_smj:.3f}s -> {t_bhj:.3f}s")

    # ---------------------------------------------------------
    # 5. OPTIMIZATION C: CACHING REPEATED AGGREGATIONS
    # ---------------------------------------------------------
    print("\n=== Optimization C: Caching (3 repeated aggregations) ===")
    base = part_df.select("inspection_year", "risk", "facility_type", "results", "zip")

    t0 = time.perf_counter()
    _ = base.groupBy("risk").count().collect()
    _ = base.groupBy("facility_type").count().collect()
    _ = base.groupBy("zip", "results").count().collect()
    t_uncached = round(time.perf_counter() - t0, 4)
    print(f"[BEFORE - Uncached 3 queries] {t_uncached:.3f}s")

    cached = base.cache()
    _ = cached.count()  # Materialize cache before timing
    print("\n--- explain('formatted'): Cached Plan (look for InMemoryTableScan) ---")
    cached.groupBy("risk").count().explain("formatted")

    t0 = time.perf_counter()
    _ = cached.groupBy("risk").count().collect()
    _ = cached.groupBy("facility_type").count().collect()
    _ = cached.groupBy("zip", "results").count().collect()
    t_cached = round(time.perf_counter() - t0, 4)
    cached.unpersist()
    print(f"[AFTER - Cached 3 queries] {t_cached:.3f}s")

    summary = {
        "batches": {
            "batch1": {"start": str(min_d), "end": str(cut1), "rows": b1_cnt},
            "batch2": {"after": str(cut1), "end": str(cut2), "rows": b2_cnt},
            "batch3": {"after": str(cut2), "end": str(max_d), "rows": b3_cnt},
        },
        "counts": {
            "after_batch1": c1,
            "after_batch2": c2,
            "after_batch3": c3,
            "after_batch2_rerun": c_rerun,
            "distinct_ids_final": distinct_ids,
        },
        "optimizations": {
            "partition_pruning": {"target_year": int(target_year), "before_s": t_unpart, "after_s": t_part},
            "broadcast_join": {"before_smj_s": t_smj, "after_bhj_s": t_bhj},
            "caching_3_queries": {"before_uncached_s": t_uncached, "after_cached_s": t_cached},
        },
    }
    out_file = OUTPUTS_DIR / "step4_benchmarks.json"
    out_file.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(f"\nSaved Step 4 summary to {out_file}")
    print("Step 4 completed successfully.")
    spark.stop()


if __name__ == "__main__":
    main()
