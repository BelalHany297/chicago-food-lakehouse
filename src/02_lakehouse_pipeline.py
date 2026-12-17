from delta.tables import DeltaTable
from pyspark.sql import Window, functions as F

from config import (
    BRONZE_PATH, DQ_RESULTS_PATH, GOLD_DIR, OPS_DEMO_PATH,
    PARQUET_SNAPPY, QUARANTINE_PATH, SILVER_PATH, SILVER_VIOLATIONS_PATH, posix
)
from spark_session import get_spark


def main():
    spark = get_spark("Step2_Lakehouse_Delta")

    # ---------------------------------------------------------
    # 1. BRONZE DELTA (from Parquet + ingestion metadata)
    # ---------------------------------------------------------
    pq_df = spark.read.parquet(posix(PARQUET_SNAPPY))
    bronze_df = (
        pq_df
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_layer", F.lit("parquet_snappy"))
    )
    (
        bronze_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("inspection_year")
        .save(posix(BRONZE_PATH))
    )
    bronze_read = spark.read.format("delta").load(posix(BRONZE_PATH))
    bronze_count = bronze_read.count()
    print(f"=== Layer 1: Bronze Delta ===\nBronze row count: {bronze_count}")
    bronze_read.groupBy("results").count().orderBy(F.desc("count")).show(truncate=False)

    # ---------------------------------------------------------
    # 2. SILVER CLEANING, PARSING & DEDUPLICATION
    # ---------------------------------------------------------
    cleaned = (
        bronze_read
        .withColumn("dba_name", F.regexp_replace(F.upper(F.trim("dba_name")), r"\s+", " "))
        .withColumn("aka_name", F.regexp_replace(F.upper(F.trim("aka_name")), r"\s+", " "))
        .withColumn("facility_type", F.initcap(F.trim("facility_type")))
        .withColumn("risk", F.trim("risk"))
        .withColumn("address", F.regexp_replace(F.trim("address"), r"\s+", " "))
        .withColumn("city", F.upper(F.trim("city")))
        .withColumn("state", F.upper(F.trim("state")))
        .withColumn("zip", F.regexp_replace(F.trim("zip"), r"\.0$", ""))
        .withColumn("results_raw", F.trim("results"))
        .withColumn(
            "results",
            F.when(
                F.lower(F.col("results_raw")).isin("pass w/ conditions", "pass with conditions"),
                "Pass w/ Conditions",
            )
            .when(F.lower(F.col("results_raw")) == "pass", "Pass")
            .when(F.lower(F.col("results_raw")) == "fail", "Fail")
            .otherwise(F.col("results_raw")),
        )
        # Fill missing/blank categorical fields consistently
        .withColumn(
            "facility_type",
            F.coalesce(
                F.when(F.col("facility_type") == "", None).otherwise(F.col("facility_type")),
                F.lit("Unknown"),
            ),
        )
        .withColumn(
            "risk",
            F.coalesce(
                F.when(F.col("risk") == "", None).otherwise(F.col("risk")),
                F.lit("Unknown"),
            ),
        )
        .withColumn(
            "city",
            F.coalesce(
                F.when(F.col("city") == "", None).otherwise(F.col("city")),
                F.lit("UNKNOWN"),
            ),
        )
        # Parse pipe-separated Violations field
        .withColumn(
            "violation_items",
            F.when(
                F.col("violations").isNotNull() & (F.trim("violations") != ""),
                F.split(F.col("violations"), r"\s*\|\s*"),
            ).otherwise(F.array()),
        )
        .withColumn(
            "violation_codes",
            F.filter(
                F.transform("violation_items", lambda x: F.regexp_extract(x, r"^\s*(\d+)\.", 1)),
                lambda c: c != "",
            ),
        )
        .withColumn("violation_count", F.size("violation_codes"))
        .drop("results_raw", "inspection_date_raw")
    )

    # Deduplicate on inspection_id (keep latest ingested/dated row)
    w = Window.partitionBy("inspection_id").orderBy(
        F.col("_ingested_at").desc(), F.col("inspection_date").desc()
    )
    deduped = (
        cleaned
        .withColumn("_rn", F.row_number().over(w))
        .filter(F.col("inspection_id").isNull() | (F.col("_rn") == 1))
        .drop("_rn")
    )
    deduped_count = deduped.count()
    duplicates_removed = bronze_count - deduped_count

    # ---------------------------------------------------------
    # 3. DATA QUALITY CHECKS & QUARANTINE
    # ---------------------------------------------------------
    curr_year = F.year(F.current_date())
    dq_tagged = deduped.withColumn(
        "dq_errors",
        F.filter(
            F.array(
                F.when(F.col("inspection_id").isNull(), "MISSING_INSPECTION_ID"),
                F.when(F.col("inspection_date").isNull(), "INVALID_OR_NULL_DATE"),
                F.when(
                    F.col("inspection_year").isNotNull()
                    & ((F.col("inspection_year") < 2010) | (F.col("inspection_year") > curr_year)),
                    "OUT_OF_RANGE_YEAR",
                ),
                F.when(F.col("dba_name").isNull() | (F.col("dba_name") == ""), "MISSING_DBA_NAME"),
                F.when(F.col("results").isNull() | (F.col("results") == ""), "MISSING_RESULTS"),
                F.when(
                    F.col("latitude").isNotNull()
                    & ((F.col("latitude") < 41.0) | (F.col("latitude") > 42.5)),
                    "INVALID_LATITUDE",
                ),
                F.when(
                    F.col("longitude").isNotNull()
                    & ((F.col("longitude") < -88.5) | (F.col("longitude") > -87.0)),
                    "INVALID_LONGITUDE",
                ),
            ),
            lambda e: e.isNotNull(),
        ),
    )

    valid_silver = dq_tagged.filter(F.size("dq_errors") == 0).drop("dq_errors", "violation_items")
    quarantine_df = (
        dq_tagged.filter(F.size("dq_errors") > 0)
        .withColumn("dq_error_summary", F.concat_ws("; ", "dq_errors"))
        .drop("dq_errors", "violation_items")
    )

    (
        valid_silver.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("inspection_year")
        .save(posix(SILVER_PATH))
    )
    (
        quarantine_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(posix(QUARANTINE_PATH))
    )

    silver_tbl = spark.read.format("delta").load(posix(SILVER_PATH))
    quar_tbl = spark.read.format("delta").load(posix(QUARANTINE_PATH))
    silver_count = silver_tbl.count()
    quarantine_count = quar_tbl.count()

    # Exploded Silver Violations table for violation/failure analytics
    silver_violations = (
        dq_tagged.filter((F.size("dq_errors") == 0) & (F.size("violation_items") > 0))
        .select(
            "inspection_id", "inspection_date", "inspection_year",
            "risk", "facility_type", "results", "zip",
            F.explode("violation_items").alias("raw_violation"),
        )
        .withColumn("violation_code", F.regexp_extract("raw_violation", r"^\s*(\d+)\.", 1))
        .withColumn(
            "violation_title",
            F.trim(F.element_at(F.split(F.col("raw_violation"), r"\s*-\s*Comments:"), 1)),
        )
        .filter(F.col("violation_code") != "")
        .drop("raw_violation")
    )
    (
        silver_violations.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(posix(SILVER_VIOLATIONS_PATH))
    )

    viol_tbl = spark.read.format("delta").load(posix(SILVER_VIOLATIONS_PATH))
    viol_count = viol_tbl.count()

    dq_summary_rows = [
        ("bronze_total_rows", int(bronze_count), "INFO"),
        ("duplicates_removed", int(duplicates_removed), "INFO"),
        ("silver_valid_rows", int(silver_count), "PASS"),
        ("silver_quarantined_rows", int(quarantine_count), "REVIEW" if quarantine_count > 0 else "PASS"),
        ("silver_exploded_violations", int(viol_count), "INFO"),
    ]
    dq_df = (
        spark.createDataFrame(dq_summary_rows, ["check_name", "record_count", "status"])
        .withColumn("checked_at", F.current_timestamp())
    )
    (
        dq_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(posix(DQ_RESULTS_PATH))
    )

    print("\n=== Layer 2: Silver Schema ===")
    silver_tbl.printSchema()

    print("=== Parsed Violations Sample (silver_inspections) ===")
    (
        silver_tbl.filter(F.col("violation_count") > 0)
        .select("inspection_id", "dba_name", "results", "violation_count", "violation_codes")
        .show(5, truncate=False)
    )

    print("=== Exploded Violations Sample (silver_violations) ===")
    viol_tbl.select("inspection_id", "results", "violation_code", "violation_title").show(5, truncate=False)

    print("=== Data Quality Validation Results ===")
    dq_df.show(truncate=False)
    if quarantine_count > 0:
        print("Quarantined record reasons:")
        quar_tbl.groupBy("dq_error_summary").count().orderBy(F.desc("count")).show(10, truncate=False)
        print("Sample quarantined rows:")
        quar_tbl.select("inspection_id", "dba_name", "inspection_date", "results", "dq_error_summary").show(5, truncate=False)

    # ---------------------------------------------------------
    # 4. GOLD DELTA TABLES
    # ---------------------------------------------------------
    gold_yearly_outcomes = (
        silver_tbl.groupBy("inspection_year", "results")
        .agg(
            F.count("*").alias("inspection_count"),
            F.round(F.avg("violation_count"), 2).alias("avg_violations"),
        )
        .orderBy("inspection_year", "results")
    )
    gold_yearly_outcomes.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .save(posix(GOLD_DIR / "yearly_outcomes"))

    gold_risk_facility = (
        silver_tbl.filter(F.col("results").isin("Pass", "Fail", "Pass w/ Conditions"))
        .groupBy("risk", "facility_type")
        .agg(
            F.count("*").alias("total_inspections"),
            F.sum(F.when(F.col("results") == "Pass", 1).otherwise(0)).alias("passes"),
            F.sum(F.when(F.col("results") == "Fail", 1).otherwise(0)).alias("fails"),
            F.sum(F.when(F.col("results") == "Pass w/ Conditions", 1).otherwise(0)).alias("pass_conditions"),
        )
        .withColumn("fail_rate_pct", F.round(F.col("fails") * 100.0 / F.col("total_inspections"), 2))
    )
    gold_risk_facility.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .save(posix(GOLD_DIR / "risk_facility_summary"))

    gold_top_violations = (
        viol_tbl.groupBy("violation_code", "violation_title")
        .agg(
            F.count("*").alias("total_mentions"),
            F.sum(F.when(F.col("results") == "Fail", 1).otherwise(0)).alias("in_failed_inspections"),
        )
        .orderBy(F.desc("total_mentions"))
    )
    gold_top_violations.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .save(posix(GOLD_DIR / "top_violations"))

    print("=== Layer 3: Gold Delta Tables Created ===")
    for name in ["yearly_outcomes", "risk_facility_summary", "top_violations"]:
        gdf = spark.read.format("delta").load(posix(GOLD_DIR / name))
        print(f"Gold table `{name}`: {gdf.count()} rows")
        gdf.show(3, truncate=False)

    # ---------------------------------------------------------
    # 5. DELTA LAKE CONSTRAINT ON SILVER
    # ---------------------------------------------------------
    silver_sql_path = f"delta.`{posix(SILVER_PATH)}`"
    spark.sql(
        f"ALTER TABLE {silver_sql_path} "
        "ADD CONSTRAINT valid_inspection_year CHECK (inspection_year IS NOT NULL AND inspection_year >= 2010)"
    )
    print("\n=== Delta CHECK Constraint Proof ===")
    print("Added constraint `valid_inspection_year` CHECK (inspection_year IS NOT NULL AND inspection_year >= 2010)")

    bad_row = (
        silver_tbl.limit(1)
        .withColumn("inspection_id", F.lit(-999999))
        .withColumn("inspection_year", F.lit(1995))
    )
    try:
        bad_row.write.format("delta").mode("append").save(posix(SILVER_PATH))
        print("ERROR: Constraint did not block invalid row!")
    except Exception as exc:
        first_line = str(exc).splitlines()[0]
        print(f"Expected violation caught ({type(exc).__name__}): {first_line[:220]}")

    # ---------------------------------------------------------
    # 6. DELTA OPERATIONS DEMO (on cloned table so Silver/Gold stay clean)
    # ---------------------------------------------------------
    print("\n=== Delta Lake Operations Demo (silver_ops_demo) ===")
    demo_sample = silver_tbl.orderBy("inspection_id").limit(1000)
    demo_sample.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(posix(OPS_DEMO_PATH))
    print(f"[v0 - Initial overwrite] rows={spark.read.format('delta').load(posix(OPS_DEMO_PATH)).count()}")

    # v1: APPEND 2 synthetic rows
    r_template = demo_sample.limit(1)
    append_rows = (
        r_template.withColumn("inspection_id", F.lit(999999991))
                  .withColumn("dba_name", F.lit("DEMO APPEND CAFE"))
                  .withColumn("results", F.lit("Fail"))
        .unionByName(
            r_template.withColumn("inspection_id", F.lit(999999992))
                      .withColumn("dba_name", F.lit("DEMO APPEND BAKERY"))
                      .withColumn("results", F.lit("Pass"))
        )
    )
    append_rows.write.format("delta").mode("append").save(posix(OPS_DEMO_PATH))
    print(f"[v1 - APPEND] rows={spark.read.format('delta').load(posix(OPS_DEMO_PATH)).count()}")

    # v2: MERGE (update 999999991 Fail->Pass, insert 999999993)
    merge_src = (
        r_template.withColumn("inspection_id", F.lit(999999991))
                  .withColumn("dba_name", F.lit("DEMO APPEND CAFE"))
                  .withColumn("results", F.lit("Pass"))
        .unionByName(
            r_template.withColumn("inspection_id", F.lit(999999993))
                      .withColumn("dba_name", F.lit("DEMO MERGED BISTRO"))
                      .withColumn("results", F.lit("Pass w/ Conditions"))
        )
    )
    demo_dt = DeltaTable.forPath(spark, posix(OPS_DEMO_PATH))
    (
        demo_dt.alias("t")
        .merge(merge_src.alias("s"), "t.inspection_id = s.inspection_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    print(f"[v2 - MERGE] rows={spark.read.format('delta').load(posix(OPS_DEMO_PATH)).count()}")
    (
        spark.read.format("delta").load(posix(OPS_DEMO_PATH))
        .filter(F.col("inspection_id").isin(999999991, 999999992, 999999993))
        .select("inspection_id", "dba_name", "results")
        .orderBy("inspection_id")
        .show(truncate=False)
    )

    # v3: SCHEMA EVOLUTION (add `data_source` column via mergeSchema=true)
    evolved_row = (
        r_template.withColumn("inspection_id", F.lit(999999994))
                  .withColumn("dba_name", F.lit("DEMO EVOLVED DINER"))
                  .withColumn("data_source", F.lit("city_of_chicago_api"))
    )
    (
        evolved_row.write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .save(posix(OPS_DEMO_PATH))
    )
    v3_df = spark.read.format("delta").load(posix(OPS_DEMO_PATH))
    print(f"[v3 - SCHEMA EVOLUTION] rows={v3_df.count()} | new column present? {'data_source' in v3_df.columns}")

    # TIME TRAVEL comparison (v0 vs v3)
    v0_df = spark.read.format("delta").option("versionAsOf", 0).load(posix(OPS_DEMO_PATH))
    v1_df = spark.read.format("delta").option("versionAsOf", 1).load(posix(OPS_DEMO_PATH))
    print("\n=== Time Travel Verification ===")
    print(f"versionAsOf=0: rows={v0_df.count()}, cols={len(v0_df.columns)}, has data_source={'data_source' in v0_df.columns}")
    print(f"versionAsOf=1: rows={v1_df.count()}, 999999991 result={v1_df.filter(F.col('inspection_id')==999999991).select('results').collect()[0]['results']}")
    print(f"latest (v3):   rows={v3_df.count()}, cols={len(v3_df.columns)}, has data_source={'data_source' in v3_df.columns}, 999999991 result={v3_df.filter(F.col('inspection_id')==999999991).select('results').collect()[0]['results']}")

    # DESCRIBE HISTORY
    print("\n=== Delta Table History (silver_ops_demo) ===")
    demo_dt.history().select("version", "timestamp", "operation", "operationMetrics").show(truncate=False)

    print("Step 2 completed successfully.")
    spark.stop()


if __name__ == "__main__":
    main()
