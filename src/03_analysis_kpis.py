import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from pyspark.sql import functions as F

from config import CHARTS_DIR, GOLD_DIR, OUTPUTS_DIR, SILVER_PATH, SILVER_VIOLATIONS_PATH, posix
from spark_session import get_spark


def main():
    CHARTS_DIR.mkdir(parents=True, exist_ok=True)
    spark = get_spark("Step3_Analysis_KPIs")

    silver = spark.read.format("delta").load(posix(SILVER_PATH))
    violations = spark.read.format("delta").load(posix(SILVER_VIOLATIONS_PATH))
    silver.createOrReplaceTempView("inspections")
    violations.createOrReplaceTempView("violations")

    # 1. Core KPIs (6 KPIs, exceeding minimum of 4)
    kpis = spark.sql("""
        SELECT
            COUNT(*) AS total_inspections,
            SUM(CASE WHEN results IN ('Pass', 'Fail', 'Pass w/ Conditions') THEN 1 ELSE 0 END)
                AS decided_inspections,
            ROUND(SUM(CASE WHEN results = 'Pass' THEN 1 ELSE 0 END) * 100.0 /
                  NULLIF(SUM(CASE WHEN results IN ('Pass', 'Fail', 'Pass w/ Conditions') THEN 1 ELSE 0 END), 0), 2)
                AS pass_rate_pct,
            ROUND(SUM(CASE WHEN results = 'Fail' THEN 1 ELSE 0 END) * 100.0 /
                  NULLIF(SUM(CASE WHEN results IN ('Pass', 'Fail', 'Pass w/ Conditions') THEN 1 ELSE 0 END), 0), 2)
                AS fail_rate_pct,
            ROUND(SUM(CASE WHEN results = 'Pass w/ Conditions' THEN 1 ELSE 0 END) * 100.0 /
                  NULLIF(SUM(CASE WHEN results IN ('Pass', 'Fail', 'Pass w/ Conditions') THEN 1 ELSE 0 END), 0), 2)
                AS pass_with_conditions_pct,
            ROUND(AVG(violation_count), 2) AS avg_violations_per_inspection,
            ROUND(AVG(CASE WHEN results = 'Fail' THEN violation_count END), 2)
                AS avg_violations_on_fail,
            ROUND(SUM(CASE WHEN risk LIKE 'Risk 1%' AND results = 'Fail' THEN 1 ELSE 0 END) * 100.0 /
                  NULLIF(SUM(CASE WHEN risk LIKE 'Risk 1%' AND results IN ('Pass', 'Fail', 'Pass w/ Conditions') THEN 1 ELSE 0 END), 0), 2)
                AS risk1_fail_rate_pct
        FROM inspections
    """)
    print("=== Headline KPIs (rates computed over Pass / Fail / Pass w/ Conditions) ===")
    kpis.show(truncate=False)
    kpis.toPandas().to_csv(OUTPUTS_DIR / "kpis.csv", index=False)

    # 2a. Outcomes by Year (from Gold table)
    yearly = (
        spark.read.format("delta").load(posix(GOLD_DIR / "yearly_outcomes"))
        .filter(F.col("results").isin("Pass", "Fail", "Pass w/ Conditions"))
    )
    yearly_pd = (
        yearly.toPandas()
        .pivot(index="inspection_year", columns="results", values="inspection_count")
        .fillna(0)
        .astype(int)
    )
    print("=== Outcomes by Year (2010-2026) ===")
    print(yearly_pd.to_string())
    yearly_pd.to_csv(OUTPUTS_DIR / "outcomes_by_year.csv")

    # 2b. Outcomes by Risk
    by_risk = spark.sql("""
        SELECT
            risk,
            COUNT(*) AS total,
            ROUND(SUM(CASE WHEN results = 'Pass' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS pass_pct,
            ROUND(SUM(CASE WHEN results = 'Fail' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS fail_pct,
            ROUND(SUM(CASE WHEN results = 'Pass w/ Conditions' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS cond_pct
        FROM inspections
        WHERE results IN ('Pass', 'Fail', 'Pass w/ Conditions')
        GROUP BY risk
        ORDER BY total DESC
    """)
    print("\n=== Outcomes by Risk ===")
    by_risk.show(truncate=False)
    risk_pd = by_risk.toPandas(); risk_pd["fail_pct"] = risk_pd["fail_pct"].astype(float)
    risk_pd.to_csv(OUTPUTS_DIR / "outcomes_by_risk.csv", index=False)

    # 2c. Highest Fail-Rate Facility Types (aggregated across all risk tiers, n >= 500)
    by_facility = spark.sql("""
        SELECT
            facility_type,
            COUNT(*) AS total_inspections,
            SUM(CASE WHEN results = 'Pass' THEN 1 ELSE 0 END) AS passes,
            SUM(CASE WHEN results = 'Fail' THEN 1 ELSE 0 END) AS fails,
            SUM(CASE WHEN results = 'Pass w/ Conditions' THEN 1 ELSE 0 END) AS pass_conditions,
            ROUND(SUM(CASE WHEN results = 'Fail' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS fail_rate_pct
        FROM inspections
        WHERE results IN ('Pass', 'Fail', 'Pass w/ Conditions')
        GROUP BY facility_type
        HAVING COUNT(*) >= 500
        ORDER BY fail_rate_pct DESC
        LIMIT 12
    """)
    print("\n=== Highest Fail-Rate Facility Types (n >= 500) ===")
    by_facility.show(truncate=False)
    fac_pd = by_facility.toPandas(); fac_pd["fail_rate_pct"] = fac_pd["fail_rate_pct"].astype(float)
    fac_pd.to_csv(OUTPUTS_DIR / "outcomes_by_facility.csv", index=False)

    # 2d. Top 10 Risk + Facility combos from Gold table (n >= 500)
    gold_rf_path = posix(GOLD_DIR / "risk_facility_summary")
    top_risk_facility = spark.sql(f"""
        SELECT risk, facility_type, total_inspections, fails, fail_rate_pct
        FROM delta.`{gold_rf_path}`
        WHERE total_inspections >= 500
        ORDER BY fail_rate_pct DESC
        LIMIT 10
    """)
    print("\n=== Highest Fail-Rate Risk x Facility Combos (from Gold, n >= 500) ===")
    top_risk_facility.show(truncate=False)

    # 2e. Outcomes by ZIP Code (n >= 500)
    by_zip = spark.sql("""
        SELECT
            zip,
            COUNT(*) AS total,
            SUM(CASE WHEN results = 'Fail' THEN 1 ELSE 0 END) AS fails,
            ROUND(SUM(CASE WHEN results = 'Fail' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS fail_rate_pct
        FROM inspections
        WHERE zip IS NOT NULL AND results IN ('Pass', 'Fail', 'Pass w/ Conditions')
        GROUP BY zip
        HAVING COUNT(*) >= 500
        ORDER BY fail_rate_pct DESC
        LIMIT 10
    """)
    print("\n=== Top 10 ZIP Codes by Fail Rate (n >= 500) ===")
    by_zip.show(truncate=False)
    by_zip.toPandas().to_csv(OUTPUTS_DIR / "outcomes_by_zip.csv", index=False)

    # 3a. Top 10 Most Frequent Violations (from Gold table)
    top_viol = spark.read.format("delta").load(posix(GOLD_DIR / "top_violations")).limit(10)
    print("\n=== Top 10 Most Frequent Violations (from Gold) ===")
    top_viol.show(truncate=False)
    viol_pd = top_viol.toPandas()
    viol_pd.to_csv(OUTPUTS_DIR / "top_violations.csv", index=False)

    # 3b. Violations Most Strongly Associated with Fail (grouped by code + title so code changes stay separate)
    viol_in_fail = spark.sql("""
        SELECT
            violation_code,
            violation_title,
            COUNT(*) AS total_seen,
            SUM(CASE WHEN results = 'Fail' THEN 1 ELSE 0 END) AS seen_in_fail,
            ROUND(SUM(CASE WHEN results = 'Fail' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS fail_share_pct
        FROM violations
        WHERE results IN ('Pass', 'Fail', 'Pass w/ Conditions')
        GROUP BY violation_code, violation_title
        HAVING COUNT(*) >= 1000
        ORDER BY fail_share_pct DESC
        LIMIT 10
    """)
    print("\n=== Violations Most Strongly Associated with Failures (n >= 1000) ===")
    viol_in_fail.show(truncate=False)
    viol_in_fail.toPandas().to_csv(OUTPUTS_DIR / "violations_fail_rate.csv", index=False)

    # ---------------------------------------------------------
    # 4. CHARTS (saved to outputs/charts/)
    # ---------------------------------------------------------
    # Chart 1: Outcomes by Year
    ax = yearly_pd.plot(kind="line", marker="o", figsize=(10, 5), title="Chicago Food Inspection Outcomes by Year (2010-2026)")
    ax.set_xlabel("Inspection Year")
    ax.set_ylabel("Number of Inspections")
    ax.grid(axis="y", alpha=0.3)
    plt.tight_layout()
    plt.savefig(CHARTS_DIR / "outcomes_by_year.png", dpi=150)
    plt.close()

    # Chart 2: Fail Rate by Risk
    fig, ax = plt.subplots(figsize=(8, 4.5))
    ax.barh(risk_pd["risk"], risk_pd["fail_pct"], color="#c0392b")
    for i, val in enumerate(risk_pd["fail_pct"]):
        ax.text(val + 0.3, i, f"{val:.2f}%", va="center", fontsize=9)
    ax.set_xlabel("Fail Rate (%)")
    ax.set_title("Inspection Fail Rate by Risk Level")
    ax.set_xlim(0, max(risk_pd["fail_pct"]) * 1.18)
    ax.invert_yaxis()
    plt.tight_layout()
    plt.savefig(CHARTS_DIR / "fail_rate_by_risk.png", dpi=150)
    plt.close()

    # Chart 3: Top 10 Facility Types by Fail Rate
    fac_top10 = fac_pd.head(10)
    fig, ax = plt.subplots(figsize=(9, 5))
    ax.barh(fac_top10["facility_type"], fac_top10["fail_rate_pct"], color="#e67e22")
    for i, val in enumerate(fac_top10["fail_rate_pct"]):
        ax.text(val + 0.3, i, f"{val:.2f}%", va="center", fontsize=9)
    ax.set_xlabel("Fail Rate (%)")
    ax.set_title("Top 10 Facility Types by Fail Rate (n >= 500)")
    ax.set_xlim(0, max(fac_top10["fail_rate_pct"]) * 1.18)
    ax.invert_yaxis()
    plt.tight_layout()
    plt.savefig(CHARTS_DIR / "fail_rate_by_facility.png", dpi=150)
    plt.close()

    # Chart 4: Top 10 Most Frequently Cited Violations
    viol_pd["label"] = viol_pd["violation_title"].str.slice(0, 50)
    fig, ax = plt.subplots(figsize=(10, 5.5))
    ax.barh(viol_pd["label"], viol_pd["total_mentions"], color="#2980b9")
    ax.set_xlabel("Total Citations")
    ax.set_title("Top 10 Most Frequently Cited Violations")
    ax.invert_yaxis()
    plt.tight_layout()
    plt.savefig(CHARTS_DIR / "top_10_violations.png", dpi=150)
    plt.close()

    print(f"\nSaved CSV tables to {OUTPUTS_DIR} and 4 charts to {CHARTS_DIR}")
    print("Step 3 completed successfully.")
    spark.stop()


if __name__ == "__main__":
    main()

