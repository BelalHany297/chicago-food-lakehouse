# Chicago Food Inspections: Spark Lakehouse Pipeline Report

**Course:** Big Data Engineering with Apache Spark
**Dataset:** City of Chicago Food Inspections (`4ijn-s7e5`)
**Stack:** Python 3.11, Java 1.8.0_441, PySpark 3.5.3, Delta Lake 3.2.0 (`local[*]`, 4g driver memory, 8 shuffle partitions)

---

## 1. Dataset Description & Scope

- **Source documentation:** https://data.cityofchicago.org/Health-Human-Services/Food-Inspections/4ijn-s7e5
- **Export URL:** `https://data.cityofchicago.org/api/v3/views/4ijn-s7e5/export.csv?accessType=DOWNLOAD`
- **Download timestamp:** `2026-12-17 21:20 UTC`
- **Raw CSV size:** `341.63 MB`
- **Subset used:** Full dataset (no year filter applied; `MIN_YEAR_SUBSET = None`)
- **Total rows loaded:** `320,014`
- **Inspection date range:** `2010-01-04` to `2026-12-16` (`null_dates = 0`)
- **Observed raw data quirks:** Extra whitespace inside names (e.g., `"MOLLY'S  CUPCAKES"`), outcome label `"Pass w/ Conditions"`, pipe-separated (`|`) `Violations` strings containing ` - Comments:` blocks, and historical renumbering of violation codes over time (e.g., code `38` represents ventilation/plumbing in 2010 records vs. pest control in 2026 records).

**Evidence:** `outputs/step1_log.txt`, screenshot `screenshots/01_dataset_download.png`.

---

## 2. CSV to Parquet Conversion & Query Comparison

### 2.1 Explicit Schema & Partitioning Strategy

`src/01_csv_to_parquet.py` loads the raw CSV using an explicit 17-field `StructType` (`RAW_SCHEMA`), `header=true`, `escape='"'`, and `multiLine=true` (required because `Violations` entries contain quoted text). Columns are renamed to snake_case and enriched with:

- `inspection_date` (`date`, parsed from `MM/dd/yyyy`)
- `inspection_year` (`integer`, derived from `inspection_date`)

Data was partitioned by `inspection_year` (17 partitions: `2010` through `2026`), a low-cardinality column commonly used in time-based filters without creating a small-files explosion.

### 2.2 Storage Size & Compression Comparison

| Format / Codec | Partitioned | Size (MB) | vs. Raw CSV | Space Saved | Write Time (s) |
| --- | --- | ---: | ---: | ---: | ---: |
| Raw CSV | No | 341.63 | 1.00x | 0.0% | -- |
| Parquet (Snappy) | No | 97.23 | 3.51x | 71.5% | 6.40 |
| Parquet (Snappy) | Yes (`inspection_year`) | 109.42 | 3.12x | 68.0% | 4.35 |
| Parquet (Gzip) | Yes (`inspection_year`) | 63.80 | 5.35x | 81.3% | 14.25 |
| Parquet (Zstd) | Yes (`inspection_year`) | 57.42 | 5.95x | 83.2% | 10.40 |

**Interpretation:**
- Columnar Parquet encoding + compression saves **68.0% to 83.2%** of disk space compared with raw CSV.
- **Zstd** achieved the best compression ratio (**5.95x smaller**, `57.42 MB`) and wrote faster than Gzip (`10.40s` vs. `14.25s`).
- **Gzip** wrote slowest (`14.25s`) because Spark logged `WARN ZlibFactory: Failed to load/initialize native-zlib library` on Windows and fell back to Java compression.
- **Partitioned Snappy (`109.42 MB`)** is slightly larger than **unpartitioned Snappy (`97.23 MB`)** because splitting rows across 17 year folders duplicates Parquet footers, dictionaries, and metadata per partition.

### 2.3 Equivalent Analytical Queries: CSV vs. Partitioned Parquet (Snappy)

| Query | Description | Rows Returned | CSV Time (s) | Parquet Time (s) | Speedup |
| --- | --- | ---: | ---: | ---: | ---: |
| Q1 | Outcome counts grouped by `inspection_year`, `risk`, `results` | 388 | 3.796 | 0.753 | **5.04x** |
| Q2 | Top 15 facility types failing in `inspection_year = 2025` | 15 | 3.192 | 0.314 | **10.18x** |
| Q3 | Top 15 ZIP codes by fail rate (all records, `n >= 100`) | 15 | 3.391 | 0.492 | **6.90x** |

Sample Q2 top 5 (`2025` failures): `Restaurant` (`2,423`), `Grocery Store` (`325`), `School` (`259`), `Children's Services Facility` (`92`), `Bakery` (`51`).
Sample Q3 top 5 (all outcomes, `n >= 100`): `60827` (`28.24%`, 72/255), `60619` (`25.27%`, 1,600/6,331), `60628` (`24.53%`, 1,392/5,674), `60620` (`24.51%`, 1,474/6,014), `60636` (`23.46%`, 869/3,704).

### 2.4 Q2 Execution Plan Comparison (`explain("formatted")`)

- **CSV plan:** `Batched: false`. Reads `Facility Type`, `Inspection Date`, and `Results` across the entire 341.63 MB text file, then evaluates `year(cast(gettimestamp(trim(Inspection Date), MM/dd/yyyy) as date)) = 2025` on every single row in a `Filter` node.
- **Parquet plan:** `Batched: true`. Applies **`PartitionFilters: [isnotnull(inspection_year), (inspection_year = 2025)]`** to read only the `2025` directory and **`PushedFilters: [IsNotNull(results), EqualTo(results,Fail)]`** to skip non-matching row groups. This explains why Q2 saw the largest speedup (**10.18x**).

**Evidence:** `outputs/step1_benchmarks.json`, `outputs/step1_log.txt`, screenshots `screenshots/02_schema_and_storage.png` and `screenshots/03_csv_vs_parquet_benchmarks.png`.

---

## 3. Lakehouse Pipeline & Delta Lake

### 3.1 Medallion Architecture

`CSV (Raw)` -> `Parquet (partitioned_snappy)` -> `Bronze Delta` -> `Silver Delta` (`silver_inspections`, `silver_violations`, `silver_quarantine`, `dq_validation_results`) -> `Gold Delta` (`yearly_outcomes`, `risk_facility_summary`, `top_violations`)

Implemented in `src/02_lakehouse_pipeline.py`.

- **Bronze (`data/delta/bronze_inspections`):** `320,014` rows partitioned by `inspection_year`, adding `_ingested_at` (timestamp) and `_source_layer` (`"parquet_snappy"`). Raw `results` breakdown: `Pass` (`165,705`), `Fail` (`61,605`), `Pass w/ Conditions` (`47,321`), `Out of Business` (`26,123`), `No Entry` (`14,468`), `Not Ready` (`4,696`), `Business Not Located` (`96`).
- **Silver (`data/delta/silver_inspections` & `silver_violations`):**
  - Trimmed and collapsed repeated internal spaces in `dba_name`, `aka_name`, and `address`; standardized casing (`dba_name`/`aka_name`/`city`/`state` uppercase, `facility_type` initcap).
  - Normalized `zip` (stripped trailing `.0`) and `results` (mapped variants to `"Pass"`, `"Fail"`, `"Pass w/ Conditions"`).
  - Filled blank/null categorical values (`facility_type` -> `"Unknown"`, `risk` -> `"Unknown"`, `city` -> `"UNKNOWN"`).
  - Deduplicated on `inspection_id` using `ROW_NUMBER()` ordered by latest `_ingested_at` and `inspection_date`.
  - Parsed pipe-separated `violations` into `violation_codes` (`array<string>`), `violation_count` (`int`), and exploded `1,034,647` individual violation rows into `silver_violations` with `violation_code` and `violation_title`. *(Note: an inspection can cite the same code more than once, e.g., `inspection_id = 2243965`, `CHINA PALACE`, cites code `55` twice.)*
- **Gold Delta tables (`data/delta/gold/`):**
  - `yearly_outcomes` (`112` rows): yearly counts and average violations per outcome.
  - `risk_facility_summary` (`592` rows): pass/fail/conditional counts and fail rate by `risk` and `facility_type` (over decided outcomes).
  - `top_violations` (`110` rows): total mentions and mentions in failed inspections grouped by `(violation_code, violation_title)`.

### 3.2 Data Quality Checks & Quarantine

Rules evaluated on Silver before write: non-null `inspection_id`, valid non-null `inspection_date`, `inspection_year` between `2010` and current year, non-blank `dba_name` and `results`, and Chicago-area coordinate bounds (`latitude` in `[41.0, 42.5]`, `longitude` in `[-88.5, -87.0]` when present). Invalid records route to `data/delta/silver_quarantine` with `dq_error_summary`.

| Check Name | Record Count | Status | Checked At (UTC) |
| --- | ---: | --- | --- |
| `bronze_total_rows` | 320,014 | INFO | `2026-12-17 21:43:56.223` |
| `duplicates_removed` | 0 | INFO | `2026-12-17 21:43:56.223` |
| `silver_valid_rows` | 320,014 | PASS | `2026-12-17 21:43:56.223` |
| `silver_quarantined_rows` | 0 | PASS | `2026-12-17 21:43:56.223` |
| `silver_exploded_violations` | 1,034,647 | INFO | `2026-12-17 21:43:56.223` |

### 3.3 Constraint Enforcement

Added directly on `silver_inspections`:

```sql
ALTER TABLE delta.`.../silver_inspections`
ADD CONSTRAINT valid_inspection_year
CHECK (inspection_year IS NOT NULL AND inspection_year >= 2010);
```

Appending a synthetic record with `inspection_year = 1995` was rejected by Delta Lake with:
`DeltaInvariantViolationException: [DELTA_VIOLATE_CONSTRAINT_WITH_VALUES] CHECK constraint valid_inspection_year violated by row with values: inspection_year : 1995`.

### 3.4 Delta Lake Operations Demo (`silver_ops_demo`)

Executed on a 1,000-row clone so production Silver/Gold tables remain unmodified:

| Version | Operation | Row Count | Columns | Key Change / Metrics |
| ---: | --- | ---: | ---: | --- |
| 0 | `WRITE` (overwrite) | 1,000 | 22 | Initial snapshot (`numFiles=1`, `409,665` bytes, `2026-12-17 21:44:31.494`) |
| 1 | `WRITE` (append) | 1,002 | 22 | Appended `999999991` (`Fail`) & `999999992` (`Pass`) (`numFiles=2`, `16,261` bytes, `2026-12-17 21:44:33.865`) |
| 2 | `MERGE` | 1,003 | 22 | Updated `999999991` (`Fail` -> `Pass`), inserted `999999993` (`Pass w/ Conditions`) (`numTargetFilesAdded=1`, `numTargetFilesRemoved=1`, `8,743` bytes added, `8,124` bytes removed, `1` updated, `1` inserted, `2,115 ms`, `2026-12-17 21:44:36.978`) |
| 3 | `WRITE` (schema evolution) | 1,004 | 23 | Appended `999999994` with `mergeSchema=true`, adding column `data_source` (`numFiles=1`, `8,497` bytes, `2026-12-17 21:44:38.919`) |

**Time Travel verification:**
- `versionAsOf = 0`: `1,000` rows, `22` cols, `data_source` absent (`False`)
- `versionAsOf = 1`: `1,002` rows, `999999991` result = `Fail`
- Latest (`v3`): `1,004` rows, `23` cols, `data_source` present (`True`), `999999991` result = `Pass`

**Evidence:** `outputs/step2_log.txt`, screenshots `screenshots/04_dq_and_silver_gold.png` and `screenshots/05_delta_ops_and_history.png`.

---

## 4. Analysis, KPIs & Findings

Implemented in `src/03_analysis_kpis.py`. Rates exclude non-outcome events (`Out of Business`, `No Entry`, `Not Ready`, `Business Not Located`), leaving **`274,631` decided inspections** out of `320,014`.

### 4.1 Headline KPIs (6 KPIs)

| KPI | Value |
| --- | ---: |
| Total Inspections | 320,014 |
| Decided Inspections (`Pass` / `Fail` / `Pass w/ Conditions`) | 274,631 |
| Pass Rate | 60.34% |
| Fail Rate | 22.43% |
| Pass w/ Conditions Rate | 17.23% |
| Avg. Violations per Inspection (overall vs. on Fail) | 3.23 (6.25 on Fail) |
| Risk 1 (High) Fail Rate | 21.84% |

### 4.2 Outcomes by Risk, Facility Type & ZIP Code

**By Risk Tier:**

| Risk | Total Decided | Pass (%) | Fail (%) | Pass w/ Conditions (%) |
| --- | ---: | ---: | ---: | ---: |
| Risk 1 (High) | 208,973 | 60.54 | 21.84 | 17.62 |
| Risk 2 (Medium) | 47,804 | 59.90 | 22.51 | 17.59 |
| Risk 3 (Low) | 17,812 | 59.19 | 29.03 | 11.78 |
| Unknown | 36 | 38.89 | 61.11 | 0.00 |
| All | 6 | 16.67 | 83.33 | 0.00 |

**Top Facility Types by Fail Rate (`n >= 500`):** `Unknown` (`52.96%`, 394/744), `Liquor` (`36.76%`, 433/1,178), `Wholesale` (`36.76%`, 200/544), `Mobile Food Dispenser` (`29.98%`, 265/884), `Mobile Food Preparer` (`27.81%`, 334/1,201), `Daycare Combo 1586` (`26.35%`, 137/520), `Grocery Store` (`26.10%`, 8,625/33,043), `Restaurant` (`21.70%`, 40,504/186,633).

**Top ZIP Codes by Fail Rate (decided outcomes, `n >= 500`):** `60619` (`29.71%`, 1,600/5,385), `60628` (`28.36%`, 1,392/4,909), `60620` (`28.24%`, 1,474/5,220), `60651` (`28.19%`, 1,079/3,828), `60636` (`27.89%`, 869/3,116).

*(Note: Q3 in Section 2 included all outcomes with `n >= 100`, whereas Section 4 filters to decided outcomes with `n >= 500`.)*

### 4.3 Common Violations vs. Failure-Associated Violations

- **Most frequently cited (volume):** `#55 Physical Facilities` (`87,135` total; `28,312` in Fail), `#34 Floors` (`71,794`; `19,371` in Fail), `#35 Walls/Ceilings` (`64,783`; `18,257` in Fail), `#33 Equipment/Utensils Clean` (`62,915`; `16,445` in Fail), `#32 Surfaces Maintained` (`54,851`; `15,019` in Fail).
- **Strongest predictors of Fail (`n >= 1,000`, grouped by code + title):** `#18 Rodent/Insect Outer Openings` (**97.48% Fail**, 16,432/16,856), `#24 Dish Washing Facilities` (**93.21%**, 2,993/3,211), `#26 Adequate Number/Designed` (**93.08%**, 1,331/1,430), `#22 Dish Machines` (**92.03%**, 1,039/1,129), `#29 Previous Minor Violation(s) Corrected` (**91.70%**, 5,548/6,050), `#19 Outside Garbage/Grease` (**91.50%**, 3,887/4,248), `#59 Previous Priority Foundation Violation Corrected` (**89.51%**, 1,689/1,887).

### 4.4 Key Findings

1. **Lower-risk establishments fail more often than high-risk ones.** `Risk 3 (Low)` has a **29.03%** fail rate compared with **21.84%** for `Risk 1 (High)` and **22.51%** for `Risk 2 (Medium)`. Gold table breakdowns show `Risk 3` is heavily skewed by `Liquor` (`37.04%` fail rate, 413/1,115), `Grocery Store` (`28.91%`, 3,206/11,090), and `Mobile Food Dispenser` (`27.96%`, 215/769), and receives far fewer `Pass w/ Conditions` outcomes (`11.78%` vs. `17.62%` in `Risk 1`).
2. **A sharp 2018-2019 regime shift in `Pass w/ Conditions`.** Conditional passes jumped from `2,139` (2017) to `5,160` (2018) and peaked at **`7,941` (2019)** -- surpassing plain `Pass` (`4,568`) that year -- before returning to `2,281-2,606` across 2022-2025.
3. **Failure volume and failure severity are driven by different violations.** Cosmetic/facility issues (`#55`, `#34`, `#35`) dominate citation counts, whereas **pest-proofing (`#18`, 97.48% Fail)**, **dishwashing/sanitation infrastructure (`#24`, `#22`)**, and **uncorrected repeat violations (`#29`, `#59`)** overwhelmingly correlate with failures. Failed inspections also average **6.25 violations** -- nearly double the overall average (**3.23**).
4. **Geographic clustering of higher fail rates.** Several South and West Side ZIP codes (`60619`, `60628`, `60620`, `60651`, `60636`) sit between **27.9% and 29.7%**, roughly 5-7 percentage points above the citywide decided fail rate (**22.43%**).

### 4.5 Visualizations

![Outcomes by Year](outputs/charts/outcomes_by_year.png)
![Fail Rate by Risk](outputs/charts/fail_rate_by_risk.png)
![Fail Rate by Facility](outputs/charts/fail_rate_by_facility.png)
![Top 10 Violations](outputs/charts/top_10_violations.png)

**Evidence:** `outputs/step3_log.txt` and `outputs/charts/*.png`.

---

## 5. Incremental Processing & Performance Optimization

Implemented in `src/04_incremental_and_perf.py`.

### 5.1 Three Date-Based Batches & Idempotency Test

| Batch | Date Range | Rows Loaded | Operation | Table Row Count After |
| --- | --- | ---: | --- | ---: |
| Batch 1 | `2010-01-04` to `2015-05-20` | 105,618 | Initial `overwrite` (v0) | 105,618 |
| Batch 2 | `2015-05-21` to `2020-09-22` | 105,569 | Incremental `MERGE` (v1) | 211,187 |
| Batch 3 | `2020-09-23` to `2026-12-16` | 108,827 | Incremental `MERGE` (v2) | 320,014 |
| Batch 2 (rerun) | `2015-05-21` to `2020-09-22` | 105,569 | Re-run `MERGE` (v3) | **320,014** (`distinct_ids = 320,014`) |

**Delta History (`incremental_inspections`):**
- `v0` (`WRITE`, `2026-12-17 21:52:12.206`): `30` files, `105,618` rows, `37,827,080` bytes.
- `v1` (`MERGE`, `2026-12-17 21:52:15.875`): `6` files added, `105,569` inserted, `0` updated (`2,439 ms`).
- `v2` (`MERGE`, `2026-12-17 21:52:19.132`): `7` files added, `108,827` inserted, `0` updated (`2,260 ms`).
- `v3` (`MERGE`, `2026-12-17 21:52:23.2`): `6` files removed / `6` added, **`105,569` matched updated, `0` inserted** (`3,057 ms`), proving idempotent upserts create zero duplicate records.

### 5.2 Optimization Benchmarks & `explain("formatted")` Analysis

| Optimization | Before | After | Execution Plan Difference |
| --- | ---: | ---: | --- |
| **A. Partition Pruning** (`inspection_year = 2025`, Parquet) | `0.151s` (unpartitioned) | `0.110s` (partitioned) | Unpartitioned plan scans all files with `PushedFilters` + explicit `Filter` node and reads `risk, inspection_year`. Partitioned plan drops the `Filter` node, reads only `struct<risk:string>`, and applies **`PartitionFilters: [isnotnull(inspection_year), (inspection_year = 2025)]`** (**1.37x / 27.2% faster**). |
| **B. Broadcast Join** (Silver x 5-row `risk_dim`) | `13.199s` (`SortMergeJoin`) | `13.197s` (`BroadcastHashJoin`) | Baseline forces `Exchange hashpartitioning(risk, 8)` + `Sort` on **both** the 320K-row Silver table and `risk_dim`. Broadcast replaces both sorts and the large-table shuffle with **`BroadcastExchange`** on the 5-row table and **`BroadcastHashJoin LeftOuter BuildRight`**. |
| **C. Caching** (3 repeated aggregations on 5 cols) | `0.488s` (uncached) | `0.507s` (cached) | Plan swaps `FileScan parquet` for **`InMemoryTableScan`** backed by **`InMemoryRelation`** (`StorageLevel(disk, memory, deserialized)`). |

**Honest engineering interpretation of B and C:**
- In **Broadcast Join (B)**, eliminating the shuffle and sort clearly produces a superior distributed execution plan, yet local wall time remained essentially identical (`13.199s` vs. `13.197s`) because `risk_dim` originated from Python (`MapPartitionsRDD at applySchemaToPythonRDD`), so local Python-JVM serialization and Delta metadata overhead dominated the ~13s execution window. On a multi-node cluster or larger table, avoiding the shuffle saves significant network I/O and disk spill.
- In **Caching (C)**, `0.507s` vs. `0.488s` shows caching does **not** automatically win on small local datasets: reading 5 narrow columns from OS-page-cached Parquet files is already sub-second, so Spark's `DefaultCachedBatchSerializer` deserialization overhead slightly outweighed re-reading from Parquet. Caching pays off on larger datasets, remote object stores (S3/ADLS/HDFS), or expensive multi-stage transforms reused iteratively.

**Evidence:** `outputs/step4_benchmarks.json`, `outputs/step4_log.txt`, screenshots `screenshots/06_incremental_history.png` and `screenshots/07_optimization_plans.png`.

---

## 6. Screenshot Evidence

![Dataset Download](screenshots/01_dataset_download.png)
![Explicit Schema and Storage Comparison](screenshots/02_schema_and_storage.png)
![CSV vs Parquet Benchmarks and Q2 Plan](screenshots/03_csv_vs_parquet_benchmarks.png)
![Data Quality and Gold Delta Tables](screenshots/04_dq_and_silver_gold.png)
![Delta Operations, Time Travel, and History](screenshots/05_delta_ops_and_history.png)
![Incremental Batches and History](screenshots/06_incremental_history.png)
![Optimization Execution Plans](screenshots/07_optimization_plans.png)