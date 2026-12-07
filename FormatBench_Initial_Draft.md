# FormatBench: Empirical Evaluation of File Formats, Partitioning, and Query Optimization in Apache Spark

**Course:** Big Data Analytics (BDA) — Indian Institute of Information Technology, Raichur  
**Document Type:** Initial Draft – Proposed Project Idea  
**Date:** December 2026  

**Team Members:**
| S.No. | Student Name | Roll Number |
| :--- | :--- | :--- |
| 1 | Shivam Yadav | CS23B1065 |
| 2 | Gowrab Sharma | AD23B1019 |
| 3 | Satyam Raja | CS23B1064 |

---

## 1. Motivation and Problem Statement

Every day, engineering teams ingest millions of operational records into data lakes and immediately run analytical queries without benchmarking their storage layout or query engine configuration. **This oversight is silently expensive:** defaulting to row-oriented formats like CSV or unpartitioned tables forces distributed engines to scan gigabytes of irrelevant columns, inflate disk footprints by 3x–10x, and trigger massive network shuffles.

In cloud-scale analytics, a 5x–15x slowdown is not merely an inconvenience—it directly translates into missed SLA deadlines, saturated cluster memory, and inflated compute bills. Organizations that skip empirical storage-layout benchmarking fall behind competitors who achieve sub-second analytical scans on the exact same hardware simply by choosing the right columnar format, partitioning key, and optimizer flags.

**Proposed Idea:** We present **FormatBench**, a reproducible, empirical benchmarking study built on **Apache Spark (PySpark)**. Using real-world **NYC TLC Yellow Taxi Trip Records** scaled across multiple volume tiers, FormatBench quantifies the exact latency, disk-footprint, and scaling penalties of suboptimal storage and query choices—providing data teams with concrete, evidence-backed guidelines they cannot afford to ignore.

---

## 2. Project Objectives and Research Questions

Our study is designed to answer four critical, high-impact questions:

1. **The Format Tax (CSV vs. Parquet vs. ORC):** How much storage space and query latency is wasted by row-oriented CSV compared to columnar Parquet and ORC across standard analytical workloads (full aggregation, group-by, join, and top-N)?
2. **Partitioning & Predicate Pushdown:** What measurable speedup does date-partitioned storage deliver over unpartitioned tables on selective time-window queries?
3. **Optimizer & AQE Impact:** How much runtime does Spark's **Adaptive Query Execution (AQE)** save on join-heavy and skewed workloads compared to unoptimized execution?
4. **Volume Scaling Gap:** As data volume grows from 1 month (~3M rows) to 6 months (~18M+ rows), does the performance gap between unoptimized and optimized layouts widen linearly or super-linearly?

---

## 3. Proposed Dataset

We will use the official **NYC TLC Yellow Taxi Trip Records** (publicly available in Parquet format), enriched with the official **TLC Taxi Zone Lookup** table (`taxi_zone_lookup.csv`) for join benchmarks.

| Property | Value (1-Month Sample) | Value (6-Month Scale) |
| :--- | :--- | :--- |
| **Total Trip Records** | ~3,000,000 | ~18,000,000+ |
| **Raw Parquet Size** | ~45–55 MB | ~280–330 MB |
| **Key Columns** | `tpep_pickup_datetime`, `PULocationID`, `DOLocationID`, `trip_distance`, `fare_amount`, `total_amount`, `payment_type` | Same (19 columns) |
| **Lookup Table** | 265 NYC Taxi Zones (`LocationID`, `Borough`, `Zone`) | Same |

---

## 4. Proposed Architecture and Methodology

All experiments will be executed in **PySpark (`local[*]` multi-core mode)** to ensure full reproducibility on standard laptop hardware, across four structured stages:

1. **Data Ingestion & Materialization:**
   * Load multi-month NYC TLC data and materialize identical datasets into three formats: **CSV**, **Parquet** (Snappy), and **ORC**.
   * Create both **unpartitioned** and **date-partitioned** (`year_month` / `pickup_date`) Parquet/ORC tables.
   * Record exact on-disk storage footprint (MB) and write/conversion time for each layout.

2. **Analytical Workload Suite (4 Core Queries):**
   * **Q1 (Scan & Filter Aggregation):** Total trips, revenue, and average fare for trips > 5 miles.
   * **Q2 (Multi-Key Group-By):** Hourly demand and average tip percentage by payment type.
   * **Q3 (Star-Schema Join):** Join trip records with `taxi_zone_lookup` to rank top pickup/dropoff Borough pairs.
   * **Q4 (Selective Window / Top-N):** Top 10 highest-revenue pickup zones within a specific 7-day window (testing partition pruning).

3. **Optimizer & AQE Ablation:**
   * Run Q2 and Q3 with **Adaptive Query Execution (AQE)** enabled vs. disabled (`spark.sql.adaptive.enabled = true/false`) and vary `spark.sql.shuffle.partitions` (e.g., `16`, `64`, `200`).
   * Repeat each timed run **3 times** (after a warm-up run) and report mean ± standard deviation.

4. **Data-Size Scaling Benchmark:**
   * Evaluate Q1–Q4 across **1-month, 3-month, and 6-month** dataset slices to plot scaling curves and quantify how quickly naive CSV/unpartitioned setups degrade.

---

## 5. Technology Stack

* **Distributed Processing Engine:** Apache Spark (PySpark SQL & Catalyst Optimizer)
* **Storage Formats:** CSV, Apache Parquet, Apache ORC
* **Analysis & Visualization:** Python 3, Pandas, NumPy, Matplotlib / Seaborn
* **Reproducibility:** Standalone Python scripts (`.py`) and Jupyter Notebook (`.ipynb`)

---

## 6. Expected Outcomes, Scope, and Deliverables

* **Expected Outcomes:** We expect columnar formats (Parquet/ORC) to cut disk usage by **70%–85%** and accelerate selective/columnar queries by **4x–15x** over CSV, with partitioning and AQE delivering additional multi-fold gains as data scales.
* **Scope & Limitations:** Experiments run on a single-machine multi-core Spark setup (`local[*]`), which isolates storage I/O, compression, and Catalyst/AQE behavior without multi-node network variability.
* **Deliverables:**
  1. Reproducible PySpark benchmarking pipeline (`.py` / `.ipynb`).
  2. Quantitative benchmark results (CSV tables) and publication-ready comparison plots (PNG).
  3. Final project report covering Title, Problem Statement, Detailed Methodology, Results/Analysis, and Conclusion & Future Work.
