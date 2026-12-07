# FormatBench: Empirical Evaluation of File Formats, Partitioning, and Query Optimization in Apache Spark

**Course:** Big Data Analytics (BDA) — Indian Institute of Information Technology, Raichur  
**Date:** December 2026  
**Code Repository:** https://github.com/Gowravsharma/FormatBench

| S.No. | Student Name | Roll Number |
| :--- | :--- | :--- |
| 1 | Shivam Yadav | CS23B1065 |
| 2 | Gowrab Sharma | AD23B1019 |
| 3 | Satyam Raja | CS23B1064 |

---

## 1. Project Title

**FormatBench: Quantifying the Hidden Cost of Suboptimal File Formats, Over-Partitioning, and Default Query Configurations in Apache Spark**

---

## 2. Problem Statement

Modern data engineering teams routinely ingest millions of operational records into data lakes using row-oriented formats like **CSV** and query them with **default Apache Spark configurations** (`spark.sql.shuffle.partitions = 200`, unpartitioned or arbitrarily partitioned layouts). **This habit is silently devastating for both performance and cost.**

Without empirical benchmarking, teams cannot see how much compute they are burning on full-row scans, string parsing, bloated disk I/O, and excessive shuffle tasks. Our experiments on **9.55 million real-world NYC TLC Yellow Taxi records** prove that a single poor storage choice imposes up to a **44x–49x query latency penalty** and **4.94x storage bloat**—turning sub-second interactive analytics into ~40-second bottlenecks on the exact same laptop hardware.

In competitive data-driven organizations, teams that fail to benchmark their storage layout and Catalyst/AQE settings before scaling are effectively **paying 5x more for storage and waiting 15x–45x longer for insights** than teams using tuned columnar pipelines. **FormatBench** provides an urgent, reproducible, evidence-backed benchmark that exposes these hidden penalties and establishes concrete layout and tuning rules every Big Data Analytics pipeline needs before going to production.

---

## 3. Methodology in Detail

### 3.1 Experimental Environment
All experiments were executed locally on a single multi-core machine to ensure zero cloud-vendor noise and complete reproducibility:
* **Engine:** Apache Spark `4.3.0` (PySpark SQL & Catalyst Optimizer) in `local[*]` mode
* **Driver Memory:** `4g` (`spark.driver.memory = 4g`)
* **Runtime:** Python `3.12.15`, OpenJDK `17.0.21`, PyArrow `26.0.1`
* **Compression Codec:** Snappy (for Parquet and ORC)

### 3.2 Dataset & Scaling Slices
We used the official **NYC TLC Yellow Taxi Trip Records (2024)** paired with the **NYC Taxi Zone Lookup** dimension table (`taxi_zone_lookup.csv`, 265 zones). After filtering null keys and out-of-year dirty timestamps, we constructed two volume tiers:

| Slice | Source Months | Total Valid Rows | Purpose |
| :--- | :--- | ---: | :--- |
| **`1m`** | Jan 2024 | **2,964,609** | Baseline single-month analytical scale |
| **`3m`** | Jan–Mar 2024 | **9,554,759** | Multi-month scaling & AQE ablation (~3.22x rows) |

### 3.3 Storage Layouts Materialized
For each slice (`1m` and `3m`), the identical cleaned dataset (11 columns including `pickup_date`) was materialized via PyArrow into four storage layouts:
1. **`csv`**: Unpartitioned, header-enabled row-oriented CSV.
2. **`parquet`**: Unpartitioned columnar Apache Parquet (Snappy compression).
3. **`orc`**: Unpartitioned columnar Apache ORC.
4. **`parquet_partitioned`**: Hive-style Parquet partitioned by `pickup_date` (`pickup_date=YYYY-MM-DD/`).

### 3.4 Analytical Workload Suite (Q1–Q4)
We designed four queries representing core Big Data analytical patterns:
* **`Q1_Scan_Filter` (Columnar Pruning & Predicate Pushdown):** Filter `trip_distance > 5.0` and aggregate `COUNT(*)`, `SUM(total_amount)`, and `AVG(fare_amount)`.
* **`Q2_GroupBy_Hourly` (Multi-Key Hash Aggregation):** Filter `fare_amount > 0`, extract `HOUR(tpep_pickup_datetime)`, and group by `(pickup_hour, payment_type)` to compute trip counts and average tip ratio.
* **`Q3_Star_Join` (Multi-Way Star-Schema Join):** Join trip records twice against `taxi_zone_lookup` (on `PULocationID` and `DOLocationID`), group by `(PU_Borough, DO_Borough)`, and return the top 15 corridors by trip volume.
* **`Q4_Window_TopN` (Selective Time-Window Top-N):** Filter a 7-day window (`2024-01-08` to `2024-01-14`), group by `PULocationID`, and return the top 10 zones by revenue.

### 3.5 Timing Protocol & AQE Ablation
* **Cache Isolation & Repeats:** Before every measurement, `spark.catalog.clearCache()` was called. Each `(slice, format, query)` combination was executed for **1 warm-up run** (discarded to eliminate JVM/JIT cold-start bias) followed by **3 timed runs**, reporting mean, standard deviation, and minimum wall-clock seconds.
* **AQE & Shuffle Partition Ablation:** On the `3m` Parquet dataset, we evaluated `Q2_GroupBy_Hourly` and `Q3_Star_Join` across a $2 \times 3$ grid: `spark.sql.adaptive.enabled` $\in \{\text{False}, \text{True}\}$ and `spark.sql.shuffle.partitions` $\in \{16, 64, 200\}$.

---

## 4. Results and Analysis

### 4.1 Storage Footprint & Write Throughput
Columnar formats dramatically shrink disk consumption compared to raw CSV:

| Slice | Rows | Format | Disk Size (MB) | Space vs. CSV | Write Time (s) |
| :--- | ---: | :--- | ---: | ---: | ---: |
| `1m` | 2,964,609 | `csv` | 281.06 | 1.00x | 10.48 |
| `1m` | 2,964,609 | `orc` | 133.89 | **2.10x smaller** | 3.68 |
| `1m` | 2,964,609 | `parquet` | **57.04** | **4.93x smaller** | 3.64 |
| `1m` | 2,964,609 | `parquet_partitioned` | 59.36 | 4.73x smaller | 1.09 |
| `3m` | 9,554,759 | `csv` | 905.43 | 1.00x | 32.80 |
| `3m` | 9,554,759 | `orc` | 431.16 | **2.10x smaller** | 11.24 |
| `3m` | 9,554,759 | `parquet` | **183.35** | **4.94x smaller** | 11.05 |
| `3m` | 9,554,759 | `parquet_partitioned` | 190.62 | 4.75x smaller | 3.19 |

**Key Insight:** At 9.55M rows, **Parquet reduces storage by 79.7%** (from 905.43 MB down to 183.35 MB) and **ORC reduces storage by 52.4%** (431.16 MB). Teams storing raw CSVs pay nearly **5x the storage cost** before running a single query.

![On-Disk Storage Footprint](results/plots/fig1_storage_footprint.png)

---

### 4.2 Analytical Query Latency (`3m` Slice — 9.55M Rows)

| Query | `csv` (s) | `parquet` (s) | `orc` (s) | `parquet_partitioned` (s) | Best Speedup vs. CSV |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `Q1_Scan_Filter` | 33.825 ± 0.281 | **0.761 ± 0.017** | 0.927 ± 0.090 | 2.486 ± 0.420 | **44.4x** (`parquet`) |
| `Q2_GroupBy_Hourly` | 38.185 ± 0.430 | 2.385 ± 0.194 | **2.271 ± 0.050** | 4.935 ± 0.518 | **16.8x** (`orc`) |
| `Q3_Star_Join` | 39.784 ± 0.639 | 3.254 ± 0.105 | **2.530 ± 0.025** | 5.158 ± 3.439 | **15.7x** (`orc`) |
| `Q4_Window_TopN` | 39.879 ± 0.711 | 0.955 ± 0.012 | **0.812 ± 0.025** | 0.884 ± 0.090 | **49.1x** (`orc`) / **45.1x** (`parquet_part`) |

**Three Critical Findings:**
1. **The CSV Tax is Brutal:** Across every workload on 9.55M rows, CSV takes **33.8s–39.9s**, whereas Parquet and ORC complete in **0.76s–3.25s**—a **12.2x to 49.1x speedup** due to columnar projection (reading only 2–3 needed columns instead of all 11) and binary encoding without string parsing.
2. **Parquet vs. ORC Trade-off:** Parquet achieves the smallest disk footprint (183.35 MB) and fastest simple scan (`Q1`: 0.761s), while ORC edges out Parquet on aggregation (`Q2`: 2.271s vs. 2.385s), star-schema join (`Q3`: 2.530s vs. 3.254s), and selective windowing (`Q4`: 0.812s vs. 0.955s).
3. **The Over-Partitioning Trap (Crucial Warning):** While `parquet_partitioned` (partitioned by `pickup_date`, ~90 daily directories) beats unpartitioned `parquet` on the selective 7-day window **`Q4`** (0.884s vs. 0.955s via partition pruning), it is **2.1x–3.3x slower** on full-scan queries **`Q1`–`Q3`** (e.g., 2.486s vs. 0.761s on `Q1`). Fine-grained daily partitioning creates dozens of small files that inflate Spark's file-listing and task-scheduling overhead—proving that **blindly partitioning by day hurts full-table analytics**.

![Query Latency by Storage Format](results/plots/fig2_query_latency_by_format.png)

---

### 4.3 Data-Size Scaling (`1m` → `3m`)
Comparing `1m` (2.96M rows) to `3m` (9.55M rows, a **3.22x** data increase):
* **CSV scales linearly into a bottleneck:** `Q1_Scan_Filter` jumps from **11.90s → 33.82s** (+21.9s) and `Q4_Window_TopN` jumps from **12.89s → 39.88s** (+27.0s).
* **Columnar formats stay flat:** Unpartitioned `parquet` `Q1` actually stays sub-second (**0.921s → 0.761s**), and `orc` `Q3_Star_Join` remains virtually constant (**2.543s → 2.530s**). As data grows, the penalty for staying on CSV widens rapidly.

![Data-Size Scaling Curves](results/plots/fig3_scaling_curves.png)

---

### 4.4 Adaptive Query Execution (AQE) & Shuffle Partition Ablation (`3m` Parquet)

| AQE Enabled | `shuffle.partitions` | `Q2_GroupBy_Hourly` (s) | `Q3_Star_Join` (s) |
| :---: | ---: | ---: | ---: |
| `False` | 16 | 1.001 ± 0.231 | 1.026 ± 0.025 |
| `False` | 64 | 1.140 ± 0.135 | 1.243 ± 0.099 |
| `False` | 200 *(default)* | 1.275 ± 0.038 | 1.481 ± 0.105 |
| `True` | 16 | **0.731 ± 0.044** | **0.957 ± 0.042** |
| `True` | 64 | 1.017 ± 0.131 | 1.143 ± 0.041 |
| `True` | 200 *(default)* | 1.144 ± 0.050 | 1.230 ± 0.118 |

**Key Insight:** Leaving Spark at its default `shuffle.partitions = 200` with AQE disabled wastes **74% extra runtime** on `Q2` (1.275s vs. 0.731s) and **55% extra runtime** on `Q3` (1.481s vs. 0.957s) due to excessive empty shuffle tasks. Enabling **AQE** consistently improves latency across every partition count by dynamically coalescing post-shuffle partitions.

![AQE and Shuffle Partitions Ablation](results/plots/fig4_aqe_shuffle_ablation.png)

---

## 5. Conclusion and Future Works

### Conclusion
**FormatBench** demonstrates with hard empirical evidence that storage layout and Spark optimizer tuning are not minor micro-optimizations—they are the difference between a **40-second bottleneck** and a **sub-second analytical query**:
1. **Ditch CSV immediately for analytical workloads:** Switching to Parquet or ORC cuts disk footprint by **52%–80%** and accelerates queries by **12x–49x**.
2. **Partition deliberately, not blindly:** Daily partitioning (`parquet_partitioned`) speeds up selective date-range queries (`Q4`: 0.884s vs. 0.955s) but slows full-table scans (`Q1`–`Q3`) by 2x–3x due to small-file overhead. Partition by **month** rather than day for ~3M-row/month datasets.
3. **Always enable AQE and right-size shuffle partitions:** Enabling AQE with `shuffle.partitions = 16` (for ~180 MB Parquet) delivered a **1.55x–1.74x speedup** over Spark's unoptimized `200`-partition default.

### Future Works
* **Coarser Partitioning & Compaction:** Benchmark monthly partitioning (`year_month`) and modern lakehouse formats (**Apache Iceberg / Delta Lake** with Z-ordering and small-file compaction).
* **Multi-Node Cluster Scaling:** Extend the benchmark from `local[*]` to a multi-worker Dockerized Spark cluster (1–4 workers) to measure network shuffle and broadcast-join thresholds.
* **Full-Year Scale:** Scale the evaluation to 12+ months (35M+ rows) to observe memory spill-to-disk behavior under constrained executor RAM.
