# FormatBench: Storage Format, Partitioning & Query Optimization Benchmark

Empirical Big Data Analytics (BDA) project evaluating **CSV vs. Parquet vs. ORC**, **date-partitioned layouts**, and **Adaptive Query Execution (AQE)** in Apache Spark (`local[*]`) using NYC TLC Yellow Taxi Trip Records.

## Setup (Windows / `.venv`)

1. Ensure **Java 11 or 17 (JDK)** is installed and `JAVA_HOME` is set (required by PySpark).
2. Activate `.venv`:
   ```powershell
   .\.venv\Scripts\activate
   ```
3. Install dependencies (if not already installed):
   ```powershell
   uv pip install -r requirements.txt
   ```

## Run End-to-End

1. Download 3 months of NYC TLC Yellow Taxi data (~9M rows) + Zone Lookup:
   ```powershell
   .\.venv\Scripts\python.exe src\download_data.py --year 2024 --months 1 2 3
   ```
2. Run the PySpark benchmarks (generates `results/*.csv`):
   ```powershell
   .\.venv\Scripts\python.exe src\run_benchmark.py
   ```
3. Generate plots in `results/plots/`:
   ```powershell
   .\.venv\Scripts\python.exe src\plot_results.py
   ```
