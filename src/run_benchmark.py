"""FormatBench: PySpark benchmark for file formats, partitioning, AQE, and scaling."""

import argparse
import os
import shutil
import statistics
import time
from pathlib import Path
from typing import Callable, Dict, List

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.dataset as ds
import pyarrow.orc as paorc
import pyarrow.parquet as pq
import tzdata
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

os.environ.setdefault("TZDIR", os.path.join(os.path.dirname(tzdata.__file__), "zoneinfo"))

_LOCAL_HADOOP = Path(__file__).resolve().parent.parent / "hadoop"
if (_LOCAL_HADOOP / "bin" / "hadoop.dll").exists():
    os.environ["HADOOP_HOME"] = str(_LOCAL_HADOOP)
    os.environ["hadoop.home.dir"] = str(_LOCAL_HADOOP)
    os.environ["PATH"] = str(_LOCAL_HADOOP / "bin") + os.pathsep + os.environ.get("PATH", "")


def get_dir_size_mb(path: Path) -> float:
    """Return total size of all files under path in megabytes (decimal MB)."""
    total_bytes = sum(f.stat().st_size for f in path.rglob("*") if f.is_file())
    return total_bytes / 1e6


def build_spark(shuffle_partitions: int = 64, aqe_enabled: bool = True) -> SparkSession:
    """Create or reconfigure a local[*] SparkSession."""
    return (
        SparkSession.builder.appName("FormatBench")
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.adaptive.enabled", str(aqe_enabled).lower())
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.orc.compression.codec", "snappy")
        .getOrCreate()
    )


COLS = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "tip_amount",
    "total_amount",
]


def materialize_formats(
    raw_files: List[Path],
    work_dir: Path,
    slice_label: str,
) -> Dict[str, dict]:
    """Read raw Parquet files via PyArrow and write CSV, Parquet, ORC, and partitioned Parquet."""
    tables = []
    for p in raw_files:
        t = pq.read_table(p, columns=COLS)
        # Drop rows with nulls in key benchmark columns and keep valid 2024 dates
        valid = pc.and_(
            pc.and_(pc.is_valid(t["tpep_pickup_datetime"]), pc.is_valid(t["PULocationID"])),
            pc.and_(pc.is_valid(t["DOLocationID"]), pc.is_valid(t["total_amount"])),
        )
        t = t.filter(valid)
        pickup_date = t["tpep_pickup_datetime"].cast(pa.date32())
        t = t.append_column("pickup_date", pickup_date)
        year_ok = pc.and_(
            pc.greater_equal(t["pickup_date"], pa.scalar(pd.Timestamp("2024-01-01").date(), type=pa.date32())),
            pc.less(t["pickup_date"], pa.scalar(pd.Timestamp("2025-01-01").date(), type=pa.date32())),
        )
        tables.append(t.filter(year_ok))

    table = pa.concat_tables(tables)
    row_count = table.num_rows
    layouts = {}

    def write_csv(tbl: pa.Table, out: Path) -> None:
        out.mkdir(parents=True, exist_ok=True)
        pacsv.write_csv(tbl, str(out / "data.csv"))

    def write_parquet(tbl: pa.Table, out: Path) -> None:
        out.mkdir(parents=True, exist_ok=True)
        pq.write_table(tbl, str(out / "data.parquet"), compression="snappy")

    def write_orc(tbl: pa.Table, out: Path) -> None:
        out.mkdir(parents=True, exist_ok=True)
        paorc.write_table(tbl, str(out / "data.orc"))

    def write_parquet_part(tbl: pa.Table, out: Path) -> None:
        out.mkdir(parents=True, exist_ok=True)
        ds.write_dataset(
            tbl,
            str(out),
            format="parquet",
            partitioning=["pickup_date"],
            partitioning_flavor="hive",
            existing_data_behavior="overwrite_or_ignore",
        )

    specs = [
        ("csv", write_csv),
        ("parquet", write_parquet),
        ("orc", write_orc),
        ("parquet_partitioned", write_parquet_part),
    ]

    for fmt_name, writer in specs:
        out_path = work_dir / slice_label / fmt_name
        if out_path.exists():
            shutil.rmtree(out_path)
        out_path.parent.mkdir(parents=True, exist_ok=True)

        t0 = time.perf_counter()
        writer(table, out_path)
        write_sec = time.perf_counter() - t0
        size_mb = get_dir_size_mb(out_path)
        layouts[fmt_name] = {
            "slice": slice_label,
            "rows": row_count,
            "format": fmt_name,
            "size_mb": round(size_mb, 2),
            "write_sec": round(write_sec, 3),
            "path": str(out_path),
        }
        print(f"  [materialize] {slice_label} | {fmt_name}: {size_mb:.1f} MB in {write_sec:.2f}s")

    return layouts


def read_layout(spark: SparkSession, fmt_name: str, path: str) -> DataFrame:
    """Read a materialized dataset back into a Spark DataFrame."""
    if fmt_name == "csv":
        return (
            spark.read.option("header", "true")
            .option("inferSchema", "true")
            .csv(path)
        )
    if fmt_name == "orc":
        return spark.read.orc(path)
    return spark.read.parquet(path)


def build_queries(zones_df: DataFrame, window_start: str, window_end: str) -> Dict[str, Callable[[DataFrame], DataFrame]]:
    """Return the 4 benchmark analytical queries."""

    def q1_scan_filter(df: DataFrame) -> DataFrame:
        return df.filter(F.col("trip_distance") > 5.0).agg(
            F.count("*").alias("trip_count"),
            F.sum("total_amount").alias("total_revenue"),
            F.avg("fare_amount").alias("avg_fare"),
        )

    def q2_groupby_hourly(df: DataFrame) -> DataFrame:
        return (
            df.withColumn("pickup_hour", F.hour("tpep_pickup_datetime"))
            .filter(F.col("fare_amount") > 0)
            .groupBy("pickup_hour", "payment_type")
            .agg(
                F.count("*").alias("trips"),
                F.avg(F.col("tip_amount") / F.col("fare_amount")).alias("avg_tip_ratio"),
            )
        )

    def q3_star_join(df: DataFrame) -> DataFrame:
        pu = zones_df.select(
            F.col("LocationID").alias("PULocationID"),
            F.col("Borough").alias("PU_Borough"),
        )
        do = zones_df.select(
            F.col("LocationID").alias("DOLocationID"),
            F.col("Borough").alias("DO_Borough"),
        )
        return (
            df.join(pu, on="PULocationID", how="inner")
            .join(do, on="DOLocationID", how="inner")
            .groupBy("PU_Borough", "DO_Borough")
            .agg(F.count("*").alias("trips"), F.sum("total_amount").alias("revenue"))
            .orderBy(F.desc("trips"))
            .limit(15)
        )

    def q4_selective_window(df: DataFrame) -> DataFrame:
        return (
            df.filter(
                (F.col("pickup_date") >= F.lit(window_start))
                & (F.col("pickup_date") <= F.lit(window_end))
            )
            .groupBy("PULocationID")
            .agg(F.sum("total_amount").alias("revenue"), F.count("*").alias("trips"))
            .orderBy(F.desc("revenue"))
            .limit(10)
        )

    return {
        "Q1_Scan_Filter": q1_scan_filter,
        "Q2_GroupBy_Hourly": q2_groupby_hourly,
        "Q3_Star_Join": q3_star_join,
        "Q4_Window_TopN": q4_selective_window,
    }


def time_query(
    spark: SparkSession,
    fmt_name: str,
    path: str,
    query_fn: Callable[[DataFrame], DataFrame],
    repeats: int = 3,
) -> Dict[str, float]:
    """Run 1 warm-up + N timed executions of a query and return mean/std seconds."""
    spark.catalog.clearCache()
    # Warm-up
    _ = query_fn(read_layout(spark, fmt_name, path)).collect()

    times: List[float] = []
    for _ in range(repeats):
        spark.catalog.clearCache()
        t0 = time.perf_counter()
        _ = query_fn(read_layout(spark, fmt_name, path)).collect()
        times.append(time.perf_counter() - t0)

    return {
        "mean_sec": round(statistics.mean(times), 4),
        "std_sec": round(statistics.stdev(times) if len(times) > 1 else 0.0, 4),
        "min_sec": round(min(times), 4),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Run FormatBench PySpark benchmarks.")
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--work-dir", type=Path, default=Path("data/work"))
    parser.add_argument("--out-dir", type=Path, default=Path("results"))
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()

    args.out_dir.mkdir(parents=True, exist_ok=True)
    parquet_files = sorted(args.raw_dir.glob("yellow_tripdata_*.parquet"))
    if not parquet_files:
        raise FileNotFoundError(f"No yellow_tripdata_*.parquet files found in {args.raw_dir}")

    zones_path = args.raw_dir / "taxi_zone_lookup.csv"
    spark = build_spark(shuffle_partitions=64, aqe_enabled=True)
    spark.sparkContext.setLogLevel("WARN")

    zones_df = spark.read.option("header", "true").option("inferSchema", "true").csv(str(zones_path))
    queries = build_queries(zones_df, window_start="2024-01-08", window_end="2024-01-14")

    # Define scaling slices based on available monthly files (e.g. 1m, 3m, 6m)
    slice_counts = sorted(set([1, len(parquet_files)]))
    if len(parquet_files) >= 3 and 3 not in slice_counts:
        slice_counts.append(3)
    slice_counts = sorted(slice_counts)

    storage_rows = []
    query_rows = []

    for n_months in slice_counts:
        slice_label = f"{n_months}m"
        print(f"\n=== Slice: {slice_label} ({n_months} month(s)) ===")
        layouts = materialize_formats(parquet_files[:n_months], args.work_dir, slice_label)

        for meta in layouts.values():
            storage_rows.append({k: v for k, v in meta.items() if k != "path"})

        for fmt_name, meta in layouts.items():
            for q_name, q_fn in queries.items():
                stats = time_query(spark, fmt_name, meta["path"], q_fn, repeats=args.repeats)
                print(f"  [query] {slice_label} | {fmt_name:19s} | {q_name:18s} -> {stats['mean_sec']:.3f}s")
                query_rows.append(
                    {
                        "slice": slice_label,
                        "rows": meta["rows"],
                        "format": fmt_name,
                        "query": q_name,
                        **stats,
                    }
                )

    # AQE & Shuffle Partitions Ablation on the largest slice (Parquet)
    largest_label = f"{slice_counts[-1]}m"
    largest_parquet = str(args.work_dir / largest_label / "parquet")
    ablation_rows = []
    print(f"\n=== AQE & Shuffle Partition Ablation ({largest_label} Parquet) ===")
    for aqe in [False, True]:
        for parts in [16, 64, 200]:
            spark.conf.set("spark.sql.adaptive.enabled", str(aqe).lower())
            spark.conf.set("spark.sql.shuffle.partitions", str(parts))
            for q_name in ["Q2_GroupBy_Hourly", "Q3_Star_Join"]:
                stats = time_query(spark, "parquet", largest_parquet, queries[q_name], repeats=args.repeats)
                print(f"  [ablation] aqe={str(aqe):5s} | parts={parts:3d} | {q_name} -> {stats['mean_sec']:.3f}s")
                ablation_rows.append(
                    {
                        "slice": largest_label,
                        "aqe_enabled": aqe,
                        "shuffle_partitions": parts,
                        "query": q_name,
                        **stats,
                    }
                )

    pd.DataFrame(storage_rows).to_csv(args.out_dir / "storage_footprint.csv", index=False)
    pd.DataFrame(query_rows).to_csv(args.out_dir / "query_benchmarks.csv", index=False)
    pd.DataFrame(ablation_rows).to_csv(args.out_dir / "aqe_ablation.csv", index=False)
    spark.stop()
    print(f"\nSaved benchmark CSVs to {args.out_dir}")


if __name__ == "__main__":
    main()
