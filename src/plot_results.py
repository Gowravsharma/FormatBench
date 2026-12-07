"""Generate publication-style plots from FormatBench CSV results."""

import argparse
from pathlib import Path

import matplotlib.pyplot as plt
import matplotlib.ticker as ticker
import pandas as pd
import seaborn as sns


FORMAT_LABELS = {
    "csv": "CSV",
    "parquet": "Parquet",
    "orc": "ORC",
    "parquet_partitioned": "Parquet (Daily Part.)",
}

QUERY_LABELS = {
    "Q1_Scan_Filter": "Q1: Scan & Filter",
    "Q2_GroupBy_Hourly": "Q2: Hourly Group-By",
    "Q3_Star_Join": "Q3: Star-Schema Join",
    "Q4_Window_TopN": "Q4: 7-Day Window Top-N",
}


def setup_style() -> None:
    sns.set_theme(style="whitegrid", context="paper", font_scale=1.1)
    plt.rcParams["figure.dpi"] = 220
    plt.rcParams["savefig.bbox"] = "tight"
    plt.rcParams["axes.edgecolor"] = "#cccccc"
    plt.rcParams["axes.linewidth"] = 0.8


def plot_storage_footprint(storage_df: pd.DataFrame, out_dir: Path) -> None:
    sub = storage_df.copy()
    sub["Format"] = sub["format"].map(FORMAT_LABELS)
    sub["Slice"] = sub["slice"].map({"1m": "1 Month (2.96M rows)", "3m": "3 Months (9.55M rows)"})

    fig, ax = plt.subplots(figsize=(7.6, 4.2))
    sns.barplot(
        data=sub,
        x="Format",
        y="size_mb",
        hue="Slice",
        palette=["#7aa6c2", "#1f4e78"],
        ax=ax,
    )
    ax.set_title("On-Disk Storage Footprint Across Layouts and Dataset Slices", pad=12, fontweight="bold")
    ax.set_xlabel("")
    ax.set_ylabel("Disk Footprint (MB)")
    ax.set_ylim(0, sub["size_mb"].max() * 1.16)
    for container in ax.containers:
        ax.bar_label(container, fmt="%.1f", padding=3, fontsize=8.5)
    ax.legend(title="Dataset Slice", frameon=True, loc="upper right")
    fig.savefig(out_dir / "fig1_storage_footprint.png")
    plt.close(fig)


def plot_query_latency(query_df: pd.DataFrame, out_dir: Path) -> None:
    latest_slice = query_df["slice"].iloc[-1]
    sub = query_df[query_df["slice"] == latest_slice].copy()
    sub["Format"] = sub["format"].map(FORMAT_LABELS)
    sub["Query"] = sub["query"].map(QUERY_LABELS)

    col_only = sub[sub["format"] != "csv"].copy()

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12.2, 4.6), gridspec_kw={"width_ratios": [1.0, 1.05]})

    palette_all = {
        "CSV": "#c44e52",
        "Parquet": "#2b5c8f",
        "ORC": "#2a9d8f",
        "Parquet (Daily Part.)": "#e9a825",
    }

    sns.barplot(data=sub, x="Query", y="mean_sec", hue="Format", palette=palette_all, ax=ax1)
    ax1.set_title("(a) All Formats vs. CSV Baseline (3m, 9.55M rows)", fontweight="bold", pad=10)
    ax1.set_xlabel("")
    ax1.set_ylabel("Mean Execution Time (s)")
    ax1.set_ylim(0, sub["mean_sec"].max() * 1.15)
    ax1.tick_params(axis="x", rotation=15)
    ax1.legend_.remove()

    sns.barplot(
        data=col_only,
        x="Query",
        y="mean_sec",
        hue="Format",
        palette={k: v for k, v in palette_all.items() if k != "CSV"},
        ax=ax2,
    )
    ax2.set_title("(b) Zoomed View: Columnar Layouts Only (0–6s)", fontweight="bold", pad=10)
    ax2.set_xlabel("")
    ax2.set_ylabel("Mean Execution Time (s)")
    ax2.set_ylim(0, col_only["mean_sec"].max() * 1.25)
    ax2.tick_params(axis="x", rotation=15)
    for container in ax2.containers:
        ax2.bar_label(container, fmt="%.2f", padding=2, fontsize=7.5)
    ax2.legend_.remove()

    handles, labels = ax1.get_legend_handles_labels()
    fig.legend(
        handles,
        labels,
        loc="upper center",
        bbox_to_anchor=(0.5, 1.04),
        ncol=4,
        frameon=True,
        title="Storage Layout",
    )
    fig.tight_layout(rect=[0, 0, 1, 0.90])
    fig.savefig(out_dir / "fig2_query_latency_by_format.png")
    plt.close(fig)


def plot_scaling(query_df: pd.DataFrame, out_dir: Path) -> None:
    if query_df["slice"].nunique() < 2:
        return

    sub_all = query_df.copy()
    sub_all["Format"] = sub_all["format"].map(FORMAT_LABELS)
    sub_all["rows_m"] = sub_all["rows"] / 1e6

    palette_all = {
        "CSV": "#c44e52",
        "Parquet": "#2b5c8f",
        "ORC": "#2a9d8f",
        "Parquet (Daily Part.)": "#e9a825",
    }

    fig, axes = plt.subplots(1, 2, figsize=(11.2, 4.3), sharey=False)
    for ax, q_key in zip(axes, ["Q1_Scan_Filter", "Q3_Star_Join"]):
        sub = sub_all[sub_all["query"] == q_key].sort_values("rows_m")
        sns.lineplot(
            data=sub,
            x="rows_m",
            y="mean_sec",
            hue="Format",
            palette=palette_all,
            marker="o",
            markersize=7,
            linewidth=2.3,
            ax=ax,
        )
        ax.set_title(f"Scaling: {QUERY_LABELS[q_key]}", fontweight="bold", pad=10)
        ax.set_xlabel("Dataset Volume (Million Rows)")
        ax.set_ylabel("Mean Execution Time (s)")
        ax.set_xticks([2.96, 9.55])
        ax.set_xticklabels(["2.96M (1m)", "9.55M (3m)"])
        ax.set_ylim(0, sub["mean_sec"].max() * 1.12)
        ax.legend_.remove()

    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(
        handles,
        labels,
        loc="upper center",
        bbox_to_anchor=(0.5, 1.04),
        ncol=4,
        frameon=True,
        title="Storage Layout",
    )
    fig.tight_layout(rect=[0, 0, 1, 0.90])
    fig.savefig(out_dir / "fig3_scaling_curves.png")
    plt.close(fig)


def plot_aqe_ablation(ablation_df: pd.DataFrame, out_dir: Path) -> None:
    df = ablation_df.copy()
    df["AQE"] = df["aqe_enabled"].map({True: "AQE Enabled", False: "AQE Disabled"})
    df["Parts"] = df["shuffle_partitions"].astype(str)

    fig, axes = plt.subplots(1, 2, figsize=(11.0, 4.2), sharey=True)
    for ax, q_key in zip(axes, ["Q2_GroupBy_Hourly", "Q3_Star_Join"]):
        sub = df[df["query"] == q_key]
        sns.barplot(
            data=sub,
            x="Parts",
            y="mean_sec",
            hue="AQE",
            palette={"AQE Disabled": "#8da0cb", "AQE Enabled": "#2a9d8f"},
            errorbar=None,
            ax=ax,
        )
        ax.set_title(f"{QUERY_LABELS[q_key]}", fontweight="bold", pad=10)
        ax.set_xlabel("spark.sql.shuffle.partitions")
        ax.set_ylabel("Mean Execution Time (s)")
        ax.set_ylim(0, df["mean_sec"].max() * 1.22)
        for container in ax.containers:
            ax.bar_label(container, fmt="%.2fs", padding=3, fontsize=8.5)
        ax.legend_.remove()

    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(
        handles,
        labels,
        loc="upper center",
        bbox_to_anchor=(0.5, 1.04),
        ncol=2,
        frameon=True,
        title="Adaptive Query Execution (3m Parquet)",
    )
    fig.tight_layout(rect=[0, 0, 1, 0.89])
    fig.savefig(out_dir / "fig4_aqe_shuffle_ablation.png")
    plt.close(fig)


def main() -> None:
    parser = argparse.ArgumentParser(description="Plot FormatBench results.")
    parser.add_argument("--results-dir", type=Path, default=Path("results"))
    args = parser.parse_args()

    setup_style()
    plots_dir = args.results_dir / "plots"
    plots_dir.mkdir(parents=True, exist_ok=True)

    storage_df = pd.read_csv(args.results_dir / "storage_footprint.csv")
    query_df = pd.read_csv(args.results_dir / "query_benchmarks.csv")
    ablation_df = pd.read_csv(args.results_dir / "aqe_ablation.csv")

    plot_storage_footprint(storage_df, plots_dir)
    plot_query_latency(query_df, plots_dir)
    plot_scaling(query_df, plots_dir)
    plot_aqe_ablation(ablation_df, plots_dir)
    print(f"Saved plots to {plots_dir}")


if __name__ == "__main__":
    main()
