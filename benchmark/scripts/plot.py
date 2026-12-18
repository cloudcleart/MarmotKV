#!/usr/bin/env python3
"""
Generate publication-grade benchmark visualization charts (PNG + SVG)
in the Anthropic Engineering Blog editorial style from real benchmark CSV data.

Usage:
    python3 benchmark/scripts/plot.py benchmark/results/<run_id>
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import sys
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker as ticker
import numpy as np

# Anthropic Engineering Blog editorial palette
BG_CANVAS = "#FAF9F5"
BG_CARD = "#FFFFFF"
BORDER_SUBTLE = "#E3E1D8"
GRID_COLOR = "#EAE7DF"
INK_PRIMARY = "#1F1E1C"
INK_SECONDARY = "#69645C"
INK_MUTED = "#8C867C"

ENGINE_ORDER = ["marmotkv", "fjall", "rocksdb"]
ENGINE_LABELS = {
    "marmotkv": "MarmotKV",
    "fjall": "Fjall",
    "rocksdb": "RocksDB",
}
ENGINE_COLORS = {
    "marmotkv": "#CF785A",  # Soft terracotta (spotlight / self-developed engine)
    "fjall": "#7EA38C",     # Muted sage
    "rocksdb": "#7B97AE",   # Soft slate blue
}
ENGINE_EDGES = {
    "marmotkv": "#A8593E",
    "fjall": "#5D806A",
    "rocksdb": "#5B768C",
}

WORKLOAD_ORDER = [
    "ycsb-load",
    "ycsb-a",
    "ycsb-b",
    "ycsb-c",
    "ycsb-d",
    "ycsb-e",
    "ycsb-f",
    "twitter-c52",
    "twitter-c48",
    "twitter-c12",
]
WORKLOAD_LABELS = {
    "ycsb-load": "YCSB-Load",
    "ycsb-a": "YCSB-A\n(50R/50U)",
    "ycsb-b": "YCSB-B\n(95R/5U)",
    "ycsb-c": "YCSB-C\n(100R)",
    "ycsb-d": "YCSB-D\n(95R/5I Latest)",
    "ycsb-e": "YCSB-E\n(95S/5I)",
    "ycsb-f": "YCSB-F\n(50R/50RMW)",
    "twitter-c52": "Twitter-c52\n(92R/7W/1D)",
    "twitter-c48": "Twitter-c48\n(53R/47W)",
    "twitter-c12": "Twitter-c12\n(20R/80W)",
}


def configure_style() -> None:
    plt.rcParams.update(
        {
            "figure.facecolor": BG_CANVAS,
            "axes.facecolor": BG_CARD,
            "axes.edgecolor": BORDER_SUBTLE,
            "axes.linewidth": 0.9,
            "axes.labelcolor": INK_PRIMARY,
            "axes.titlecolor": INK_PRIMARY,
            "xtick.color": INK_SECONDARY,
            "ytick.color": INK_SECONDARY,
            "text.color": INK_PRIMARY,
            "font.family": "sans-serif",
            "font.sans-serif": [
                "Helvetica Neue",
                "Helvetica",
                "Arial",
                "DejaVu Sans",
            ],
            "font.size": 10,
            "axes.titlesize": 12,
            "axes.labelsize": 10,
            "xtick.labelsize": 9.5,
            "ytick.labelsize": 9.5,
            "legend.fontsize": 9.5,
            "legend.frameon": True,
            "legend.facecolor": BG_CANVAS,
            "legend.edgecolor": BORDER_SUBTLE,
            "savefig.facecolor": BG_CANVAS,
            "savefig.edgecolor": BG_CANVAS,
            "svg.fonttype": "none",
        }
    )


def load_summary_csv(path: Path) -> List[Dict[str, str]]:
    if not path.exists():
        raise FileNotFoundError(f"summary.csv not found at {path}")
    with path.open("r", encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f))
    if not rows:
        raise ValueError(f"summary.csv is empty: {path}")

    # Guard against mixing different configuration profiles in one plot.
    profiles = {r["profile"] for r in rows}
    run_ids = {r["run_id"] for r in rows}
    if len(profiles) > 1 or len(run_ids) > 1:
        raise ValueError(
            f"Refusing to mix multiple profiles/runs in one chart: profiles={profiles}, run_ids={run_ids}"
        )

    valid_rows = [r for r in rows if r.get("validation_status") == "PASSED"]
    skipped = len(rows) - len(valid_rows)
    if skipped > 0:
        print(
            f"[warn] Excluded {skipped} row(s) with non-PASSED validation_status from plots.",
            file=sys.stderr,
        )
    if not valid_rows:
        raise ValueError("No PASSED rows found in summary.csv; cannot plot invalid data.")
    return valid_rows


def load_metadata(run_dir: Path) -> Tuple[str, str]:
    env_path = run_dir / "environment.json"
    env_desc = ""
    if env_path.exists():
        env = json.loads(env_path.read_text(encoding="utf-8"))
        cpu = env.get("cpu", "unknown CPU")
        mem = env.get("physical_memory_gib")
        mem_str = f", {mem:.0f} GiB RAM" if isinstance(mem, (int, float)) else ""
        env_desc = f"{cpu}{mem_str} · {env.get('os', '')}/{env.get('architecture', '')}"

    raw_path = run_dir / "raw.csv"
    dataset_desc = ""
    if raw_path.exists():
        with raw_path.open("r", encoding="utf-8", newline="") as f:
            raw_rows = list(csv.DictReader(f))
        if raw_rows:
            first = raw_rows[0]
            profile = first["profile"]
            unique_wls = {r["workload"] for r in raw_rows}
            unique_ns = {int(r["num_entries"]) for r in raw_rows}
            unique_vs = {int(r["value_size"]) for r in raw_rows}
            if profile == "twitter_trace" or (len(unique_ns) > 1 and len(unique_vs) > 1):
                ops = int(first["operations"])
                dataset_desc = (
                    f"profile={profile} · {len(unique_wls)} production clusters · "
                    f"{ops:,} measured ops/cluster (20% warm-in)"
                )
            else:
                n = int(first["num_entries"])
                ks = int(first["key_size"])
                vs = int(first["value_size"])
                dataset_desc = f"profile={profile} · keys={n:,} · avg {ks}B key / {vs}B value"
    return dataset_desc, env_desc


def should_use_log_scale(values: List[float]) -> bool:
    pos = [v for v in values if v > 0]
    if len(pos) < 2:
        return False
    return (max(pos) / min(pos)) >= 15.0


def fmt_compact(v: float) -> str:
    if v >= 1_000_000:
        return f"{v / 1_000_000:.2f}M"
    if v >= 10_000:
        return f"{v / 1_000:.0f}k"
    if v >= 1_000:
        return f"{v / 1_000:.1f}k"
    if v >= 100:
        return f"{v:.0f}"
    if v >= 10:
        return f"{v:.1f}"
    return f"{v:.2f}"


def save_fig(fig: plt.Figure, out_dir: Path, stem: str) -> None:
    png_path = out_dir / f"{stem}.png"
    svg_path = out_dir / f"{stem}.svg"
    fig.savefig(png_path, dpi=220, bbox_inches="tight", pad_inches=0.25)
    fig.savefig(svg_path, bbox_inches="tight", pad_inches=0.25)
    plt.close(fig)
    print(f"  wrote {png_path} and {svg_path}")


def style_axes(ax: plt.Axes) -> None:
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.spines["left"].set_color(BORDER_SUBTLE)
    ax.spines["bottom"].set_color(BORDER_SUBTLE)
    ax.yaxis.grid(True, color=GRID_COLOR, linestyle="-", linewidth=0.8, zorder=0)
    ax.set_axisbelow(True)


def plot_grouped_metric(
    lookup: Dict[Tuple[str, str], Dict[str, str]],
    workloads: List[str],
    engines: List[str],
    value_col: str,
    err_col: str,
    title: str,
    ylabel: str,
    subtitle: str,
    out_dir: Path,
    stem: str,
) -> None:
    fig, ax = plt.subplots(figsize=(11.5, 5.4))
    style_axes(ax)

    x = np.arange(len(workloads))
    n_eng = len(engines)
    width = min(0.76 / max(n_eng, 1), 0.26)

    all_vals: List[float] = []
    for wl in workloads:
        for eng in engines:
            row = lookup.get((wl, eng))
            if row:
                all_vals.append(float(row[value_col]))
    use_log = should_use_log_scale(all_vals)

    for i, eng in enumerate(engines):
        offset = (i - (n_eng - 1) / 2.0) * width
        vals = []
        errs = []
        for wl in workloads:
            row = lookup.get((wl, eng))
            if row:
                vals.append(float(row[value_col]))
                errs.append(float(row[err_col]) if int(row["valid_repetitions"]) > 1 else 0.0)
            else:
                vals.append(0.0)
                errs.append(0.0)

        bars = ax.bar(
            x + offset,
            vals,
            width=width * 0.9,
            label=ENGINE_LABELS.get(eng, eng),
            color=ENGINE_COLORS.get(eng, "#888888"),
            edgecolor=ENGINE_EDGES.get(eng, "#444444"),
            linewidth=0.8,
            zorder=3,
        )
        if any(e > 0 for e in errs):
            # Clamp lower error bars so log-scale never hits <= 0.
            lower_errs = [
                min(e, v * 0.9) if use_log and v > 0 else min(e, v)
                for v, e in zip(vals, errs)
            ]
            ax.errorbar(
                x + offset,
                vals,
                yerr=[lower_errs, errs],
                fmt="none",
                ecolor=INK_SECONDARY,
                elinewidth=0.9,
                capsize=2.5,
                zorder=4,
            )

        for bar, v, e in zip(bars, vals, errs):
            if v <= 0:
                continue
            top_v = v + e
            y_pos = top_v * 1.14 if use_log else top_v + (max(all_vals) * 0.022)
            ax.text(
                bar.get_x() + bar.get_width() / 2.0,
                y_pos,
                fmt_compact(v),
                ha="center",
                va="bottom",
                fontsize=7.8,
                color=INK_SECONDARY,
                rotation=0,
                zorder=5,
            )

    if use_log:
        ax.set_yscale("log")
        ymin = min(v for v in all_vals if v > 0) * 0.5
        ymax = max(all_vals) * 3.6
        ax.set_ylim(bottom=max(ymin, 1e-2), top=ymax)
        ylabel_final = f"{ylabel} (log scale)"
    else:
        ax.set_ylim(bottom=0, top=max(all_vals) * 1.28 if all_vals else 1.0)
        if all_vals and max(all_vals) >= 10_000:
            ax.yaxis.set_major_formatter(
                ticker.FuncFormatter(lambda val, _: "0" if val == 0 else fmt_compact(val))
            )
        ylabel_final = ylabel

    ax.set_xticks(x)
    ax.set_xticklabels([WORKLOAD_LABELS.get(w, w) for w in workloads], fontsize=10)
    ax.set_ylabel(ylabel_final)
    ax.legend(loc="upper right", ncol=len(engines), frameon=True)

    fig.suptitle(title, x=0.06, y=0.98, ha="left", fontsize=14, fontweight="bold", color=INK_PRIMARY)
    ax.set_title(subtitle, loc="left", fontsize=9.5, color=INK_SECONDARY, pad=12)

    save_fig(fig, out_dir, stem)


def plot_latency_quantiles(
    lookup: Dict[Tuple[str, str], Dict[str, str]],
    workloads: List[str],
    engines: List[str],
    subtitle: str,
    out_dir: Path,
) -> None:
    ncols = min(3, len(workloads))
    nrows = math.ceil(len(workloads) / ncols)
    fig_h = max(5.4, 4.1 * nrows)
    fig, axes = plt.subplots(nrows, ncols, figsize=(12.2, fig_h), squeeze=False)

    quantiles = [
        ("p50_us_median", "P50"),
        ("p95_us_median", "P95"),
        ("p99_us_median", "P99"),
    ]
    qx = np.arange(len(quantiles))
    n_eng = len(engines)
    width = min(0.76 / max(n_eng, 1), 0.25)

    for idx, wl in enumerate(workloads):
        ax = axes[idx // ncols][idx % ncols]
        style_axes(ax)
        wl_vals = []
        for i, eng in enumerate(engines):
            row = lookup.get((wl, eng))
            vals = [float(row[col]) if row else 0.0 for col, _ in quantiles]
            wl_vals.extend(v for v in vals if v > 0)
            offset = (i - (n_eng - 1) / 2.0) * width
            bars = ax.bar(
                qx + offset,
                vals,
                width=width * 0.9,
                label=ENGINE_LABELS.get(eng, eng),
                color=ENGINE_COLORS.get(eng, "#888888"),
                edgecolor=ENGINE_EDGES.get(eng, "#444444"),
                linewidth=0.7,
                zorder=3,
            )
            for bar, v in zip(bars, vals):
                if v <= 0:
                    continue
                ax.text(
                    bar.get_x() + bar.get_width() / 2.0,
                    v * 1.15,
                    fmt_compact(v),
                    ha="center",
                    va="bottom",
                    fontsize=7.2,
                    color=INK_SECONDARY,
                )

        ax.set_yscale("log")
        if wl_vals:
            ax.set_ylim(bottom=max(min(wl_vals) * 0.45, 0.05), top=max(wl_vals) * 3.2)
        ax.set_xticks(qx)
        ax.set_xticklabels([label for _, label in quantiles])
        ax.set_title(WORKLOAD_LABELS.get(wl, wl), loc="left", fontsize=11, fontweight="semibold")
        if idx % ncols == 0:
            ax.set_ylabel("Latency (µs, log scale)")

    # Hide unused subplot panels.
    for idx in range(len(workloads), nrows * ncols):
        axes[idx // ncols][idx % ncols].axis("off")

    title_y = 1.0 - (0.14 / fig_h)
    subtitle_y = 1.0 - (0.46 / fig_h)
    top_rect = 1.0 - (0.88 / fig_h)
    handles, labels = axes[0][0].get_legend_handles_labels()
    fig.legend(
        handles,
        labels,
        loc="upper right",
        bbox_to_anchor=(0.98, title_y + 0.01),
        ncol=len(engines),
        frameon=True,
    )
    fig.suptitle(
        "Operation Latency Distribution (P50 / P95 / P99, Median Across Repetitions)",
        x=0.05,
        y=title_y,
        ha="left",
        fontsize=14,
        fontweight="bold",
        color=INK_PRIMARY,
    )
    fig.text(
        0.05,
        subtitle_y,
        f"{subtitle} · Lower is better",
        fontsize=9.5,
        color=INK_SECONDARY,
    )
    fig.tight_layout(rect=[0.0, 0.0, 1.0, top_rect])
    save_fig(fig, out_dir, "03_latency_quantiles")


def plot_relative_vs_baseline(
    lookup: Dict[Tuple[str, str], Dict[str, str]],
    workloads: List[str],
    baseline_engine: str,
    subtitle: str,
    out_dir: Path,
    stem: str,
) -> bool:
    baseline_label = ENGINE_LABELS.get(baseline_engine, baseline_engine)
    paired_wls = [
        wl
        for wl in workloads
        if (wl, "marmotkv") in lookup and (wl, baseline_engine) in lookup
    ]
    if not paired_wls:
        print(f"  [skip] Cannot build {stem}: missing marmotkv or {baseline_engine} data.")
        return False

    ops_ratios = []
    p99_ratios = []
    for wl in paired_wls:
        m = lookup[(wl, "marmotkv")]
        b = lookup[(wl, baseline_engine)]
        m_ops = float(m["ops_median"])
        b_ops = float(b["ops_median"])
        m_p99 = float(m["p99_us_median"])
        b_p99 = float(b["p99_us_median"])
        ops_ratios.append(m_ops / b_ops if b_ops > 0 else 0.0)
        p99_ratios.append(m_p99 / b_p99 if b_p99 > 0 else 0.0)

    fig, (ax_ops, ax_lat) = plt.subplots(1, 2, figsize=(12.2, 4.9))
    y = np.arange(len(paired_wls))

    # Left panel: Throughput ratio (MarmotKV / Baseline) -> Higher is better (> 1.0x faster)
    style_axes(ax_ops)
    ax_ops.yaxis.grid(False)
    ax_ops.xaxis.grid(True, color=GRID_COLOR, linestyle="-", linewidth=0.8, zorder=0)
    ops_colors = [
        ENGINE_COLORS["marmotkv"] if r >= 1.0 else "#C99A7E" for r in ops_ratios
    ]
    bars_ops = ax_ops.barh(
        y,
        ops_ratios,
        height=0.55,
        color=ops_colors,
        edgecolor=ENGINE_EDGES["marmotkv"],
        linewidth=0.8,
        zorder=3,
    )
    ax_ops.axvline(1.0, color=INK_PRIMARY, linestyle="--", linewidth=1.1, zorder=4)
    label_bbox = dict(boxstyle="round,pad=0.12", facecolor=BG_CARD, edgecolor="none", alpha=0.92)
    if should_use_log_scale(ops_ratios + [1.0]):
        ax_ops.set_xscale("log")
        ax_ops.set_xlim(left=max(min(ops_ratios + [0.5]) * 0.5, 0.01), right=max(ops_ratios + [1.5]) * 2.6)
        for bar, r in zip(bars_ops, ops_ratios):
            ax_ops.text(
                r * 1.12,
                bar.get_y() + bar.get_height() / 2.0,
                f"{r:.2f}×",
                va="center",
                ha="left",
                fontsize=9,
                color=INK_PRIMARY,
                fontweight="medium",
                bbox=label_bbox,
                zorder=6,
            )
    else:
        xmax = max(ops_ratios + [1.2]) * 1.28
        ax_ops.set_xlim(left=0, right=xmax)
        for bar, r in zip(bars_ops, ops_ratios):
            ax_ops.text(
                r + xmax * 0.02,
                bar.get_y() + bar.get_height() / 2.0,
                f"{r:.2f}×",
                va="center",
                ha="left",
                fontsize=9,
                color=INK_PRIMARY,
                fontweight="medium",
                bbox=label_bbox,
                zorder=6,
            )
    ax_ops.set_yticks(y)
    ax_ops.set_yticklabels([WORKLOAD_LABELS.get(w, w) for w in paired_wls])
    ax_ops.invert_yaxis()
    ax_ops.set_xlabel(f"OPS Ratio = MarmotKV / {baseline_label}")
    ax_ops.set_title(
        f"Throughput Ratio (> 1.0× = MarmotKV faster)",
        loc="left",
        fontsize=10.5,
        fontweight="semibold",
    )

    # Right panel: P99 Latency ratio (MarmotKV P99 / Baseline P99) -> Lower is better (< 1.0x faster)
    style_axes(ax_lat)
    ax_lat.yaxis.grid(False)
    ax_lat.xaxis.grid(True, color=GRID_COLOR, linestyle="-", linewidth=0.8, zorder=0)
    lat_colors = [
        ENGINE_COLORS["fjall"] if r <= 1.0 else "#D68A74" for r in p99_ratios
    ]
    bars_lat = ax_lat.barh(
        y,
        p99_ratios,
        height=0.55,
        color=lat_colors,
        edgecolor=INK_SECONDARY,
        linewidth=0.8,
        zorder=3,
    )
    ax_lat.axvline(1.0, color=INK_PRIMARY, linestyle="--", linewidth=1.1, zorder=4)
    if should_use_log_scale(p99_ratios + [1.0]):
        ax_lat.set_xscale("log")
        ax_lat.set_xlim(left=max(min(p99_ratios + [0.5]) * 0.5, 0.01), right=max(p99_ratios + [1.5]) * 3.0)
        for bar, r in zip(bars_lat, p99_ratios):
            ax_lat.text(
                r * 1.12,
                bar.get_y() + bar.get_height() / 2.0,
                f"{r:.2f}×",
                va="center",
                ha="left",
                fontsize=9,
                color=INK_PRIMARY,
                fontweight="medium",
                bbox=label_bbox,
                zorder=6,
            )
    else:
        xmax = max(p99_ratios + [1.2]) * 1.28
        ax_lat.set_xlim(left=0, right=xmax)
        for bar, r in zip(bars_lat, p99_ratios):
            ax_lat.text(
                r + xmax * 0.02,
                bar.get_y() + bar.get_height() / 2.0,
                f"{r:.2f}×",
                va="center",
                ha="left",
                fontsize=9,
                color=INK_PRIMARY,
                fontweight="medium",
                bbox=label_bbox,
                zorder=6,
            )
    ax_lat.set_yticks(y)
    ax_lat.set_yticklabels([WORKLOAD_LABELS.get(w, w) for w in paired_wls])
    ax_lat.invert_yaxis()
    ax_lat.set_xlabel(f"P99 Ratio = MarmotKV P99 / {baseline_label} P99")
    ax_lat.set_title(
        f"P99 Latency Ratio (< 1.0× = MarmotKV lower tail latency)",
        loc="left",
        fontsize=10.5,
        fontweight="semibold",
    )

    fig.suptitle(
        f"MarmotKV Relative Performance vs {baseline_label}",
        x=0.05,
        y=0.99,
        ha="left",
        fontsize=14,
        fontweight="bold",
        color=INK_PRIMARY,
    )
    fig.text(
        0.05,
        0.935,
        f"{subtitle} · Dashed line = 1.0× ({baseline_label} parity)",
        fontsize=9.5,
        color=INK_SECONDARY,
    )
    fig.tight_layout(rect=[0.0, 0.0, 1.0, 0.90])
    save_fig(fig, out_dir, stem)
    return True


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Plot storage engine benchmark results from summary.csv"
    )
    parser.add_argument(
        "run_dir",
        type=Path,
        help="Path to benchmark/results/<run_id> directory containing summary.csv",
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=None,
        help="Optional output directory for charts (defaults to <run_dir>/charts)",
    )
    args = parser.parse_args()

    configure_style()
    run_dir: Path = args.run_dir
    out_dir: Path = args.out_dir if args.out_dir is not None else run_dir / "charts"
    out_dir.mkdir(parents=True, exist_ok=True)

    rows = load_summary_csv(run_dir / "summary.csv")
    dataset_desc, env_desc = load_metadata(run_dir)
    reps = max(int(r["valid_repetitions"]) for r in rows)
    run_id = rows[0]["run_id"]
    subtitle = f"{dataset_desc} · reps={reps} · {env_desc}".strip(" ·")

    lookup: Dict[Tuple[str, str], Dict[str, str]] = {}
    present_wls = set()
    present_engs = set()
    for r in rows:
        wl = r["workload"]
        eng = r["engine"]
        lookup[(wl, eng)] = r
        present_wls.add(wl)
        present_engs.add(eng)

    workloads = [w for w in WORKLOAD_ORDER if w in present_wls] + sorted(
        present_wls - set(WORKLOAD_ORDER)
    )
    engines = [e for e in ENGINE_ORDER if e in present_engs] + sorted(
        present_engs - set(ENGINE_ORDER)
    )

    print(f"Generating charts for run '{run_id}' into {out_dir}...")
    plot_grouped_metric(
        lookup=lookup,
        workloads=workloads,
        engines=engines,
        value_col="ops_median",
        err_col="ops_stddev",
        title="Storage Engine Throughput by Workload (OPS)",
        ylabel="Operations / sec (OPS)",
        subtitle=f"{subtitle} · Higher is better (median across repetitions, ±1σ error bars)",
        out_dir=out_dir,
        stem="01_throughput_ops",
    )

    plot_grouped_metric(
        lookup=lookup,
        workloads=workloads,
        engines=engines,
        value_col="mb_s_median",
        err_col="mb_s_stddev",
        title="Logical Data Bandwidth by Workload (MB/s)",
        ylabel="Logical Bandwidth (MB/s)",
        subtitle=f"{subtitle} · Higher is better (1 MB = 1,000,000 bytes)",
        out_dir=out_dir,
        stem="02_bandwidth_mbs",
    )

    plot_latency_quantiles(
        lookup=lookup,
        workloads=workloads,
        engines=engines,
        subtitle=subtitle,
        out_dir=out_dir,
    )

    plot_relative_vs_baseline(
        lookup=lookup,
        workloads=workloads,
        baseline_engine="fjall",
        subtitle=subtitle,
        out_dir=out_dir,
        stem="04_relative_vs_fjall",
    )

    plot_relative_vs_baseline(
        lookup=lookup,
        workloads=workloads,
        baseline_engine="rocksdb",
        subtitle=subtitle,
        out_dir=out_dir,
        stem="05_relative_vs_rocksdb",
    )

    print("Done.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
