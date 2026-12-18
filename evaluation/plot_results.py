"""Generate EscalAlert evaluation figures from saved experimental CSVs.

Run from any directory:
    python evaluation/plot_results.py

The plots reproduce previously measured results; they do not run Spark.
Input CSVs are never modified.
"""

import argparse
import csv
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter, MaxNLocator


ROOT = Path(__file__).resolve().parent
EXACT = "#0072B2"
HLL = "#D55E00"
NEUTRAL = "#667085"
TEAL = "#00876C"

plt.rcParams.update({
    "font.family": "DejaVu Sans",
    "font.size": 10,
    "axes.titlesize": 11,
    "axes.labelsize": 10,
    "xtick.labelsize": 9,
    "ytick.labelsize": 9,
    "legend.fontsize": 9,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "pdf.fonttype": 42,
    "ps.fonttype": 42,
    "savefig.dpi": 300,
})


def read_csv(root, filename):
    path = root / filename
    with path.open(encoding="utf-8-sig", newline="") as infile:
        rows = list(csv.DictReader(infile))
    if not rows:
        raise ValueError(f"No data rows in {path}")
    return rows


def number(row, name):
    return float(row[name])


def keyed(rows, field):
    return {row[field]: row for row in rows}


def grid(ax):
    ax.set_axisbelow(True)
    ax.grid(axis="y", color="#D8DDE4", alpha=0.8, linewidth=0.6)


def bar_labels(ax, bars, fmt=".2f"):
    ax.bar_label(bars, labels=[format(b.get_height(), fmt) for b in bars],
                 padding=3, fontsize=9)


def save(fig, out, name):
    for suffix in ("png", "pdf"):
        path = out / f"{name}.{suffix}"
        fig.savefig(path, bbox_inches="tight", pad_inches=0.12)
        print(f"Saved {path}")
    plt.close(fig)


def regional_accuracy_runtime(results, out):
    acc = keyed(read_csv(results, "hll_accuracy_summary.csv"), "Method")
    times = keyed(read_csv(results, "hll_runtime_summary.csv"), "method")
    methods = ["HLL 10%", "HLL 5%", "HLL 2%"]
    stages = ["Exact", *methods]
    errors = [number(acc[m], "Mean_Error_Pct") for m in methods]
    avg = [number(times[m], "avg_ms") for m in stages]
    lo = [a - number(times[m], "min_ms") for m, a in zip(stages, avg)]
    hi = [number(times[m], "max_ms") - a for m, a in zip(stages, avg)]

    fig, (a, b) = plt.subplots(1, 2, figsize=(7.2, 3.1), layout="constrained")
    bars = a.bar(["10%", "5%", "2%"], errors, color=HLL, width=0.57)
    bar_labels(a, bars, ".3f")
    a.set(title="(a) Regional estimation error",
          xlabel="HLL relative SD setting", ylabel="Mean relative error (%)",
          ylim=(0, max(errors) * 1.25))
    grid(a)

    bars = b.bar(["Exact", "10%", "5%", "2%"], avg,
                 color=[EXACT, HLL, HLL, HLL], width=0.57,
                 yerr=[lo, hi], capsize=3,
                 error_kw={"linewidth": 0.9, "ecolor": "#454C56"})
    for bar, v, e in zip(bars, avg, hi):
        b.annotate(f"{v:.0f}",
                   (bar.get_x() + bar.get_width() / 2, v + e),
                   xytext=(0, 4), textcoords="offset points",
                   ha="center", va="bottom", fontsize=9)
    b.set(title="(b) Regional runtime (min-max)",
          xlabel="Counting method / HLL setting", ylabel="Mean runtime (ms)",
          ylim=(0, max(a + e for a, e in zip(avg, hi)) * 1.18))
    grid(b)
    save(fig, out, "hll_regional_accuracy_runtime")


def scalability(results, out):
    rows = sorted(read_csv(results, "hll_scalability_comparison.csv"),
                  key=lambda r: number(r, "target_cardinality"))
    x = [int(number(r, "target_cardinality")) for r in rows]
    exact = [number(r, "exact_memory_bytes") / 1024 for r in rows]
    hll = [number(r, "hll_memory_bytes") / 1024 for r in rows]
    exact_time = [number(r, "exact_time_ms") / 1000 for r in rows]
    hll_time = [number(r, "hll_time_ms") / 1000 for r in rows]

    fig, (a, b) = plt.subplots(1, 2, figsize=(7.2, 3.25), layout="constrained")
    a.plot(x, exact, "-o", color=EXACT, label="Exact", linewidth=2, markersize=5)
    a.plot(x, hll, "--s", color=HLL, label="HLL 5%", linewidth=2, markersize=5)
    a.set(xscale="log", yscale="log", title="(a) Peak State Store memory",
          xlabel="Distinct domains per group", ylabel="Peak state memory (KiB)")
    a.set_xticks([10, 100, 1000, 10000], ["10", "100", "1k", "10k"])
    a.legend(loc="upper left", frameon=False)
    grid(a)
    ratio = exact[-1] / hll[-1]
    a.annotate(f"{ratio:.1f}x ratio\n(at {x[-1]:,})",
               (x[-1], exact[-1]), xytext=(-48, -9), textcoords="offset points",
               ha="right", va="top", fontsize=8, color=EXACT)

    b.plot(x, exact_time, "-o", color=EXACT, label="Exact", linewidth=2, markersize=5)
    b.plot(x, hll_time, "--s", color=HLL, label="HLL 5%", linewidth=2, markersize=5)
    b.set(xscale="log", title="(b) Mean wall-clock runtime",
          xlabel="Distinct domains per group", ylabel="Runtime (s)",
          ylim=(0, max(exact_time + hll_time) * 1.2))
    b.set_xticks([10, 100, 1000, 10000], ["10", "100", "1k", "10k"])
    b.legend(loc="lower left", frameon=False)
    grid(b)
    save(fig, out, "hll_cardinality_scaling")


def replay_memory(results, out):
    rows = keyed(read_csv(results, "memory_benchmark_comparison.csv"), "method")
    methods = ["Exact", "HLL 5%"]
    memory = [number(rows[m], "peak_state_memory_bytes") / 1024**2 for m in methods]
    seconds = [number(rows[m], "wall_clock_ms") / 1000 for m in methods]

    fig, (a, b) = plt.subplots(1, 2, figsize=(6.5, 2.9), layout="constrained")
    bars = a.bar(methods, memory, color=[EXACT, HLL], width=0.52)
    bar_labels(a, bars, ".3f")
    a.set(title="(a) Peak State Store memory", ylabel="Peak state memory (MiB)",
          ylim=(0, max(memory) * 1.25))
    grid(a)
    bars = b.bar(methods, seconds, color=[EXACT, HLL], width=0.52)
    bar_labels(b, bars, ".2f")
    b.set(title="(b) Wall-clock runtime", ylabel="Runtime (s)",
          ylim=(0, max(seconds) * 1.22))
    grid(b)
    save(fig, out, "real_replay_memory_runtime")


def rate_benchmark(results, out):
    rows = sorted(read_csv(results, "rate_benchmark_comparison.csv"),
                  key=lambda r: number(r, "replay_speed"))
    labels = [f"{int(number(r, 'replay_speed'))}x" for r in rows]
    rate_in = [number(r, "actual_input_rate") for r in rows]
    rate_out = [number(r, "e2e_throughput") for r in rows]
    drain = [number(r, "drain_duration_s") for r in rows]
    end_to_end = [number(r, "e2e_duration_s") for r in rows]
    positions = list(range(len(rows)))
    w = 0.35

    fig, (a, b) = plt.subplots(1, 2, figsize=(7.4, 3.2), layout="constrained")
    bars1 = a.bar([x - w/2 for x in positions], rate_in, w,
                  label="Producer input", color=NEUTRAL)
    bars2 = a.bar([x + w/2 for x in positions], rate_out, w,
                  label="End-to-end", color=TEAL)
    bar_labels(a, bars1, ".0f")
    bar_labels(a, bars2, ".0f")
    a.set(xticks=positions, xticklabels=labels, title="(a) Observed rates",
          xlabel="Replay speed factor", ylabel="Events/s",
          ylim=(0, max(rate_in + rate_out) * 1.27))
    a.legend(frameon=False, loc="upper left")
    grid(a)
    bars1 = b.bar([x - w/2 for x in positions], end_to_end, w,
                  color=TEAL, label="End-to-end duration")
    bars2 = b.bar([x + w/2 for x in positions], drain, w,
                  color=NEUTRAL, label="Drain after producer")
    bar_labels(b, bars1, ".0f")
    bar_labels(b, bars2, ".0f")
    b.set(xticks=positions, xticklabels=labels, title="(b) Completion time",
          xlabel="Replay speed factor", ylabel="Duration (s)",
          ylim=(0, max(end_to_end + drain) * 1.35))
    b.legend(frameon=False, loc="upper left")
    grid(b)
    save(fig, out, "streaming_rate_performance")


def mongodb_index(results, out):
    data = keyed(read_csv(results, "mongodb_index_performance.csv"), "method")
    names = ["Without Index", "With Index"]
    docs = [number(data[m], "docs_examined") for m in names]
    fig, ax = plt.subplots(figsize=(4.0, 2.8), layout="constrained")
    bars = ax.bar(["Without index\nCOLLSCAN", "With index\nIXSCAN"],
                  docs, color=[NEUTRAL, TEAL], width=0.55)
    ax.bar_label(bars, labels=[f"{n:,.0f}" for n in docs], padding=4)
    ax.set(ylabel="Documents examined", ylim=(0, max(docs) * 1.22),
           title="MongoDB regional query")
    ax.yaxis.set_major_formatter(FuncFormatter(lambda n, _: f"{n:,.0f}"))
    grid(ax)
    save(fig, out, "mongodb_index_documents")


def alert_sensitivity(results, out):
    row = read_csv(results, "zscore_sensitivity.csv")[0]
    values = [int(number(row, key)) for key in ["z_1_5", "z_2_0", "z_2_5", "z_3_0"]]
    eligible = int(number(row, "eligible_windows"))
    fig, ax = plt.subplots(figsize=(4.0, 2.9), layout="constrained")
    bars = ax.bar(["1.5", "2.0", "2.5", "3.0"], values,
                  color=[NEUTRAL, HLL, NEUTRAL, NEUTRAL], width=0.57)
    bar_labels(ax, bars, ".0f")
    ax.set(title=f"Alert threshold sensitivity ({eligible:,} eligible)",
           xlabel="Z-score threshold", ylabel="Alert windows",
           ylim=(0, max(values) * 1.22))
    ax.yaxis.set_major_locator(MaxNLocator(integer=True))
    grid(ax)
    save(fig, out, "zscore_sensitivity")


def derived_metrics(results, out):
    win = read_csv(results, "hll_window_accuracy_summary.csv")[0]
    mem = keyed(read_csv(results, "memory_benchmark_comparison.csv"), "method")
    scale = max(read_csv(results, "hll_scalability_comparison.csv"),
                key=lambda r: number(r, "target_cardinality"))
    idx = keyed(read_csv(results, "mongodb_index_performance.csv"), "method")
    val = read_csv(results, "validation_summary.csv")[0]
    metrics = [
        ("window_exact_match", 100 * number(win, "Exact_Matches") / number(win, "Total_Windows"), "%"),
        ("real_replay_hll_peak_memory_increase_vs_exact",
         100 * (number(mem["HLL 5%"], "peak_state_memory_bytes") /
                number(mem["Exact"], "peak_state_memory_bytes") - 1), "%"),
        ("max_cardinality_per_group", number(scale, "target_cardinality"), "domains"),
        ("controlled_hll_peak_memory_reduction_vs_exact",
         100 * (1 - number(scale, "hll_memory_bytes") /
                number(scale, "exact_memory_bytes")), "%"),
        ("controlled_exact_to_hll_peak_memory_ratio",
         number(scale, "exact_memory_bytes") / number(scale, "hll_memory_bytes"), "ratio"),
        ("indexed_query_docs_examined_reduction",
         100 * (1 - number(idx["With Index"], "docs_examined") /
                number(idx["Without Index"], "docs_examined")), "%"),
        ("batch_stream_metric_comparisons", number(val, "metric_comparisons"), "comparisons"),
        ("batch_stream_match_pct", number(val, "match_pct"), "%"),
    ]
    path = out / "derived_metrics.csv"
    with path.open("w", encoding="utf-8", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(["metric", "value", "unit"])
        for name, value, unit in metrics:
            writer.writerow([name, f"{value:.4f}", unit])
    print(f"Saved {path}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results-dir", type=Path, default=ROOT / "results")
    parser.add_argument("--output-dir", type=Path, default=ROOT / "figures")
    args = parser.parse_args()
    results, out = args.results_dir.resolve(), args.output_dir.resolve()
    if results == out:
        parser.error("The output directory must differ from the input directory.")
    out.mkdir(parents=True, exist_ok=True)
    for make in (regional_accuracy_runtime, scalability, replay_memory,
                 rate_benchmark, mongodb_index, alert_sensitivity, derived_metrics):
        make(results, out)
    print("Done: 6 figures in PNG and PDF, plus derived_metrics.csv.")


if __name__ == "__main__":
    main()
