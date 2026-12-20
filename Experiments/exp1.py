"""Experiment 1: what do deltas cost?

The same Wikipedia events are imported in two storage modes:
  - IN_MEMORY_TRANSACTIONAL: MVCC on, every change creates a delta
  - IN_MEMORY_ANALYTICAL:    MVCC off, no deltas are created

For each import we measure the time, the extra memory at the peak, the extra
memory right after the import, and the memory that is left once garbage
collection has run (= the graph itself). All memory values are increases over
the empty database measured just before the import.
"""

import os
import time

from Experiments import plots
from Experiments.db import GC_WAIT_S, ingest, reset, run
from Experiments.measure import Sampler, metrics, write_csv

MODES = ["IN_MEMORY_TRANSACTIONAL", "IN_MEMORY_ANALYTICAL"]
REPEATS = int(os.environ.get("REPEATS", 10))
WARMUP = (
    1  # unrecorded imports per mode, so all measured runs start from the same state
)
CSV_NAME = "e1_import_modes.csv"
PLOT_NAME = "e1_import_modes.png"


def measure_import(driver, events, mode):
    reset(driver, mode)
    baseline = metrics(driver)["memory_tracked_mib"]

    with Sampler(driver, interval=0.05) as sampler:
        seconds = ingest(driver, events)
    after = metrics(driver)["memory_tracked_mib"]

    run(driver, "FREE MEMORY")
    time.sleep(GC_WAIT_S)
    run(driver, "FREE MEMORY")
    after_gc = metrics(driver, counts=True)

    peak = max([r["memory_tracked_mib"] for r in sampler.rows] + [after])
    return {
        "mode": mode,
        "seconds": round(seconds, 3),
        "events_per_s": round(len(events) / seconds),
        "baseline_mib": baseline,
        "peak_extra_mib": round(peak - baseline, 2),
        "after_import_extra_mib": round(after - baseline, 2),
        "retained_after_gc_mib": round(after_gc["memory_tracked_mib"] - baseline, 2),
        "vertices": after_gc["vertices"],
        "edges": after_gc["edges"],
    }


def run_experiment(driver, events):
    print(
        f"E1: import of {len(events)} events, transactional vs analytical, {REPEATS} repeats"
    )
    for mode in MODES:
        print(f"  warm-up {mode} (not recorded)")
        measure_import(driver, events, mode)
        for _ in range(WARMUP - 1):
            measure_import(driver, events, mode)

    rows = []
    for rep in range(REPEATS):
        for mode in MODES:  # alternate modes so slow drift affects both equally
            row = measure_import(driver, events, mode)
            row["rep"] = rep
            rows.append(row)
            print(
                f"  rep {rep} {mode}: {row['seconds']}s, "
                f"peak +{row['peak_extra_mib']} MiB, "
                f"retained +{row['retained_after_gc_mib']} MiB"
            )
    run(driver, "STORAGE MODE IN_MEMORY_TRANSACTIONAL")
    write_csv(CSV_NAME, rows)
    print_summary(rows)
    plot(rows)
    return rows


def print_summary(rows):
    """Mean +- standard deviation per mode, and the cost of MVCC (difference)."""
    print("  Summary (mean +- std over", REPEATS, "repeats):")
    for key, unit in (
        ("seconds", "s"),
        ("peak_extra_mib", "MiB"),
        ("retained_after_gc_mib", "MiB"),
    ):
        _, means, stds = plots.summarize(rows, "mode", key, MODES)
        print(
            f"    {key:24s} transactional {means[0]:7.2f} +- {stds[0]:5.2f} {unit}   "
            f"analytical {means[1]:7.2f} +- {stds[1]:5.2f} {unit}   "
            f"difference {means[0] - means[1]:+7.2f} {unit}"
        )


def plot(rows):
    labels = ["Transactional\n(MVCC, deltas)", "Analytical\n(no deltas)"]
    fig, (ax_time, ax_mem) = plots.new_figure(2)

    _, means, stds = plots.summarize(rows, "mode", "seconds", MODES)
    plots.bar_chart(
        ax_time, labels, means, stds, ylabel="Import time (s)", title="Import time"
    )

    _, peak_m, peak_s = plots.summarize(rows, "mode", "peak_extra_mib", MODES)
    _, kept_m, kept_s = plots.summarize(rows, "mode", "retained_after_gc_mib", MODES)
    plots.grouped_bar_chart(
        ax_mem,
        labels,
        {
            "Peak during import": (peak_m, peak_s),
            "Left after GC (graph)": (kept_m, kept_s),
        },
        ylabel="Extra memory (MiB)",
        title="Memory over empty database",
    )

    plots.save(fig, PLOT_NAME)
