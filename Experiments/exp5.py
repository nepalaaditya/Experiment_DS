"""Experiment 5: write-write conflicts (first writer wins).

N client threads update pages for SECONDS seconds, each update in its own
transaction. Two cases:
  - same_node:       all threads update the same hot page
  - different_nodes: every thread updates its own page

When a transaction tries to change a page whose newest delta belongs to
another transaction that is still running, Memgraph aborts it with a
serialization error. We count commits and conflicts.
"""

import os
import threading
import time

from Experiments import plots
from Experiments.db import ingest, reset, run
from Experiments.measure import write_csv

THREAD_COUNTS = [1, 2, 4, 8]
TARGETS = ["same_node", "different_nodes"]
SECONDS = int(os.environ.get("E5_SECONDS", 10))
REPEATS = int(os.environ.get("E5_REPEATS", 3))
JOIN_TIMEOUT_S = 30
CSV_NAME = "e5_write_conflicts.csv"
PLOT_NAME = "e5_write_conflicts.png"

WRITE = "MATCH (p:Page {title: $title, wiki: $wiki}) SET p.edits = p.edits + 1"


def is_conflict(exc):
    text = str(exc).lower()
    return "conflict" in text or "serialization" in text


def run_case(driver, pages, target, n_threads):
    counts = {"commits": 0, "conflicts": 0, "other_errors": 0}
    first_error = {}
    lock = threading.Lock()
    stop = threading.Event()

    def worker(k):
        page = pages[0] if target == "same_node" else pages[k]
        while not stop.is_set():
            with driver.session() as s:
                while not stop.is_set():
                    try:
                        # auto-commit query: one update = one transaction
                        s.run(WRITE, page).consume()
                        key = "commits"
                    except Exception as exc:
                        key = "conflicts" if is_conflict(exc) else "other_errors"
                        with lock:
                            first_error.setdefault(key, f"{type(exc).__name__}: {exc}")
                    with lock:
                        counts[key] += 1
                    if key != "commits":
                        break  # fresh session after any error

    threads = [
        threading.Thread(target=worker, args=(k,), daemon=True)
        for k in range(n_threads)
    ]
    for t in threads:
        t.start()
    time.sleep(SECONDS)
    stop.set()
    for t in threads:
        t.join(timeout=JOIN_TIMEOUT_S)
    stuck = sum(t.is_alive() for t in threads)
    if stuck:
        print(
            f"  WARNING: {stuck} thread(s) did not finish within {JOIN_TIMEOUT_S}s "
            "(blocked waiting for Memgraph)"
        )
    for key, message in first_error.items():
        print(f"  first {key[:-1]}: {message[:200]}")

    attempts = sum(counts.values())
    return {
        "target": target,
        "threads": n_threads,
        **counts,
        "stuck_threads": stuck,
        "conflict_rate": round(counts["conflicts"] / attempts, 4) if attempts else 0,
        "commits_per_s": round(counts["commits"] / SECONDS, 1),
    }


def run_experiment(driver, events):
    print(
        f"E5: write-write conflicts ({SECONDS}s per case, threads {THREAD_COUNTS}, "
        f"{REPEATS} repeats)"
    )
    reset(driver)
    ingest(driver, events)
    pages = run(
        driver,
        "MATCH (p:Page) RETURN p.title AS title, p.wiki AS wiki "
        f"ORDER BY p.edits DESC LIMIT {max(THREAD_COUNTS)}",
    )

    rows = []
    for rep in range(REPEATS):
        for target in TARGETS:
            for n in THREAD_COUNTS:
                row = run_case(driver, pages, target, n)
                row["rep"] = rep
                rows.append(row)
                print(
                    f"  rep {rep} {target:15s} threads={n}: {row['commits']} commits, "
                    f"{row['conflicts']} conflicts ({100 * row['conflict_rate']:.1f}%), "
                    f"{row['other_errors']} other errors"
                )
    write_csv(CSV_NAME, rows)
    print_summary(rows)
    plot(rows)


def _mean_by_threads(rows, target, key):
    sub = [r for r in rows if r["target"] == target]
    _, means, stds = plots.summarize(sub, "threads", key, THREAD_COUNTS)
    return means, stds


def print_summary(rows):
    print(f"  Summary (mean over {REPEATS} repeats):")
    for target in TARGETS:
        rate, _ = _mean_by_threads(rows, target, "conflict_rate")
        cps, _ = _mean_by_threads(rows, target, "commits_per_s")
        parts = "  ".join(
            f"{n}t: {100 * r:5.1f}% / {c:7.1f} c/s"
            for n, r, c in zip(THREAD_COUNTS, rate, cps)
        )
        print(f"    {target:15s} conflict rate / commits per s   {parts}")


def plot(rows):
    labels = {"same_node": "Same page", "different_nodes": "Different pages"}
    fig, (ax_rate, ax_commits) = plots.new_figure(2, width_per_plot=3.6)

    plots.line_chart(
        ax_rate,
        {
            labels[t]: (
                THREAD_COUNTS,
                [100 * m for m in _mean_by_threads(rows, t, "conflict_rate")[0]],
            )
            for t in TARGETS
        },
        xlabel="Concurrent writer threads",
        ylabel="Transactions aborted (%)",
        title="Conflict rate",
        markers=True,
    )

    plots.line_chart(
        ax_commits,
        {
            labels[t]: (THREAD_COUNTS, _mean_by_threads(rows, t, "commits_per_s")[0])
            for t in TARGETS
        },
        xlabel="Concurrent writer threads",
        ylabel="Commits per second",
        title="Successful updates",
        markers=True,
    )

    for ax in (ax_rate, ax_commits):
        ax.set_xticks(THREAD_COUNTS)
    plots.save(fig, PLOT_NAME)
