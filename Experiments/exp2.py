"""Experiment 2: a long-running transaction blocks garbage collection.

The graph is loaded once. Then a steady stream of updates replays the
Wikipedia edits on existing pages for DURATION seconds. The updates do not add
nodes or relationships, so any growth in memory comes from deltas.

Two scenarios are run (alternating, REPEATS times each):
  - no_long_txn: only the update stream. GC (every 5 s) can free old deltas.
  - long_txn:    before the stream starts, another client opens a transaction
                 and reads from the graph, then stays idle. Its snapshot is the
                 oldest one, so no delta created after it can be freed. It is
                 committed after RELEASE_AT seconds.

After DURATION seconds the writes stop and memory is followed for TAIL more
seconds, so that the last GC cycles are visible.
"""

import os
import time
from collections import defaultdict

from Experiments import plots
from Experiments.db import GC_WAIT_S, ingest, reset, run
from Experiments.measure import Sampler, write_csv

DURATION = int(os.environ.get("E2_DURATION", 60))  # seconds of updates
RELEASE_AT = int(
    os.environ.get("E2_RELEASE_AT", 40)
)  # when the old transaction commits
TAIL = int(os.environ.get("E2_TAIL", 20))  # seconds of observation after writes stop
REPEATS = int(os.environ.get("E2_REPEATS", 3))
BATCH = 200
SCENARIOS = ["no_long_txn", "long_txn"]
CSV_NAME = "e2_long_txn_gc.csv"
SUMMARY_CSV = "e2_long_txn_gc_summary.csv"
PLOT_NAME = "e2_long_txn_gc.png"

UPDATE = """
UNWIND $events AS e
MATCH (p:Page {title: e.title, wiki: e.wiki})
SET p.edits = p.edits + 1, p.length = e.length, p.last_rev = e.rev, p.last_ts = e.ts
"""


def run_scenario(driver, events, scenario):
    """Run one scenario and return (memory samples, number of updates)."""
    run(driver, "FREE MEMORY")
    time.sleep(GC_WAIT_S)
    run(driver, "FREE MEMORY")

    old_session = old_tx = None
    updates, i = 0, 0
    with Sampler(driver, interval=1.0) as sampler:
        if scenario == "long_txn":
            old_session = driver.session()
            old_tx = old_session.begin_transaction()
            old_tx.run(
                "MATCH (n) RETURN count(n) AS n"
            ).consume()  # snapshot is taken here

        start = time.perf_counter()
        with driver.session() as writer:
            while time.perf_counter() - start < DURATION:
                if old_tx is not None and time.perf_counter() - start >= RELEASE_AT:
                    old_tx.commit()
                    old_session.close()
                    old_tx = None
                batch = events[i : i + BATCH] or events[:BATCH]
                i = (i + BATCH) % len(events)
                writer.run(UPDATE, events=batch).consume()
                updates += len(batch)
        time.sleep(TAIL)  # writes stopped: let the GC catch up

    if old_tx is not None:  # only if DURATION < RELEASE_AT
        old_tx.commit()
        old_session.close()
    return sampler.rows, updates


def run_experiment(driver, events):
    print(
        f"E2: long-running transaction vs GC ({DURATION}s of updates, "
        f"old transaction commits at {RELEASE_AT}s, {REPEATS} repeats)"
    )
    reset(driver)
    ingest(driver, events)

    samples, summary = [], []
    for rep in range(REPEATS):
        for scenario in SCENARIOS:
            rows, updates = run_scenario(driver, events, scenario)
            base = rows[0]["memory_tracked_mib"]
            for r in rows:
                r.update(
                    scenario=scenario,
                    rep=rep,
                    extra_mib=round(r["memory_tracked_mib"] - base, 2),
                )
            samples.extend(rows)

            before_release = [r["extra_mib"] for r in rows if r["t"] < RELEASE_AT]
            at_end = [r["extra_mib"] for r in rows if r["t"] >= DURATION + TAIL - 3]
            summary.append(
                {
                    "scenario": scenario,
                    "rep": rep,
                    "updates": updates,
                    "updates_per_s": round(updates / DURATION),
                    "max_extra_before_release_mib": max(before_release)
                    if before_release
                    else None,
                    "extra_at_end_mib": at_end[-1] if at_end else None,
                }
            )
            s = summary[-1]
            print(
                f"  rep {rep} {scenario}: {updates} updates, "
                f"max +{s['max_extra_before_release_mib']} MiB before {RELEASE_AT}s, "
                f"+{s['extra_at_end_mib']} MiB at the end"
            )

    write_csv(CSV_NAME, samples)
    write_csv(SUMMARY_CSV, summary)
    print_summary(summary)
    plot(samples, summary)


def print_summary(summary):
    print(f"  Summary (mean +- std over {REPEATS} repeats):")
    for key in ("updates_per_s", "max_extra_before_release_mib", "extra_at_end_mib"):
        _, means, stds = plots.summarize(summary, "scenario", key, SCENARIOS)
        parts = "   ".join(
            f"{sc} {m:8.1f} +- {s:6.1f}" for sc, m, s in zip(SCENARIOS, means, stds)
        )
        print(f"    {key:30s} {parts}")


def _mean_curve(samples, scenario):
    """Average the repeats per whole second."""
    buckets = defaultdict(list)
    for r in samples:
        if r["scenario"] == scenario:
            buckets[round(r["t"])].append(r["extra_mib"])
    ts = sorted(buckets)
    return ts, [sum(buckets[t]) / len(buckets[t]) for t in ts]


def plot(samples, summary):
    labels = {"no_long_txn": "No long transaction", "long_txn": "Long transaction open"}
    fig, (ax_time, ax_bar) = plots.new_figure(2, width_per_plot=3.8)

    plots.line_chart(
        ax_time,
        {labels[sc]: _mean_curve(samples, sc) for sc in SCENARIOS},
        xlabel="Time (s)",
        ylabel="Extra memory (MiB)",
        title="Memory during updates",
        vlines={RELEASE_AT: "old txn commits", DURATION: "writes stop"},
    )

    _, means, stds = plots.summarize(
        summary, "scenario", "max_extra_before_release_mib", SCENARIOS
    )
    plots.bar_chart(
        ax_bar,
        [labels[sc].replace(" ", "\n", 1) for sc in SCENARIOS],
        means,
        stds,
        ylabel="Extra memory (MiB)",
        title=f"Peak before {RELEASE_AT} s",
    )

    plots.save(fig, PLOT_NAME)
