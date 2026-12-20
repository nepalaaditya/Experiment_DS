"""Experiment 3: what does a long delta chain cost a reader?

One hot page is updated K times, each update in its own committed transaction,
so each update adds one delta to the page's chain. Meanwhile an old
transaction that started before the updates keeps its snapshot open. Because
of it, GC cannot shorten the chain.

At several chain lengths we time reading the page:
  - old reader:   must walk back through all K deltas to rebuild the old version
  - fresh reader: sees the newest version stored in the node, walks no deltas

This is the Alice example from the report, measured.
"""

import os
import statistics
import time

from Experiments import plots
from Experiments.db import GC_WAIT_S, ingest, reset, run
from Experiments.measure import median, metrics, write_csv

CHECKPOINTS = [0, 1000, 2500, 5000, 10000, 20000, 40000]
READS_PER_POINT = 25
REPEATS = int(os.environ.get("E3_REPEATS", 3))
CSV_NAME = "e3_chain_length.csv"
PLOT_NAME = "e3_chain_length.png"

READ = "MATCH (p:Page {title: $title, wiki: $wiki}) RETURN p.edits AS edits"
WRITE = "MATCH (p:Page {title: $title, wiki: $wiki}) SET p.edits = p.edits + 1"


def timed_read(tx_or_session, page):
    start = time.perf_counter()
    value = tx_or_session.run(READ, page).single()["edits"]
    return (time.perf_counter() - start) * 1000, value


def run_once(driver, page, rep):
    rows = []
    old_session = driver.session()
    old_tx = old_session.begin_transaction()
    timed_read(old_tx, page)  # the old snapshot is taken here
    updates = 0
    try:
        with driver.session() as writer, driver.session() as fresh:
            for target in CHECKPOINTS:
                while updates < target:  # one committed transaction = one new delta
                    writer.run(WRITE, page).consume()
                    updates += 1
                old_ms, fresh_ms = [], []
                for _ in range(READS_PER_POINT):
                    ms, old_value = timed_read(old_tx, page)
                    old_ms.append(ms)
                    ms, fresh_value = timed_read(fresh, page)
                    fresh_ms.append(ms)
                m = metrics(driver)
                rows.append(
                    {
                        "rep": rep,
                        "chain_length": target,
                        "old_reader_ms": round(median(old_ms), 3),
                        "fresh_reader_ms": round(median(fresh_ms), 3),
                        # old reader keeps seeing the same value; fresh reader sees +target
                        "old_reader_value": old_value,
                        "fresh_reader_value": fresh_value,
                        "memory_tracked_mib": m["memory_tracked_mib"],
                    }
                )
                print(
                    f"  rep {rep} K={target:6d}: old {rows[-1]['old_reader_ms']:7.3f} ms, "
                    f"fresh {rows[-1]['fresh_reader_ms']:6.3f} ms"
                )
    finally:
        old_tx.commit()
        old_session.close()
    return rows


def run_experiment(driver, events):
    print(
        f"E3: read latency vs delta chain length (up to {CHECKPOINTS[-1]} updates, "
        f"{REPEATS} repeats)"
    )
    reset(driver)
    ingest(driver, events)
    page = run(
        driver,
        "MATCH (p:Page) RETURN p.title AS title, p.wiki AS wiki "
        "ORDER BY p.edits DESC LIMIT 1",
    )[0]
    print(f"  hot page: {page['wiki']} / {page['title']}")

    rows = []
    for rep in range(REPEATS):
        rows.extend(run_once(driver, page, rep))
        time.sleep(GC_WAIT_S)  # old transaction is gone: let GC clear the chain
        run(driver, "FREE MEMORY")

    write_csv(CSV_NAME, rows)
    print_summary(rows)
    plot(rows)


def _curve(rows, key):
    means, stds = [], []
    for k in CHECKPOINTS:
        values = [r[key] for r in rows if r["chain_length"] == k]
        means.append(statistics.mean(values))
        stds.append(statistics.stdev(values) if len(values) > 1 else 0)
    return means, stds


def print_summary(rows):
    old, _ = _curve(rows, "old_reader_ms")
    fresh, _ = _curve(rows, "fresh_reader_ms")
    print("  Summary (median read latency, mean over repeats):")
    for k, o, f in zip(CHECKPOINTS, old, fresh):
        print(f"    K={k:6d}   old {o:8.3f} ms   fresh {f:7.3f} ms")
    if CHECKPOINTS[-1] > 0:
        per_delta_us = (old[-1] - old[0]) / CHECKPOINTS[-1] * 1000
        print(f"    extra cost per delta for the old reader: ~{per_delta_us:.3f} us")


def plot(rows):
    old, old_std = _curve(rows, "old_reader_ms")
    fresh, fresh_std = _curve(rows, "fresh_reader_ms")
    fig, ax = plots.new_figure(1, width_per_plot=4.5)
    plots.line_chart(
        ax,
        {
            "Old snapshot (walks the chain)": (CHECKPOINTS, old),
            "Fresh snapshot (newest version)": (CHECKPOINTS, fresh),
        },
        xlabel="Delta chain length (updates to one page)",
        ylabel="Read latency (ms)",
        title="Reading one page",
        markers=True,
    )
    ax.fill_between(
        CHECKPOINTS,
        [m - s for m, s in zip(old, old_std)],
        [m + s for m, s in zip(old, old_std)],
        color=plots.COLORS[0],
        alpha=0.15,
    )
    plots.save(fig, PLOT_NAME)
