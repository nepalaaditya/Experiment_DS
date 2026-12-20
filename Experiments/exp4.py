"""Experiment 4: readers do not block writers.

Part A: a writer replays Wikipedia edits as fast as it can for SECONDS
seconds, while 0, 1, 2 or 4 other clients repeatedly run an analytical query
over the whole graph. With MVCC the writer never waits for a lock held by a
reader, so throughput should only drop because of shared CPU.

Part B: snapshot consistency. While a writer keeps updating pages, a reader
computes the total number of edits twice inside one transaction, 3 seconds
apart. Under SNAPSHOT ISOLATION (Memgraph's default) both reads must be equal;
under READ COMMITTED the second read sees the newly committed updates.
"""

import os
import threading
import time

from Experiments import plots
from Experiments.db import ingest, reset, run
from Experiments.measure import median, percentile, write_csv

READER_COUNTS = [0, 1, 2, 4]
SECONDS = int(os.environ.get("E4_SECONDS", 20))
REPEATS = int(os.environ.get("E4_REPEATS", 3))
ISOLATION_LEVELS = ["SNAPSHOT ISOLATION", "READ COMMITTED"]
CONSISTENCY_REPEATS = 5
BATCH = 50
CSV_THROUGHPUT = "e4_readers_writers.csv"
CSV_CONSISTENCY = "e4_snapshot_consistency.csv"
PLOT_NAME = "e4_readers_writers.png"

UPDATE = """
UNWIND $events AS e
MATCH (p:Page {title: e.title, wiki: e.wiki})
SET p.edits = p.edits + 1, p.length = e.length, p.last_rev = e.rev, p.last_ts = e.ts
"""
ANALYTICAL = """
MATCH (u:User)-[:EDITED]->(p:Page)-[:IN_WIKI]->(w:Wiki)
RETURN w.name AS wiki, count(*) AS edits, count(DISTINCT u) AS users
ORDER BY edits DESC LIMIT 10
"""
TOTAL_EDITS = "MATCH (p:Page) RETURN sum(p.edits) AS total"


class Writer(threading.Thread):
    """Replays edits in batches until stopped."""

    def __init__(self, driver, events):
        super().__init__(daemon=True)
        self.driver, self.events = driver, events
        self.stop = threading.Event()
        self.latencies_ms, self.updates = [], 0

    def run(self):
        i = 0
        with self.driver.session() as s:
            while not self.stop.is_set():
                batch = self.events[i : i + BATCH] or self.events[:BATCH]
                i = (i + BATCH) % len(self.events)
                start = time.perf_counter()
                s.run(UPDATE, events=batch).consume()
                self.latencies_ms.append((time.perf_counter() - start) * 1000)
                self.updates += len(batch)


class Reader(threading.Thread):
    """Runs the analytical query in a loop until stopped."""

    def __init__(self, driver):
        super().__init__(daemon=True)
        self.driver = driver
        self.stop = threading.Event()
        self.durations_ms = []

    def run(self):
        with self.driver.session() as s:
            while not self.stop.is_set():
                start = time.perf_counter()
                s.run(ANALYTICAL).consume()
                self.durations_ms.append((time.perf_counter() - start) * 1000)


def throughput_run(driver, events, n_readers, rep):
    readers = [Reader(driver) for _ in range(n_readers)]
    for r in readers:
        r.start()
    writer = Writer(driver, events)
    start = time.perf_counter()
    writer.start()
    time.sleep(SECONDS)
    writer.stop.set()
    writer.join()
    elapsed = time.perf_counter() - start
    for r in readers:
        r.stop.set()
    for r in readers:
        r.join()
    reader_ms = [d for r in readers for d in r.durations_ms]
    return {
        "rep": rep,
        "readers": n_readers,
        "updates_per_s": round(writer.updates / elapsed, 1),
        "write_batch_p50_ms": round(percentile(writer.latencies_ms, 50), 2),
        "write_batch_p95_ms": round(percentile(writer.latencies_ms, 95), 2),
        "reader_queries": len(reader_ms),
        "reader_query_median_ms": round(median(reader_ms), 1) if reader_ms else None,
    }


def consistency_run(driver, events, level, rep):
    writer = Writer(driver, events)
    writer.start()
    time.sleep(0.5)
    with driver.session() as s:
        tx = s.begin_transaction()
        first = tx.run(TOTAL_EDITS).single()["total"]
        time.sleep(3)
        second = tx.run(TOTAL_EDITS).single()["total"]
        tx.commit()
    writer.stop.set()
    writer.join()
    return {
        "isolation": level,
        "rep": rep,
        "first_read": first,
        "second_read": second,
        "difference": second - first,
    }


def run_experiment(driver, events):
    print(
        f"E4: readers and writers ({SECONDS}s per run, readers {READER_COUNTS}, "
        f"{REPEATS} repeats)"
    )
    reset(driver)
    ingest(driver, events)

    throughput = []
    for rep in range(REPEATS):
        for n in READER_COUNTS:
            row = throughput_run(driver, events, n, rep)
            throughput.append(row)
            print(
                f"  rep {rep} readers={n}: {row['updates_per_s']} updates/s, "
                f"write p95 {row['write_batch_p95_ms']} ms, "
                f"{row['reader_queries']} reader queries"
            )
    write_csv(CSV_THROUGHPUT, throughput)

    consistency = []
    try:
        for level in ISOLATION_LEVELS:
            run(driver, f"SET GLOBAL TRANSACTION ISOLATION LEVEL {level}")
            for rep in range(CONSISTENCY_REPEATS):
                row = consistency_run(driver, events, level, rep)
                consistency.append(row)
                print(
                    f"  {level} rep {rep}: two reads in one transaction differ by "
                    f"{row['difference']}"
                )
    finally:
        run(driver, "SET GLOBAL TRANSACTION ISOLATION LEVEL SNAPSHOT ISOLATION")
    write_csv(CSV_CONSISTENCY, consistency)

    print_summary(throughput, consistency)
    plot(throughput, consistency)


def print_summary(throughput, consistency):
    print(f"  Summary (mean +- std over {REPEATS} repeats):")
    for key in ("updates_per_s", "write_batch_p95_ms", "reader_query_median_ms"):
        _, means, stds = plots.summarize(throughput, "readers", key, READER_COUNTS)
        parts = "  ".join(
            f"{n}r: {m:8.1f} +- {s:5.1f}" for n, m, s in zip(READER_COUNTS, means, stds)
        )
        print(f"    {key:24s} {parts}")
    for level in ISOLATION_LEVELS:
        diffs = [r["difference"] for r in consistency if r["isolation"] == level]
        print(f"    {level:20s} differences between the two reads: {diffs}")


def plot(throughput, consistency):
    fig, (ax_tp, ax_cons) = plots.new_figure(2, width_per_plot=3.6)

    _, means, stds = plots.summarize(
        throughput, "readers", "updates_per_s", READER_COUNTS
    )
    plots.bar_chart(
        ax_tp,
        [str(n) for n in READER_COUNTS],
        means,
        stds,
        colors=[plots.COLORS[0]] * len(READER_COUNTS),
        xlabel="Concurrent analytical readers",
        ylabel="Updates per second",
        title="Write throughput",
    )

    labels = ["Snapshot\nisolation", "Read\ncommitted"]
    _, means, stds = plots.summarize(
        consistency, "isolation", "difference", ISOLATION_LEVELS
    )
    plots.bar_chart(
        ax_cons,
        labels,
        means,
        stds,
        colors=plots.COLORS[1:3],
        ylabel="Change between two reads",
        title="Same query twice in one txn",
    )

    plots.save(fig, PLOT_NAME)
