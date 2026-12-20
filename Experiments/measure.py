"""Measuring Memgraph (memory, deltas) and saving results."""

import csv
import os
import re
import threading
import time

from Experiments.db import run

RESULTS_DIR = os.environ.get("RESULTS_DIR", "results")

_UNITS = {
    "b": 1,
    "kib": 2**10,
    "mib": 2**20,
    "gib": 2**30,
    "tib": 2**40,
    "kb": 1e3,
    "mb": 1e6,
    "gb": 1e9,
    "tb": 1e12,
}


def to_mib(value):
    """Convert values like '105.38MiB' or a number of bytes to MiB."""
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return value / 2**20
    match = re.match(r"\s*([\d.]+)\s*([A-Za-z]*)", str(value))
    if not match:
        return None
    unit = (match.group(2) or "b").lower()
    return float(match.group(1)) * _UNITS.get(unit, 1) / 2**20


def storage_info(driver):
    """All rows of SHOW STORAGE INFO as a dictionary {name: value}."""
    info = {}
    for row in run(driver, "SHOW STORAGE INFO"):
        values = list(row.values())
        if len(values) >= 2:
            info[str(values[0])] = values[1]
    return info


def metrics(driver, counts=False):
    """The numbers the experiments care about.

    Memgraph 3.14 does not report delta or vertex/edge counts in
    SHOW STORAGE INFO, so memory_tracked is the main signal for deltas.
    With counts=True, node and relationship counts are added with two
    extra queries (cheap for a graph of this size).
    """
    info = storage_info(driver)
    row = {
        "memory_tracked_mib": round(to_mib(info.get("memory_tracked")) or 0, 2),
        "memory_res_mib": round(to_mib(info.get("memory_res")) or 0, 2),
    }
    if counts:
        row["vertices"] = run(driver, "MATCH (n) RETURN count(n) AS c")[0]["c"]
        row["edges"] = run(driver, "MATCH ()-[r]->() RETURN count(r) AS c")[0]["c"]
    return row


class Sampler:
    """Records metrics() every `interval` seconds in a background thread.

    Usage:
        with Sampler(driver, interval=1.0) as sampler:
            ...run the workload...
        sampler.rows  # list of dicts with a "t" (seconds) column
    """

    def __init__(self, driver, interval=1.0):
        self.driver = driver
        self.interval = interval
        self.rows = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True)

    def _loop(self):
        start = time.perf_counter()
        while not self._stop.is_set():
            try:
                row = metrics(self.driver)
                row["t"] = round(time.perf_counter() - start, 2)
                self.rows.append(row)
            except Exception as exc:
                print("  sampler error:", exc)
            self._stop.wait(self.interval)

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, *exc):
        self._stop.set()
        self._thread.join()


def write_csv(name, rows):
    """Save a list of dicts as results/<name>."""
    if not rows:
        return None
    os.makedirs(RESULTS_DIR, exist_ok=True)
    path = os.path.join(RESULTS_DIR, name)
    fields = []
    for row in rows:
        for key in row:
            if key not in fields:
                fields.append(key)
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
    print(f"  wrote {path}")
    return path


def median(values):
    s = sorted(values)
    n = len(s)
    if n == 0:
        return None
    return s[n // 2] if n % 2 else (s[n // 2 - 1] + s[n // 2]) / 2


def percentile(values, p):
    s = sorted(values)
    return s[min(len(s) - 1, int(p / 100 * len(s)))] if s else None
