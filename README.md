# MVCC with delta chains and garbage collection in Memgraph

Experiments that measure how Memgraph's multi-version concurrency control
(MVCC) behaves: the cost of deltas, the effect of long-running transactions on
garbage collection, the read cost of long delta chains, readers vs. writers, and
write-write conflicts.

The workload uses 20,000 real edits recorded from the Wikipedia
[`recentchange`](https://stream.wikimedia.org/v2/stream/recentchange) event
stream, stored as `(User)-[:EDITED]->(Page)-[:IN_WIKI]->(Wiki)`.

## Requirements

- Docker with Docker Compose
- Nothing else: Memgraph 3.14.0 and the Python runner both run in containers.

## Running the experiments

Run the commands from the project folder. Each command first removes any old
containers (`docker compose down`), so every run starts on a fresh Memgraph.

### All five experiments

```bash
docker compose down && docker compose up --build runner
```

Takes about 25 minutes.

### One experiment

| Experiment | Command | Time |
| --- | --- | --- |
| E1: cost of deltas | `docker compose down && EXPERIMENTS=1 docker compose up --build runner` | ~5 min |
| E2: long-running transaction vs. GC | `docker compose down && EXPERIMENTS=2 docker compose up --build runner` | ~9 min |
| E3: delta chain length vs. read latency | `docker compose down && EXPERIMENTS=3 docker compose up --build runner` | ~3 min |
| E4: readers and writers | `docker compose down && EXPERIMENTS=4 docker compose up --build runner` | ~5 min |
| E5: write-write conflicts | `docker compose down && EXPERIMENTS=5 docker compose up --build runner` | ~4 min |

### Several experiments

Separate the numbers with commas, for example:

```bash
docker compose down && EXPERIMENTS=2,3 docker compose up --build runner
```

### Cleaning up

```bash
docker compose down
```

## Results

Each experiment writes its CSV files and a PNG figure to `results/` and prints a
summary at the end of the output.

| Experiment | Files |
| --- | --- |
| E1 | `e1_import_modes.csv`, `e1_import_modes.png` |
| E2 | `e2_long_txn_gc.csv`, `e2_long_txn_gc_summary.csv`, `e2_long_txn_gc.png` |
| E3 | `e3_chain_length.csv`, `e3_chain_length.png` |
| E4 | `e4_readers_writers.csv`, `e4_snapshot_consistency.csv`, `e4_readers_writers.png` |
| E5 | `e5_write_conflicts.csv`, `e5_write_conflicts.png` |

The results used in the report are included in `results_my_ex/`.

## The experiments

**E1: cost of deltas.** Imports the 20,000 edits ten times in
`IN_MEMORY_TRANSACTIONAL` mode (MVCC, deltas) and ten times in
`IN_MEMORY_ANALYTICAL` mode (no deltas), alternating, after one unrecorded
warm-up import per mode. Measures import time, peak memory and memory left after
garbage collection.

**E2: long-running transaction vs. garbage collection.** Replays the edits as
property updates on existing pages for 60 s, with and without an idle old
transaction that is committed after 40 s. The graph does not grow, so memory
growth comes from deltas. Memory is sampled every second. 3 runs per scenario.

**E3: delta chain length vs. read latency.** An old transaction keeps its
snapshot while the most edited page is updated up to 40,000 times (one
transaction per update). Compares the read latency of the old reader, which walks
the chain, with a fresh reader. 3 runs.

**E4: readers and writers.** Measures write throughput while 0, 1, 2 or 4
clients run analytical queries over the whole graph, and checks that a reader
sees the same total twice in one transaction under `SNAPSHOT ISOLATION` but not
under `READ COMMITTED`.

**E5: write-write conflicts.** 1, 2, 4 or 8 threads update either the same page
or their own page. Counts commits and conflicts (first writer wins).
