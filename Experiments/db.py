import gzip
import json
import os
import time

from neo4j import GraphDatabase

from wiki.wiki_events import DATA_FILE

# Inside Docker, docker-compose sets MEMGRAPH_URI to bolt://memgraph:7687.
URI = os.environ.get("MEMGRAPH_URI", "bolt://localhost:7687")
# Slightly longer than --storage-gc-cycle-sec in docker-compose.yml.
GC_WAIT_S = float(os.environ.get("GC_WAIT_S", 6))

INDEXES = [
    "CREATE INDEX ON :Page(title)",
    "CREATE INDEX ON :User(name)",
    "CREATE INDEX ON :Wiki(name)",
]

# One event = one edit:  (User)-[:EDITED]->(Page)-[:IN_WIKI]->(Wiki)
INGEST = """
UNWIND $events AS e
MERGE (w:Wiki {name: e.wiki})
MERGE (p:Page {title: e.title, wiki: e.wiki})
ON CREATE SET p.edits = 0
SET p.edits = p.edits + 1, p.length = e.length, p.last_rev = e.rev, p.last_ts = e.ts
MERGE (p)-[:IN_WIKI]->(w)
MERGE (u:User {name: e.user})
ON CREATE SET u.bot = e.bot
CREATE (u)-[:EDITED {ts: e.ts, rev: e.rev, delta_len: e.delta_len}]->(p)
"""


def connect(timeout=180):
    """Connect to Memgraph, retrying while it is still starting up."""
    deadline = time.time() + timeout
    last_error = None
    while time.time() < deadline:
        try:
            driver = GraphDatabase.driver(URI, auth=("", ""))
            driver.verify_connectivity()
            return driver
        except Exception as exc:
            last_error = exc
            time.sleep(2)
    raise RuntimeError(f"Could not connect to Memgraph at {URI}: {last_error}")


def run(driver, query, **params):
    """Run one query and return the result rows as dictionaries."""
    with driver.session() as session:
        return session.run(query, params).data()


def load_events(path=DATA_FILE, limit=None):
    """Read the recorded events from the .jsonl.gz file."""
    events = []
    with gzip.open(path, "rt", encoding="utf-8") as f:
        for line in f:
            events.append(json.loads(line))
            if limit and len(events) >= limit:
                break
    return events


def chunks(items, size):
    for i in range(0, len(items), size):
        yield items[i : i + size]


def reset(driver, mode="IN_MEMORY_TRANSACTIONAL"):
    """Empty the database, recreate the indexes and set the storage mode."""
    run(driver, "STORAGE MODE IN_MEMORY_TRANSACTIONAL")
    while True:  # delete in batches so one huge transaction is not needed
        rows = run(
            driver, "MATCH (n) WITH n LIMIT 10000 DETACH DELETE n RETURN count(*) AS c"
        )
        if not rows or rows[0]["c"] == 0:
            break
    for query in INDEXES:
        try:
            run(driver, query)
        except Exception:
            pass  # index already exists
    # Deleted objects are freed in two steps (GC cycle = 5 s), so free memory,
    # wait one cycle and free again to get a stable starting point.
    run(driver, "FREE MEMORY")
    time.sleep(GC_WAIT_S)
    run(driver, "FREE MEMORY")
    if mode != "IN_MEMORY_TRANSACTIONAL":
        run(driver, f"STORAGE MODE {mode}")


def ingest(driver, events, batch_size=500):
    """Load the events in batches (one transaction per batch). Returns seconds."""
    start = time.perf_counter()
    with driver.session() as session:
        for batch in chunks(events, batch_size):
            session.run(INGEST, events=batch).consume()
    return time.perf_counter() - start


def open_transactions(driver):
    """Transactions other than this check itself that are still open."""
    rows = run(driver, "SHOW TRANSACTIONS")
    return [r for r in rows if r.get("query") != ["SHOW TRANSACTIONS"]]
