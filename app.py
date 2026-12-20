from pathlib import Path

from Experiments import exp1, exp2, exp3, exp4, exp5
from Experiments.db import connect, ingest, load_events, reset, run
from Experiments.measure import Sampler, metrics, storage_info, write_csv
from wiki.wiki_events import DATA_FILE, record

N_EVENTS = 20000


def ensure_data():
    if Path(DATA_FILE).exists():
        print(f"Using existing data in {DATA_FILE}")
    else:
        print(f"No data found, recording {N_EVENTS} events...")
        record(N_EVENTS)


def check_graph(driver):
    """Print a few counts to check that the data was loaded correctly."""
    for row in run(driver, "MATCH (n) RETURN labels(n)[0] AS label, count(*) AS count"):
        print(f"  {row['label']}: {row['count']} nodes")
    for row in run(
        driver, "MATCH ()-[r]->() RETURN type(r) AS type, count(*) AS count"
    ):
        print(f"  {row['type']}: {row['count']} relationships")
    print("  Most edited pages:")
    for row in run(
        driver,
        "MATCH (p:Page) RETURN p.wiki AS wiki, p.title AS title, "
        "p.edits AS edits ORDER BY edits DESC LIMIT 5",
    ):
        print(f"    {row['edits']:4d}  {row['wiki']}  {row['title']}")


def main():
    ensure_data()
    events = load_events()
    print(f"Loaded {len(events)} events from file")

    driver = connect()
    print("Connected to Memgraph")

    # exp1.run_experiment(driver, events)
    # exp2.run_experiment(driver, events)
    # exp3.run_experiment(driver, events)
    # exp4.run_experiment(driver, events)
    exp5.run_experiment(driver, events)

    driver.close()


if __name__ == "__main__":
    main()
