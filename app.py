from pathlib import Path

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

    print("SHOW STORAGE INFO reports:")
    for key, value in storage_info(driver).items():
        print(f"  {key} = {value}")

    reset(driver)
    print("Before import:", metrics(driver))
    with Sampler(driver, interval=0.2) as sampler:
        seconds = ingest(driver, events)
    print(f"Imported into Memgraph in {seconds:.1f}s")
    print("Right after import:", metrics(driver))
    run(driver, "FREE MEMORY")
    print("After FREE MEMORY:", metrics(driver))
    write_csv("test_import_samples.csv", sampler.rows)

    check_graph(driver)
    driver.close()


if __name__ == "__main__":
    main()
