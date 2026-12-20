import os
from pathlib import Path

from Experiments import exp1, exp2, exp3, exp4, exp5
from Experiments.db import connect, load_events, open_transactions
from wiki.wiki_events import DATA_FILE, record

N_EVENTS = 20000

EXPERIMENTS = {
    "1": exp1.run_experiment,
    "2": exp2.run_experiment,
    "3": exp3.run_experiment,
    "4": exp4.run_experiment,
    "5": exp5.run_experiment,
}


def ensure_data():
    if Path(DATA_FILE).exists():
        print(f"Using existing data in {DATA_FILE}")
    else:
        print(f"No data found, recording {N_EVENTS} events...")
        record(N_EVENTS)


def main():
    ensure_data()
    events = load_events()
    print(f"Loaded {len(events)} events from file")

    driver = connect()
    print("Connected to Memgraph")

    selected = os.environ.get("EXPERIMENTS", "1,2,3,4,5").split(",")
    for key in (k.strip() for k in selected):
        if key in EXPERIMENTS:
            print(f"\n=== Experiment {key} ===")
            EXPERIMENTS[key](driver, events)
            leftover = open_transactions(driver)
            if leftover:
                print(
                    f"WARNING: experiment {key} left {len(leftover)} open transaction(s):"
                )
                for r in leftover:
                    print(f"  id {r['transaction_id']}, open for {r['elapsed_ms']} ms")
        else:
            print(f"Unknown experiment '{key}', skipping")
    driver.close()


if __name__ == "__main__":
    main()
