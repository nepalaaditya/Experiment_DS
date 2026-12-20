from wiki.wiki_events import DATA_FILE, record
from pathlib import Path

N_EVENTS = 20000


def ensure_data():
    if Path(DATA_FILE).exists():
        print(f"Using existing data in {DATA_FILE}")
    else:
        print(f"No data found, recording {N_EVENTS} events...")
        record(N_EVENTS)


def main():
    ensure_data()


if __name__ == "__main__":
    main()
