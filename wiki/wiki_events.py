import json
import time
import gzip
import os
import sys

import requests


DATA_FILE = os.environ.get("DATA_FILE", "data/events.jsonl.gz")

URL = "https://stream.wikimedia.org/v2/stream/recentchange"
# Wikimedia asks clients to identify themselves; put your email in WIKI_UA.
USER_AGENT = os.environ.get(
    "WIKI_UA",
    "memgraph-mvcc-course-project/1.0 (student project; contact: set Aaditya.Pradosh.Nepal@vub.be)",
)


def normalize(ev):
    """
    Turn a raw recentchange event into the few fields we store.

    """
    if ev.get("type") not in ("edit", "new"):
        return None
    if (ev.get("meta") or {}).get("domain") == "canary":
        return None
    if not ev.get("wiki") or not ev.get("title"):
        return None

    length = ev.get("length") or {}
    rev = ev.get("revision") or {}
    new_len = int(length.get("new") or 0)
    old_len = int(length.get("old") or 0)
    return {
        "type": ev["type"],
        "wiki": ev["wiki"],
        "title": ev["title"],
        "user": ev.get("user") or "unknown",
        "bot": bool(ev.get("bot")),
        "ts": int(ev.get("timestamp") or 0),
        "rev": int(rev.get("new") or 0),
        "length": new_len,
        "delta_len": new_len - old_len,
    }


def record(n, out=DATA_FILE):
    """
    This function records the input streams.
    """
    os.makedirs(os.path.dirname(out) or ".", exist_ok=True)
    tmp = out + ".part"
    count, last_id = 0, None
    t0 = time.time()
    with gzip.open(tmp, "wt", encoding="utf-8") as f:
        while count < n:
            headers = {"User-Agent": USER_AGENT, "Accept": "text/event-stream"}
            if last_id:
                headers["Last-Event-ID"] = last_id
            try:
                with requests.get(
                    URL, headers=headers, stream=True, timeout=(10, 60)
                ) as r:
                    r.raise_for_status()
                    for line in r.iter_lines(decode_unicode=True):
                        if not line:
                            continue
                        if line.startswith("id:"):
                            last_id = line[3:].strip()
                        elif line.startswith("data:"):
                            try:
                                ev = normalize(json.loads(line[5:]))
                            except json.JSONDecodeError:
                                continue
                            if ev is None:
                                continue
                            f.write(json.dumps(ev, ensure_ascii=False) + "\n")
                            count += 1
                            if count % 500 == 0:
                                rate = count / (time.time() - t0)
                                print(
                                    f"  {count}/{n} events ({rate:.0f}/s)", flush=True
                                )
                            if count >= n:
                                break
            except requests.RequestException as exc:
                print("  stream interrupted, reconnecting:", exc)
                time.sleep(3)
    os.replace(tmp, out)
    print(f"Saved {count} events to {out}")
