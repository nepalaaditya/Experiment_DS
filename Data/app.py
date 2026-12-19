import json
import time

import requests
import requests_sse

headers = {"User-Agent": "Testing"}
duration = 30

with requests_sse.EventSource(
    "https://stream.wikimedia.org/v2/stream/mediawiki.recentchange",
    timeout=30,
    headers=headers,
) as event_source:
    end_time = time.monotonic() + duration
    count = 0
    try:
        for event in event_source:
            if time.monotonic() >= end_time:
                break
            print(event)
    except requests_sse.client.InvalidStatusCodeError:
        pass
    except requests_sse.client.InvalidContentTypeError:
        pass
    except requests.RequestException:
        pass
