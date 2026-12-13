import os
from urllib.request import Request, urlopen

request = Request(
    "http://127.0.0.1:8000/health",
    headers={"Authorization": f"Bearer {os.environ['HORDE_ALARM_TOKEN']}"},
)
with urlopen(request, timeout=3) as response:
    raise SystemExit(0 if response.status == 200 else 1)
