import time
import requests
from datetime import datetime, timezone

def iso_utc(value):
    if isinstance(value, str):
        return value
    return value.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")

class FHIRClient:
    def __init__(self, base_url, page_size=100, timeout=60, retries=5, backoff=2.0, trust_env=True):
        self.base_url = base_url.rstrip("/")
        self.page_size = int(page_size)
        self.timeout = int(timeout)
        self.retries = int(retries)
        self.backoff = float(backoff)
        self.session = requests.Session()
        self.session.trust_env = bool(trust_env)
        self.session.headers.update({"Accept": "application/fhir+json"})

    def fetch_bundle_pages(self, resource, start, end, max_pages=25):
        url = f"{self.base_url}/{resource}"
        params = [
            ("_lastUpdated", f"ge{iso_utc(start)}"),
            ("_count", self.page_size),
            ("_sort", "_lastUpdated"),
        ]
        if end:
            params.append(("_lastUpdated", f"le{iso_utc(end)}"))
        pages = []
        for page_no in range(1, int(max_pages) + 1):
            last_error = None
            for attempt in range(self.retries):
                try:
                    response = self.session.get(url, params=params if page_no == 1 else None,
                                                timeout=self.timeout)
                    response.raise_for_status()
                    bundle = response.json()
                    pages.append({
                        "page_no": page_no,
                        "url": response.url,
                        "status_code": response.status_code,
                        "called_at": datetime.now(timezone.utc).isoformat(),
                        "bundle": bundle
                    })
                    next_url = None
                    for link in bundle.get("link", []):
                        if link.get("relation") == "next":
                            next_url = link.get("url")
                            break
                    if not next_url:
                        return pages
                    url, params = next_url, None
                    break
                except Exception as exc:
                    last_error = exc
                    if attempt + 1 < self.retries:
                        time.sleep(self.backoff * (attempt + 1))
            else:
                raise RuntimeError(f"FHIR request failed after {self.retries} attempts: {last_error}")
        return pages
