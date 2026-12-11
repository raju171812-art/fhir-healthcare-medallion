import json
import os
from datetime import datetime, timezone

def write_raw_pages(pages, raw_root, resource, run_id, load_date):
    target = os.path.join(raw_root, resource, f"load_date={load_date}", f"run_id={run_id}")
    os.makedirs(target, exist_ok=True)
    written = []
    for page in pages:
        path = os.path.join(target, f"page_{int(page['page_no']):04d}.json")
        payload = {
            "resource": resource,
            "run_id": run_id,
            "load_date": load_date,
            "extraction_timestamp": page["called_at"],
            "api_url_or_params": page["url"],
            "http_status": page["status_code"],
            "saved_timestamp": datetime.now(timezone.utc).isoformat(),
            "bundle": page["bundle"]
        }
        with open(path, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False)
        written.append(path)
    return written
