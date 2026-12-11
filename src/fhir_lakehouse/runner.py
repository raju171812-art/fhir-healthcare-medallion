import os, uuid
from datetime import datetime, timedelta, timezone
from .config import load_config
from .fhir_client import FHIRClient
from .raw_store import write_raw_pages
from .bronze import bundle_entries_to_rows, write_bronze
from .meta import ensure_control_tables, log_run
from .silver import build_silver
from .gold import build_gold

def new_run_id():
    return str(uuid.uuid4())

def ingest_resource(spark, config_path, resource, num_days=3, run_id=None):
    cfg = load_config(config_path)
    run_id = run_id or new_run_id()
    now = datetime.now(timezone.utc)
    start = now - timedelta(days=int(num_days))
    fhir = cfg["fhir"]
    client = FHIRClient(fhir["base_url"], fhir.get("page_size",100),
                        fhir.get("timeout_seconds",60), fhir.get("max_retries",5),
                        fhir.get("backoff_seconds",2), fhir.get("trust_env",True))
    pages = client.fetch_bundle_pages(resource, start, now, fhir.get("max_pages_per_window",25))
    load_date = now.date().isoformat()
    raw_root = cfg["paths"]["raw_root_fs"]
    raw_paths = write_raw_pages(pages, raw_root, resource, run_id, load_date)
    rows = bundle_entries_to_rows(raw_paths, resource)
    bronze_table = cfg["tables"]["bronze_prefix"] + resource.lower()
    count = write_bronze(spark, rows, bronze_table) if rows else 0
    return {"run_id":run_id, "resource":resource, "pages":len(pages),
            "rows":count, "raw_paths":raw_paths, "bronze_table":bronze_table}

def run_silver(spark, cfg, resource):
    return build_silver(spark, resource, cfg["tables"]["bronze_prefix"], cfg["tables"]["silver_prefix"])

def run_gold(spark, cfg):
    return build_gold(spark, cfg["resources"], cfg["tables"]["silver_prefix"], cfg["tables"]["gold_prefix"])
