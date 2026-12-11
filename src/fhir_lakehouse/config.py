import json
from pathlib import Path

def load_config(path):
    with open(path, "r", encoding="utf-8") as f:
        cfg = json.load(f)
    required = ["fhir", "resources", "paths", "tables"]
    missing = [k for k in required if k not in cfg]
    if missing:
        raise ValueError(f"Missing configuration sections: {missing}")
    return cfg
