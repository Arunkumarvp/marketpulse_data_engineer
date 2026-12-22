import json
from logging import getLogger
from pathlib import Path

project_root = Path(__file__).resolve().parents[2]
bronze_dir = project_root / "data-lake" / "bronze"


def save_raw_data(data, filename):
    file_path = bronze_dir / filename
    file_path.parent.mkdir(parents=True, exist_ok=True)
    with open(file_path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=4, ensure_ascii=False)
    getLogger(__name__).info(f"Saved raw data to {file_path}")
    return file_path