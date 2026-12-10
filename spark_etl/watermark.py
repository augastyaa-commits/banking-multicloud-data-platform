import json
from pathlib import Path

WATERMARK_FILE = Path("data/_metadata/watermarks.json")
DEFAULT_WATERMARK = "1970-01-01T00:00:00+00:00"


def get_watermark(table_name: str) -> str:
    """Return the last successfully processed updated_at watermark for a table."""
    if not WATERMARK_FILE.exists():
        return DEFAULT_WATERMARK
    data = json.loads(WATERMARK_FILE.read_text(encoding="utf-8"))
    return data.get(table_name, DEFAULT_WATERMARK)


def update_watermark(table_name: str, new_watermark: str) -> None:
    """Persist the new high watermark after a successful Bronze batch write."""
    WATERMARK_FILE.parent.mkdir(parents=True, exist_ok=True)
    data = {}
    if WATERMARK_FILE.exists():
        data = json.loads(WATERMARK_FILE.read_text(encoding="utf-8"))
    data[table_name] = new_watermark
    WATERMARK_FILE.write_text(json.dumps(data, indent=2), encoding="utf-8")