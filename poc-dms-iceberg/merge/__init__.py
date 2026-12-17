"""DMS CDC staging → Iceberg merge (PoC stand-in for Glue)."""

from merge.logic import KEYS, PAYLOAD_COLS, apply_cdc, latest_per_key

__all__ = ["KEYS", "PAYLOAD_COLS", "apply_cdc", "latest_per_key"]
