"""Watermarked incremental Change Data Capture (CDC) extractor."""
import sqlite3
from datetime import datetime, timezone
from typing import Dict, Any, List, Optional, Tuple

class CDCExtractor:
    """Extracts incremental delta changes from OLTP tables using persistent watermarks."""

    def __init__(self, oltp_conn: sqlite3.Connection):
        self.conn = oltp_conn

    def get_watermark(self, table_name: str) -> Dict[str, Any]:
        """Fetch the current watermark checkpoint for a table."""
        cursor = self.conn.cursor()
        cursor.execute("""
            SELECT table_name, last_synced_id, last_synced_timestamp, records_synced
            FROM _cdc_watermarks
            WHERE table_name = ?
        """, (table_name,))
        row = cursor.fetchone()
        if row:
            return {
                "table_name": row["table_name"],
                "last_synced_id": row["last_synced_id"],
                "last_synced_timestamp": row["last_synced_timestamp"],
                "records_synced": row["records_synced"]
            }
        return {
            "table_name": table_name,
            "last_synced_id": 0,
            "last_synced_timestamp": "1970-01-01T00:00:00",
            "records_synced": 0
        }

    def extract_incremental(self, table_name: str, batch_size: int = 10000) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
        """
        Extract records modified since the last recorded watermark.
        Uses dual-cursor condition (updated_at, id) to prevent missing rows updated in the same microsecond.
        """
        wm = self.get_watermark(table_name)
        last_ts = wm["last_synced_timestamp"]
        last_id = wm["last_synced_id"]

        cursor = self.conn.cursor()
        query = f"""
            SELECT *
            FROM {table_name}
            WHERE (updated_at > ?) OR (updated_at = ? AND id > ?)
            ORDER BY updated_at ASC, id ASC
            LIMIT ?
        """
        cursor.execute(query, (last_ts, last_ts, last_id, batch_size))
        rows = [dict(r) for r in cursor.fetchall()]

        new_wm = dict(wm)
        if rows:
            latest = rows[-1]
            new_wm["last_synced_timestamp"] = latest["updated_at"]
            new_wm["last_synced_id"] = latest["id"]
            new_wm["records_synced"] = wm["records_synced"] + len(rows)

        return rows, new_wm

    def commit_watermark(self, watermark: Dict[str, Any]) -> None:
        """Persist updated watermark checkpoint atomically."""
        now_iso = datetime.now(timezone.utc).isoformat()
        cursor = self.conn.cursor()
        cursor.execute("""
            INSERT INTO _cdc_watermarks (table_name, last_synced_id, last_synced_timestamp, records_synced, updated_at)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(table_name) DO UPDATE SET
                last_synced_id = excluded.last_synced_id,
                last_synced_timestamp = excluded.last_synced_timestamp,
                records_synced = excluded.records_synced,
                updated_at = excluded.updated_at
        """, (
            watermark["table_name"],
            watermark["last_synced_id"],
            watermark["last_synced_timestamp"],
            watermark["records_synced"],
            now_iso
        ))
        self.conn.commit()
