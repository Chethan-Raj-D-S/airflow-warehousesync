"""Zero-Downtime Expand/Contract schema migration framework."""
import sqlite3
import time
from typing import Dict, Any, List

class ExpandContractMigration:
    """
    Demonstrates zero-downtime schema evolution without locking production OLTP tables.
    Example: Migrating `tier` ('free', 'pro', 'enterprise') to standardized `tier_code` (10, 20, 30).
    """

    TIER_MAPPING = {
        "free": 10,
        "pro": 20,
        "enterprise": 30
    }

    REVERSE_TIER_MAPPING = {
        10: "free",
        20: "pro",
        30: "enterprise"
    }

    def __init__(self, conn: sqlite3.Connection):
        self.conn = conn

    def phase_1_expand(self) -> Dict[str, Any]:
        """
        Phase 1 (Expand):
        - Add new column `tier_code` (nullable or with safe default).
        - Create dual-write trigger or application layer hook so all new/updated rows populate both columns.
        """
        cursor = self.conn.cursor()
        cursor.execute("PRAGMA table_info(oltp_users)")
        columns = [row[1] for row in cursor.fetchall()]

        if "tier_code" not in columns:
            cursor.execute("ALTER TABLE oltp_users ADD COLUMN tier_code INTEGER DEFAULT NULL")

        # Create dual-write trigger for inserts
        cursor.executescript("""
        CREATE TRIGGER IF NOT EXISTS trg_oltp_users_dual_write_insert
        AFTER INSERT ON oltp_users
        WHEN NEW.tier_code IS NULL AND NEW.tier IS NOT NULL
        BEGIN
            UPDATE oltp_users
            SET tier_code = CASE NEW.tier
                WHEN 'free' THEN 10
                WHEN 'pro' THEN 20
                WHEN 'enterprise' THEN 30
                ELSE 10
            END
            WHERE id = NEW.id;
        END;

        CREATE TRIGGER IF NOT EXISTS trg_oltp_users_dual_write_update
        AFTER UPDATE OF tier ON oltp_users
        BEGIN
            UPDATE oltp_users
            SET tier_code = CASE NEW.tier
                WHEN 'free' THEN 10
                WHEN 'pro' THEN 20
                WHEN 'enterprise' THEN 30
                ELSE 10
            END
            WHERE id = NEW.id;
        END;
        """)
        self.conn.commit()
        return {"phase": "expand", "status": "completed", "new_column": "tier_code"}

    def phase_2_backfill(self, chunk_size: int = 500) -> Dict[str, Any]:
        """
        Phase 2 (Backfill):
        - Backfills legacy rows where `tier_code` is NULL in chunked non-blocking batches.
        """
        cursor = self.conn.cursor()
        total_backfilled = 0

        while True:
            cursor.execute("""
                SELECT id, tier
                FROM oltp_users
                WHERE tier_code IS NULL
                LIMIT ?
            """, (chunk_size,))
            rows = cursor.fetchall()
            if not rows:
                break

            updates = [
                (self.TIER_MAPPING.get(r[1], 10), r[0])
                for r in rows
            ]
            cursor.executemany("""
                UPDATE oltp_users
                SET tier_code = ?
                WHERE id = ?
            """, updates)
            self.conn.commit()
            total_backfilled += len(updates)

        return {"phase": "backfill", "status": "completed", "rows_backfilled": total_backfilled}

    def phase_3_switch(self) -> Dict[str, Any]:
        """
        Phase 3 (Switch):
        - Verification check that zero records have NULL tier_code.
        - Application reads switch to tier_code.
        """
        cursor = self.conn.cursor()
        cursor.execute("SELECT COUNT(*) FROM oltp_users WHERE tier_code IS NULL")
        null_count = cursor.fetchone()[0]
        if null_count > 0:
            raise RuntimeError(f"Cannot switch: {null_count} rows still have NULL tier_code")

        return {"phase": "switch", "status": "verified", "active_column": "tier_code"}

    def phase_4_contract(self) -> Dict[str, Any]:
        """
        Phase 4 (Contract):
        - Drop dual-write triggers.
        - Mark legacy column deprecated or remove in maintenance window.
        """
        cursor = self.conn.cursor()
        cursor.executescript("""
            DROP TRIGGER IF EXISTS trg_oltp_users_dual_write_insert;
            DROP TRIGGER IF EXISTS trg_oltp_users_dual_write_update;
        """)
        self.conn.commit()
        return {"phase": "contract", "status": "completed", "triggers_removed": True}
