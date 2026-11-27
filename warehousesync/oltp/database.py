"""Normalized OLTP transactional database with audit timestamps."""
import sqlite3
from datetime import datetime, timezone
from typing import List, Optional, Tuple, Dict, Any
from warehousesync.models.schema import UserRecord, CourseRecord, TransactionRecord

class OLTPDatabase:
    """Simulates an OLTP transactional database (PostgreSQL / SQLite)."""

    def __init__(self, db_path: str = ":memory:"):
        self.db_path = db_path
        self.conn = sqlite3.connect(db_path)
        self.conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        """Create normalized 3NF transactional tables with audit fields and indices."""
        cursor = self.conn.cursor()
        cursor.executescript("""
        CREATE TABLE IF NOT EXISTS oltp_users (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            email TEXT UNIQUE NOT NULL,
            tier TEXT NOT NULL DEFAULT 'free',
            country TEXT NOT NULL DEFAULT 'IND',
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            version INTEGER NOT NULL DEFAULT 1
        );
        CREATE INDEX IF NOT EXISTS idx_oltp_users_updated ON oltp_users(updated_at, id);

        CREATE TABLE IF NOT EXISTS oltp_courses (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            title TEXT NOT NULL,
            category TEXT NOT NULL,
            price_cents INTEGER NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            is_active INTEGER NOT NULL DEFAULT 1
        );
        CREATE INDEX IF NOT EXISTS idx_oltp_courses_updated ON oltp_courses(updated_at, id);

        CREATE TABLE IF NOT EXISTS oltp_transactions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL REFERENCES oltp_users(id),
            course_id INTEGER NOT NULL REFERENCES oltp_courses(id),
            amount_cents INTEGER NOT NULL,
            currency TEXT NOT NULL DEFAULT 'USD',
            status TEXT NOT NULL DEFAULT 'completed',
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_oltp_tx_user ON oltp_transactions(user_id);
        CREATE INDEX IF NOT EXISTS idx_oltp_tx_course ON oltp_transactions(course_id);
        CREATE INDEX IF NOT EXISTS idx_oltp_tx_updated ON oltp_transactions(updated_at, id);

        CREATE TABLE IF NOT EXISTS _cdc_watermarks (
            table_name TEXT PRIMARY KEY,
            last_synced_id INTEGER NOT NULL DEFAULT 0,
            last_synced_timestamp TEXT NOT NULL,
            records_synced INTEGER NOT NULL DEFAULT 0,
            updated_at TEXT NOT NULL
        );
        """)
        self.conn.commit()

    def insert_user(self, name: str, email: str, tier: str = "free", country: str = "IND") -> int:
        now_iso = datetime.now(timezone.utc).isoformat()
        cursor = self.conn.cursor()
        cursor.execute("""
            INSERT INTO oltp_users (name, email, tier, country, created_at, updated_at, version)
            VALUES (?, ?, ?, ?, ?, ?, 1)
        """, (name, email, tier, country, now_iso, now_iso))
        self.conn.commit()
        return cursor.lastrowid

    def update_user_tier(self, user_id: int, new_tier: str) -> None:
        now_iso = datetime.now(timezone.utc).isoformat()
        cursor = self.conn.cursor()
        cursor.execute("""
            UPDATE oltp_users
            SET tier = ?, updated_at = ?, version = version + 1
            WHERE id = ?
        """, (new_tier, now_iso, user_id))
        self.conn.commit()

    def insert_course(self, title: str, category: str, price_cents: int) -> int:
        now_iso = datetime.now(timezone.utc).isoformat()
        cursor = self.conn.cursor()
        cursor.execute("""
            INSERT INTO oltp_courses (title, category, price_cents, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?)
        """, (title, category, price_cents, now_iso, now_iso))
        self.conn.commit()
        return cursor.lastrowid

    def insert_transaction(self, user_id: int, course_id: int, amount_cents: int,
                           currency: str = "USD", status: str = "completed") -> int:
        now_iso = datetime.now(timezone.utc).isoformat()
        cursor = self.conn.cursor()
        cursor.execute("""
            INSERT INTO oltp_transactions (user_id, course_id, amount_cents, currency, status, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """, (user_id, course_id, amount_cents, currency, status, now_iso, now_iso))
        self.conn.commit()
        return cursor.lastrowid

    def bulk_insert_users(self, users: List[Tuple[str, str, str, str]]) -> None:
        now_iso = datetime.now(timezone.utc).isoformat()
        cursor = self.conn.cursor()
        cursor.executemany("""
            INSERT INTO oltp_users (name, email, tier, country, created_at, updated_at, version)
            VALUES (?, ?, ?, ?, ?, ?, 1)
        """, [(u[0], u[1], u[2], u[3], now_iso, now_iso) for u in users])
        self.conn.commit()

    def bulk_insert_transactions(self, txs: List[Tuple[int, int, int, str, str, str]]) -> None:
        cursor = self.conn.cursor()
        cursor.executemany("""
            INSERT INTO oltp_transactions (user_id, course_id, amount_cents, currency, status, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """, txs)
        self.conn.commit()

    def execute_oltp_aggregation(self) -> List[Dict[str, Any]]:
        """Simulate an analytical aggregation running directly on OLTP (the anti-pattern)."""
        cursor = self.conn.cursor()
        cursor.execute("""
            SELECT 
                c.category,
                u.tier,
                COUNT(t.id) as total_txs,
                SUM(t.amount_cents) as total_revenue_cents,
                COUNT(DISTINCT u.id) as unique_users
            FROM oltp_transactions t
            JOIN oltp_users u ON t.user_id = u.id
            JOIN oltp_courses c ON t.course_id = c.id
            WHERE t.status = 'completed'
            GROUP BY c.category, u.tier
            ORDER BY total_revenue_cents DESC
        """)
        return [dict(row) for row in cursor.fetchall()]

    def close(self) -> None:
        self.conn.close()
