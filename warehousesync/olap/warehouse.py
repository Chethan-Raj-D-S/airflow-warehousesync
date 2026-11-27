"""DuckDB-powered Star-Schema OLAP Data Warehouse."""
import duckdb
from datetime import datetime
from typing import List, Dict, Any, Optional

class DataWarehouse:
    """OLAP Data Warehouse implementing a Kimball-style Star Schema in DuckDB."""

    def __init__(self, db_path: str = ":memory:"):
        self.db_path = db_path
        self.conn = duckdb.connect(db_path)
        self._init_star_schema()

    def _init_star_schema(self) -> None:
        """Create dimensional star-schema tables and pre-computed rollup aggregates."""
        self.conn.execute("""
        CREATE SEQUENCE IF NOT EXISTS seq_user_key START 1;
        CREATE SEQUENCE IF NOT EXISTS seq_course_key START 1;
        CREATE SEQUENCE IF NOT EXISTS seq_tx_key START 1;

        -- Dimension: Users (SCD Type 2: tracks tier and attribute changes over time)
        CREATE TABLE IF NOT EXISTS dim_users (
            user_key INTEGER PRIMARY KEY DEFAULT nextval('seq_user_key'),
            user_id INTEGER NOT NULL,
            name VARCHAR NOT NULL,
            email VARCHAR NOT NULL,
            tier VARCHAR NOT NULL,
            country VARCHAR NOT NULL,
            effective_start TIMESTAMP NOT NULL,
            effective_end TIMESTAMP,
            is_current BOOLEAN NOT NULL DEFAULT true
        );

        -- Dimension: Courses (SCD Type 1)
        CREATE TABLE IF NOT EXISTS dim_courses (
            course_key INTEGER PRIMARY KEY DEFAULT nextval('seq_course_key'),
            course_id INTEGER UNIQUE NOT NULL,
            title VARCHAR NOT NULL,
            category VARCHAR NOT NULL,
            price_cents INTEGER NOT NULL,
            is_active BOOLEAN NOT NULL DEFAULT true
        );

        -- Dimension: Date
        CREATE TABLE IF NOT EXISTS dim_date (
            date_key INTEGER PRIMARY KEY, -- format: YYYYMMDD
            full_date DATE NOT NULL,
            year INTEGER NOT NULL,
            quarter INTEGER NOT NULL,
            month INTEGER NOT NULL,
            day_of_month INTEGER NOT NULL,
            day_name VARCHAR NOT NULL,
            is_weekend BOOLEAN NOT NULL
        );

        -- Fact: Transactions (Granular transaction events)
        CREATE TABLE IF NOT EXISTS fact_transactions (
            transaction_key INTEGER PRIMARY KEY DEFAULT nextval('seq_tx_key'),
            transaction_id INTEGER UNIQUE NOT NULL,
            user_key INTEGER NOT NULL REFERENCES dim_users(user_key),
            course_key INTEGER NOT NULL REFERENCES dim_courses(course_key),
            date_key INTEGER NOT NULL REFERENCES dim_date(date_key),
            amount_cents INTEGER NOT NULL,
            currency VARCHAR NOT NULL,
            status VARCHAR NOT NULL,
            created_at TIMESTAMP NOT NULL
        );

        -- Pre-aggregated Rollup: Daily revenue by category & tier
        CREATE TABLE IF NOT EXISTS agg_daily_revenue (
            date_key INTEGER NOT NULL,
            category VARCHAR NOT NULL,
            tier VARCHAR NOT NULL,
            total_revenue_cents BIGINT NOT NULL,
            transaction_count INTEGER NOT NULL,
            unique_paying_users INTEGER NOT NULL,
            PRIMARY KEY (date_key, category, tier)
        );
        """)

    def ensure_date_dimension(self, dt: datetime) -> int:
        """Ensure date key exists in dim_date and return the integer date_key (YYYYMMDD)."""
        date_key = int(dt.strftime("%Y%m%d"))
        exists = self.conn.execute("SELECT 1 FROM dim_date WHERE date_key = ?", [date_key]).fetchone()
        if not exists:
            full_date = dt.strftime("%Y-%m-%d")
            year = dt.year
            quarter = (dt.month - 1) // 3 + 1
            month = dt.month
            day = dt.day
            day_name = dt.strftime("%A")
            is_weekend = dt.weekday() >= 5
            self.conn.execute("""
                INSERT INTO dim_date (date_key, full_date, year, quarter, month, day_of_month, day_name, is_weekend)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, [date_key, full_date, year, quarter, month, day, day_name, is_weekend])
        return date_key

    def upsert_user_scd2(self, user_id: int, name: str, email: str, tier: str, country: str, event_time: datetime) -> int:
        """
        SCD Type 2 upsert:
        If user exists and attributes (tier, country) changed:
          - Retire previous current row (set is_current=False, effective_end=event_time)
          - Insert new row with is_current=True, effective_start=event_time
        Returns the active user_key.
        """
        existing = self.conn.execute("""
            SELECT user_key, tier, country, name, email 
            FROM dim_users 
            WHERE user_id = ? AND is_current = true
        """, [user_id]).fetchone()

        if not existing:
            res = self.conn.execute("""
                INSERT INTO dim_users (user_id, name, email, tier, country, effective_start, effective_end, is_current)
                VALUES (?, ?, ?, ?, ?, ?, NULL, true)
                RETURNING user_key
            """, [user_id, name, email, tier, country, event_time]).fetchone()
            return res[0]

        curr_key, curr_tier, curr_country, curr_name, curr_email = existing
        # If any tracked attribute changed, version the record
        if (curr_tier != tier) or (curr_country != country) or (curr_name != name) or (curr_email != email):
            self.conn.execute("""
                UPDATE dim_users
                SET is_current = false, effective_end = ?
                WHERE user_key = ?
            """, [event_time, curr_key])

            res = self.conn.execute("""
                INSERT INTO dim_users (user_id, name, email, tier, country, effective_start, effective_end, is_current)
                VALUES (?, ?, ?, ?, ?, ?, NULL, true)
                RETURNING user_key
            """, [user_id, name, email, tier, country, event_time]).fetchone()
            return res[0]

        return curr_key

    def upsert_course(self, course_id: int, title: str, category: str, price_cents: int, is_active: bool = True) -> int:
        """SCD Type 1 upsert for course dimension."""
        existing = self.conn.execute("SELECT course_key FROM dim_courses WHERE course_id = ?", [course_id]).fetchone()
        if existing:
            self.conn.execute("""
                UPDATE dim_courses
                SET title = ?, category = ?, price_cents = ?, is_active = ?
                WHERE course_id = ?
            """, [title, category, price_cents, is_active, course_id])
            return existing[0]
        else:
            res = self.conn.execute("""
                INSERT INTO dim_courses (course_id, title, category, price_cents, is_active)
                VALUES (?, ?, ?, ?, ?)
                RETURNING course_key
            """, [course_id, title, category, price_cents, is_active]).fetchone()
            return res[0]

    def insert_fact_transaction(self, tx_id: int, user_key: int, course_key: int, date_key: int,
                                amount_cents: int, currency: str, status: str, created_at: datetime) -> int:
        """Insert or replace transaction fact."""
        existing = self.conn.execute("SELECT transaction_key FROM fact_transactions WHERE transaction_id = ?", [tx_id]).fetchone()
        if existing:
            return existing[0]

        res = self.conn.execute("""
            INSERT INTO fact_transactions (transaction_id, user_key, course_key, date_key, amount_cents, currency, status, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            RETURNING transaction_key
        """, [tx_id, user_key, course_key, date_key, amount_cents, currency, status, created_at]).fetchone()
        return res[0]

    def refresh_daily_aggregates(self) -> int:
        """Refresh pre-computed daily revenue rollup."""
        self.conn.execute("DELETE FROM agg_daily_revenue")
        res = self.conn.execute("""
            INSERT INTO agg_daily_revenue
            SELECT 
                f.date_key,
                c.category,
                u.tier,
                SUM(f.amount_cents) as total_revenue_cents,
                COUNT(f.transaction_key) as transaction_count,
                COUNT(DISTINCT u.user_id) as unique_paying_users
            FROM fact_transactions f
            JOIN dim_users u ON f.user_key = u.user_key
            JOIN dim_courses c ON f.course_key = c.course_key
            WHERE f.status = 'completed'
            GROUP BY f.date_key, c.category, u.tier
        """)
        count = self.conn.execute("SELECT COUNT(*) FROM agg_daily_revenue").fetchone()[0]
        return count

    def execute_olap_aggregation(self) -> List[Dict[str, Any]]:
        """Ultra-fast columnar aggregation directly from the Star Schema in DuckDB."""
        cursor = self.conn.cursor()
        cursor.execute("""
            SELECT 
                c.category,
                u.tier,
                COUNT(f.transaction_key) as total_txs,
                SUM(f.amount_cents) as total_revenue_cents,
                COUNT(DISTINCT u.user_id) as unique_users
            FROM fact_transactions f
            JOIN dim_courses c ON f.course_key = c.course_key
            JOIN dim_users u ON f.user_key = u.user_key
            WHERE f.status = 'completed'
            GROUP BY c.category, u.tier
            ORDER BY total_revenue_cents DESC
        """)
        cols = [desc[0] for desc in cursor.description]
        return [dict(zip(cols, row)) for row in cursor.fetchall()]

    def execute_cohort_retention_olap(self) -> List[Dict[str, Any]]:
        """Multi-tenant cohort retention query across quarters."""
        df = self.conn.execute("""
            WITH user_cohorts AS (
                SELECT 
                    u.user_id,
                    d.year,
                    d.quarter,
                    MIN(f.date_key) as first_tx_date
                FROM fact_transactions f
                JOIN dim_users u ON f.user_key = u.user_key
                JOIN dim_date d ON f.date_key = d.date_key
                WHERE f.status = 'completed'
                GROUP BY u.user_id, d.year, d.quarter
            )
            SELECT 
                year,
                quarter,
                COUNT(DISTINCT user_id) as active_cohort_users
            FROM user_cohorts
            GROUP BY year, quarter
            ORDER BY year, quarter
        """).fetchdf()
        return df.to_dict(orient="records")

    def close(self) -> None:
        self.conn.close()
