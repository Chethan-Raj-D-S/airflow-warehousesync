"""Standalone pipeline orchestrator executing DAG stages with metrics and audit logs."""
import time
from datetime import datetime, timezone
from typing import Dict, Any, List
from warehousesync.oltp.database import OLTPDatabase
from warehousesync.olap.warehouse import DataWarehouse
from warehousesync.cdc.extractor import CDCExtractor
from warehousesync.cdc.transformer import WarehouseTransformer

class SyncOrchestrator:
    """Orchestrates the end-to-end OLTP to OLAP sync pipeline."""

    def __init__(self, oltp: OLTPDatabase, warehouse: DataWarehouse):
        self.oltp = oltp
        self.warehouse = warehouse
        self.extractor = CDCExtractor(oltp.conn)
        self.transformer = WarehouseTransformer(self.extractor, warehouse)

    def run_pipeline(self) -> Dict[str, Any]:
        """
        Executes DAG stages:
        1. Users Dimension (SCD Type 2)
        2. Courses Dimension (SCD Type 1)
        3. Transactions Fact Table
        4. Materialized Rollup Recomputation
        5. Data Quality Auditing
        """
        start_time = time.perf_counter()
        results: Dict[str, Any] = {"stages": {}, "status": "success"}

        # Stage 1: Users
        t0 = time.perf_counter()
        u_count, u_wm = self.transformer.sync_users()
        results["stages"]["users"] = {"count": u_count, "watermark": u_wm, "duration_ms": round((time.perf_counter() - t0) * 1000, 2)}

        # Stage 2: Courses
        t0 = time.perf_counter()
        c_count, c_wm = self.transformer.sync_courses()
        results["stages"]["courses"] = {"count": c_count, "watermark": c_wm, "duration_ms": round((time.perf_counter() - t0) * 1000, 2)}

        # Stage 3: Transactions
        t0 = time.perf_counter()
        t_count, t_wm = self.transformer.sync_transactions()
        results["stages"]["transactions"] = {"count": t_count, "watermark": t_wm, "duration_ms": round((time.perf_counter() - t0) * 1000, 2)}

        # Stage 4: Rollups
        t0 = time.perf_counter()
        agg_count = self.warehouse.refresh_daily_aggregates()
        results["stages"]["rollups"] = {"aggregates_count": agg_count, "duration_ms": round((time.perf_counter() - t0) * 1000, 2)}

        # Stage 5: Data Quality Verification
        t0 = time.perf_counter()
        dq = self.verify_data_quality()
        results["stages"]["data_quality"] = {"checks": dq, "duration_ms": round((time.perf_counter() - t0) * 1000, 2)}

        total_duration_ms = round((time.perf_counter() - start_time) * 1000, 2)
        results["total_duration_ms"] = total_duration_ms
        results["timestamp"] = datetime.now(timezone.utc).isoformat()
        return results

    def verify_data_quality(self) -> Dict[str, Any]:
        """Audits foreign key integrity and ensures no orphan facts exist in warehouse."""
        orphan_users = self.warehouse.conn.execute("""
            SELECT COUNT(*) 
            FROM fact_transactions f 
            LEFT JOIN dim_users u ON f.user_key = u.user_key 
            WHERE u.user_key IS NULL
        """).fetchone()[0]

        orphan_courses = self.warehouse.conn.execute("""
            SELECT COUNT(*) 
            FROM fact_transactions f 
            LEFT JOIN dim_courses c ON f.course_key = c.course_key 
            WHERE c.course_key IS NULL
        """).fetchone()[0]

        return {
            "orphan_user_keys": orphan_users,
            "orphan_course_keys": orphan_courses,
            "passed": (orphan_users == 0 and orphan_courses == 0)
        }
