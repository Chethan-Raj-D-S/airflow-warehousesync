"""Comprehensive unit test suite for Airflow-WarehouseSync platform."""
import pytest
from datetime import datetime, timezone
from warehousesync.oltp.database import OLTPDatabase
from warehousesync.olap.warehouse import DataWarehouse
from warehousesync.cdc.extractor import CDCExtractor
from warehousesync.cdc.transformer import WarehouseTransformer
from warehousesync.orchestrator import SyncOrchestrator
from warehousesync.migrations.expand_contract import ExpandContractMigration

@pytest.fixture
def oltp_db():
    db = OLTPDatabase(":memory:")
    yield db
    db.close()

@pytest.fixture
def warehouse_db():
    wh = DataWarehouse(":memory:")
    yield wh
    wh.close()

def test_cdc_watermark_incremental_extraction(oltp_db):
    extractor = CDCExtractor(oltp_db.conn)

    # Initial state
    wm = extractor.get_watermark("oltp_users")
    assert wm["last_synced_id"] == 0
    assert wm["records_synced"] == 0

    # Insert 3 users
    u1 = oltp_db.insert_user("Alice", "alice@example.com", "free")
    u2 = oltp_db.insert_user("Bob", "bob@example.com", "pro")
    u3 = oltp_db.insert_user("Charlie", "charlie@example.com", "enterprise")

    # First extraction
    rows, new_wm = extractor.extract_incremental("oltp_users", batch_size=10)
    assert len(rows) == 3
    assert rows[0]["name"] == "Alice"
    assert new_wm["records_synced"] == 3
    assert new_wm["last_synced_id"] == u3

    # Commit watermark
    extractor.commit_watermark(new_wm)

    # Subsequent extraction with no changes should return 0 rows
    rows2, new_wm2 = extractor.extract_incremental("oltp_users", batch_size=10)
    assert len(rows2) == 0
    assert new_wm2["records_synced"] == 3

def test_scd_type_2_user_dimension_versioning(warehouse_db):
    now1 = datetime(2026, 1, 1, 10, 0, 0)
    now2 = datetime(2026, 2, 1, 10, 0, 0)

    # Initial insert: Chethan on Free tier
    key1 = warehouse_db.upsert_user_scd2(
        user_id=101,
        name="Chethan",
        email="chethan@example.com",
        tier="free",
        country="IND",
        event_time=now1
    )
    assert key1 > 0

    row = warehouse_db.conn.execute("SELECT user_key, tier, is_current, effective_end FROM dim_users WHERE user_key = ?", [key1]).fetchone()
    assert row[1] == "free"
    assert row[2] is True
    assert row[3] is None

    # Upgrade to Enterprise tier
    key2 = warehouse_db.upsert_user_scd2(
        user_id=101,
        name="Chethan",
        email="chethan@example.com",
        tier="enterprise",
        country="IND",
        event_time=now2
    )
    assert key2 != key1

    # Check that previous record was retired
    old_row = warehouse_db.conn.execute("SELECT user_key, tier, is_current, effective_end FROM dim_users WHERE user_key = ?", [key1]).fetchone()
    assert old_row[1] == "free"
    assert old_row[2] is False
    assert old_row[3] == now2

    # Check new active record
    new_row = warehouse_db.conn.execute("SELECT user_key, tier, is_current, effective_end FROM dim_users WHERE user_key = ?", [key2]).fetchone()
    assert new_row[1] == "enterprise"
    assert new_row[2] is True
    assert new_row[3] is None

def test_scd_type_1_course_dimension(warehouse_db):
    # Initial insert
    ck1 = warehouse_db.upsert_course(50, "Data Systems", "Eng", 9900)
    assert ck1 > 0

    # In-place update
    ck2 = warehouse_db.upsert_course(50, "Advanced Data Systems", "Architecture", 14900)
    assert ck2 == ck1  # Same surrogate key

    row = warehouse_db.conn.execute("SELECT title, category, price_cents FROM dim_courses WHERE course_key = ?", [ck1]).fetchone()
    assert row[0] == "Advanced Data Systems"
    assert row[1] == "Architecture"
    assert row[2] == 14900

def test_fact_table_and_surrogate_key_integrity(oltp_db, warehouse_db):
    extractor = CDCExtractor(oltp_db.conn)
    transformer = WarehouseTransformer(extractor, warehouse_db)

    # Insert in OLTP
    u_id = oltp_db.insert_user("Dev", "dev@test.com", "pro")
    c_id = oltp_db.insert_course("Kubernetes", "DevOps", 19900)
    tx_id = oltp_db.insert_transaction(u_id, c_id, 19900)

    # Sync
    res = transformer.run_full_sync()
    assert res["users_synced"] == 1
    assert res["courses_synced"] == 1
    assert res["transactions_synced"] == 1

    # Verify fact record in DuckDB
    fact = warehouse_db.conn.execute("""
        SELECT f.amount_cents, u.email, c.title, f.status 
        FROM fact_transactions f
        JOIN dim_users u ON f.user_key = u.user_key
        JOIN dim_courses c ON f.course_key = c.course_key
        WHERE f.transaction_id = ?
    """, [tx_id]).fetchone()

    assert fact is not None
    assert fact[0] == 19900
    assert fact[1] == "dev@test.com"
    assert fact[2] == "Kubernetes"
    assert fact[3] == "completed"

def test_precomputed_rollup_aggregates(oltp_db, warehouse_db):
    orchestrator = SyncOrchestrator(oltp_db, warehouse_db)

    u1 = oltp_db.insert_user("User1", "u1@test.com", "pro")
    u2 = oltp_db.insert_user("User2", "u2@test.com", "enterprise")
    c1 = oltp_db.insert_course("System Design", "Eng", 10000)

    oltp_db.insert_transaction(u1, c1, 10000)
    oltp_db.insert_transaction(u2, c1, 10000)

    report = orchestrator.run_pipeline()
    assert report["stages"]["data_quality"]["checks"]["passed"] is True
    assert report["stages"]["rollups"]["aggregates_count"] > 0

    rollups = warehouse_db.conn.execute("SELECT category, tier, total_revenue_cents FROM agg_daily_revenue").fetchall()
    assert len(rollups) == 2
    tiers = {r[1]: r[2] for r in rollups}
    assert tiers["pro"] == 10000
    assert tiers["enterprise"] == 10000

def test_zero_downtime_expand_contract_migration(oltp_db):
    oltp_db.insert_user("Chethan", "c@example.com", "enterprise")
    oltp_db.insert_user("Alice", "a@example.com", "free")
    oltp_db.insert_user("Bob", "b@example.com", "pro")

    migration = ExpandContractMigration(oltp_db.conn)

    # 1. Expand
    exp_res = migration.phase_1_expand()
    assert exp_res["status"] == "completed"

    # New insert during expand should automatically populate tier_code via trigger
    u_new = oltp_db.insert_user("David", "d@example.com", "pro")
    row = oltp_db.conn.execute("SELECT tier_code FROM oltp_users WHERE id = ?", [u_new]).fetchone()
    assert row[0] == 20

    # 2. Backfill
    bf_res = migration.phase_2_backfill()
    assert bf_res["status"] == "completed"
    assert bf_res["rows_backfilled"] >= 3

    # 3. Switch
    sw_res = migration.phase_3_switch()
    assert sw_res["status"] == "verified"

    # 4. Contract
    ct_res = migration.phase_4_contract()
    assert ct_res["status"] == "completed"
