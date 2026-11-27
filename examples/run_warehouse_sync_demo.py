"""
Interactive end-to-end demonstration of the Airflow-WarehouseSync platform.
Demonstrates:
1. Transactional generation on OLTP.
2. Incremental watermarked CDC extraction.
3. SCD Type 2 user tier change tracking.
4. Analytical Star-Schema aggregation.
5. Zero-downtime expand/contract schema evolution.
"""
from warehousesync.oltp.database import OLTPDatabase
from warehousesync.olap.warehouse import DataWarehouse
from warehousesync.orchestrator import SyncOrchestrator
from warehousesync.migrations.expand_contract import ExpandContractMigration

def main():
    print("=" * 80)
    print("        AIRFLOW-WAREHOUSESYNC PRODUCTION PIPELINE DEMO")
    print("=" * 80)

    # 1. Initialize databases
    print("\n[Step 1] Initializing OLTP Transactional Engine & DuckDB Star Schema...")
    oltp = OLTPDatabase()
    warehouse = DataWarehouse()
    orchestrator = SyncOrchestrator(oltp, warehouse)

    # 2. Seed catalog
    c1 = oltp.insert_course("Distributed Systems at Scale", "Architecture", 19900)
    c2 = oltp.insert_course("Enterprise AI Agent Infrastructure", "AI/ML", 29900)
    u1 = oltp.insert_user("Chethan Raj", "chethan@example.com", tier="free", country="IND")
    u2 = oltp.insert_user("Alice Smith", "alice@example.com", tier="pro", country="USA")

    oltp.insert_transaction(u1, c1, 19900)
    oltp.insert_transaction(u2, c2, 29900)
    print(f"  • Inserted 2 courses, 2 users, and 2 transactions in OLTP.")

    # 3. First incremental CDC sync
    print("\n[Step 2] Executing Incremental CDC Sync DAG...")
    run1 = orchestrator.run_pipeline()
    print(f"  • Users synced: {run1['stages']['users']['count']}")
    print(f"  • Courses synced: {run1['stages']['courses']['count']}")
    print(f"  • Transactions synced: {run1['stages']['transactions']['count']}")
    print(f"  • Total Pipeline Time: {run1['total_duration_ms']} ms")

    # 4. Demonstrate SCD Type 2 (Chethan upgrades to Enterprise)
    print("\n[Step 3] Simulating User Attribute Mutation (SCD Type 2 Tracking)...")
    print("  • Upgrading user Chethan from 'free' to 'enterprise' tier in OLTP...")
    oltp.update_user_tier(u1, "enterprise")
    oltp.insert_transaction(u1, c2, 29900)

    print("  • Triggering next CDC sync window...")
    run2 = orchestrator.run_pipeline()
    print(f"  • Synced {run2['stages']['users']['count']} mutated user and {run2['stages']['transactions']['count']} new transaction.")

    # Inspect dim_users history
    user_history = warehouse.conn.execute("""
        SELECT user_key, user_id, tier, effective_start, effective_end, is_current
        FROM dim_users
        WHERE user_id = ?
        ORDER BY user_key ASC
    """, [u1]).fetchall()

    print("\n  • Dimension Table History (dim_users SCD Type 2):")
    for row in user_history:
        status = "CURRENT" if row[5] else "RETIRED"
        print(f"    - Key: {row[0]} | User ID: {row[1]} | Tier: {row[2]:10s} | Status: {status} | End: {row[4]}")

    # 5. Zero-Downtime Expand/Contract Migration
    print("\n[Step 4] Executing Zero-Downtime Expand/Contract Schema Migration on OLTP...")
    migration = ExpandContractMigration(oltp.conn)

    print("  • Phase 1: Expand (Add new column tier_code and dual-write triggers)...")
    res1 = migration.phase_1_expand()
    print(f"    Result: {res1}")

    print("  • Phase 2: Backfill (Non-blocking batch updates of legacy rows)...")
    res2 = migration.phase_2_backfill()
    print(f"    Result: {res2}")

    print("  • Phase 3: Switch (Validate zero nulls and transition reader paths)...")
    res3 = migration.phase_3_switch()
    print(f"    Result: {res3}")

    print("  • Phase 4: Contract (Drop dual-write triggers, finalize migration)...")
    res4 = migration.phase_4_contract()
    print(f"    Result: {res4}")

    # 6. Star-Schema Aggregation
    print("\n[Step 5] Querying Columnar Star-Schema OLAP Aggregations...")
    agg_res = warehouse.execute_olap_aggregation()
    for row in agg_res:
        print(f"    Category: {row['category']:15s} | Tier: {row['tier']:10s} | Txs: {row['total_txs']} | Revenue: ${row['total_revenue_cents']/100:.2f}")

    print("\n" + "=" * 80)
    print("                    DEMO COMPLETED SUCCESSFULLY")
    print("=" * 80)

if __name__ == "__main__":
    main()
