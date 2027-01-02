/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
 *
 *  Copyright (c) 2014-2019 Appsicle
 *  Copyright (c) 2019-2024 QuestDB
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 *
 ******************************************************************************/

package io.questdb.test.cairo.view;

import io.questdb.PropertyKey;
import io.questdb.cairo.MetadataCacheWriter;
import org.junit.Test;

public class ViewsFunctionTest extends AbstractViewTest {
    private static final String BATCH_PLAN_VIEWS_ORDERED = """
            ------------------------------------------
            | Id | Operation       | Table | Workers |
            ------------------------------------------
            |  0 | Sort            |       |       1 |
            |  1 | └─Function Scan | views |       1 |
            ------------------------------------------
            
              0 - keys: [view_name]
            """;

    @Test
    public void testMaterializedViewsExpireRowsBeforeStartupHydration() throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalAndMatViewQueues();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) " +
                    "EXPIRE ROWS WHEN v < 2.0 CLEANUP EVERY 30m");
            drainWalAndMatViewQueues();

            // Simulate the startup window: the registry and materialized-view graph are populated, but the
            // asynchronous metadata-cache hydrator has not run yet.
            try (MetadataCacheWriter w = engine.getMetadataCache().writeLock()) {
                w.clearCache();
            }

            assertQuery("SELECT expire_clause, expire_cleanup_every FROM materialized_views() WHERE view_name = 'mv'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            expire_clause\texpire_cleanup_every
                            v < 2.0\t30m
                            """);
        });
    }

    @Test
    public void testMaterializedViewsExpireRowsColumns() throws Exception {
        // Mat views are gated behind dev mode, exactly as MatViewTest enables them.
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("create table base (sym symbol, v double, ts timestamp) timestamp(ts) partition by day wal");
            drainWalAndMatViewQueues();

            // Mat view with a row-expiry policy: the predicate and cleanup cadence must be surfaced.
            execute("create materialized view mv as (select * from base) EXPIRE ROWS WHEN v < 2.0 CLEANUP EVERY 30m");
            // Mat view with no policy: both columns must be null.
            execute("create materialized view mv_no_policy as (select * from base)");
            drainWalAndMatViewQueues();

            // A clock-free scalar predicate is monotonic, so the cleanup job frees disk for this policy.
            assertQuery("select expire_clause, expire_cleanup_every, expire_enforcement from materialized_views() where view_name = 'mv'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("expire_clause\texpire_cleanup_every\texpire_enforcement\n" +
                            "v < 2.0\t30m\tFILTER_AND_RECLAIM\n");

            assertQuery("select expire_clause, expire_cleanup_every, expire_enforcement from materialized_views() where view_name = 'mv_no_policy'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("expire_clause\texpire_cleanup_every\texpire_enforcement\n" +
                            "\t\t\n");
        });
    }

    @Test
    public void testShowColumnsView() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            final String query = "select ts, k, v+v doubleV, avg(v) from " + TABLE1 + " sample by 30s";
            createView("test", query, TABLE1);
            assertQuery("show columns from test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            column\ttype\tindexed\tindexBlockCapacity\tsymbolCached\tsymbolCapacity\tsymbolTableSize\tdesignated\tupsertKey\tindexType\tindexInclude
                            ts\tTIMESTAMP\tfalse\t0\tfalse\t0\t0\ttrue\tfalse\t\t
                            k\tSYMBOL\tfalse\t0\tfalse\t0\t0\tfalse\tfalse\t\t
                            doubleV\tLONG\tfalse\t0\tfalse\t0\t0\tfalse\tfalse\t\t
                            avg\tDOUBLE\tfalse\t0\tfalse\t0\t0\tfalse\tfalse\t\t
                            """);
        });
    }

    @Test
    public void testShowCreateView() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            final String query = "select ts, v+v doubleV, avg(v) from " + TABLE1 + " sample by 30s";
            execute("create view test as (" + query + ")");
            assertQuery("show create view test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            ddl
                            CREATE VIEW 'test' AS (\s
                            select ts, v+v doubleV, avg(v) from table1 sample by 30s
                            );
                            """);
        });
    }

    @Test
    public void testShowCreateViewBeforeStartupHydration() throws Exception {
        // Regression: SHOW CREATE VIEW resolves the token from the synchronously
        // loaded table registry but reads the lazily hydrated metadata cache. Plain
        // views have no _meta file, are skipped by the startup hydrator, and
        // hydrateTableOnDemand() no-ops on views, so only the async ViewCompilerJob
        // ever caches them. In the post-restart / embedded window (cache not yet
        // (re)hydrated) the command must not report a registered view as missing.
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            final String query = "select ts, v+v doubleV, avg(v) from " + TABLE1 + " sample by 30s";
            execute("create view test as (" + query + ")");
            drainWalAndViewQueues();

            // Simulate the window: registry knows the view, metadata cache is empty.
            try (MetadataCacheWriter w = engine.getMetadataCache().writeLock()) {
                w.clearCache();
            }

            assertQuery("show create view test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            ddl
                            CREATE VIEW 'test' AS (\s
                            select ts, v+v doubleV, avg(v) from table1 sample by 30s
                            );
                            """);
        });
    }

    @Test
    public void testShowCreateViewFail() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);

            final String query = "select ts, v+v doubleV, avg(v) from " + TABLE1 + " sample by 30s";
            execute("create view test as (" + query + ")");

            assertExceptionNoLeakCheck(
                    "show create test",
                    12,
                    "expected 'TABLE' or 'VIEW' or 'MATERIALIZED VIEW'"
            );
        });
    }

    @Test
    public void testShowCreateViewFail2() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            assertExceptionNoLeakCheck(
                    "show create view " + TABLE1,
                    17,
                    "view name expected, got table name"
            );
        });
    }

    @Test
    public void testShowCreateViewFail3() throws Exception {
        assertException(
                "show create view 'test';",
                17,
                "view does not exist [view=test]"
        );
    }

    @Test
    public void testShowCreateViewFailMatView() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            createMatView("test_mv", "select ts, k, avg(v) as avg from " + TABLE1 + " sample by 30s");
            assertExceptionNoLeakCheck(
                    "show create view test_mv",
                    17,
                    "view name expected, got materialized view name"
            );
        });
    }

    @Test
    public void testViewsConsistentWithMatViewsAndTablesCommands() throws Exception {
        // deterministic: adaptive populates durableEpochSeqTxn/localDurableSeqTxn/lastEpochTs in every
        // wal_tables() row, and lastEpochTs is wall-clock. This test asserts that views(), tables() and
        // wal_tables() agree with each other, which is mode-independent. Same treatment as
        // WalTableSqlTest#testEmptyTruncate.
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        assertMemoryLeak(() -> {
            setCurrentMicros(1750345200000000L);

            createTable(TABLE1);
            createTable(TABLE2);

            final String query1 = "select ts, k, max(v) as v_max from " + TABLE1 + " where v > 4";
            createView(VIEW1, query1, TABLE1);

            final String query2 = VIEW1 + " where v_max > 6";
            createView(VIEW2, query2, TABLE1, VIEW1);

            final String query3 = "select ts, k, max(v) as v_max from " + TABLE1 + " sample by 1m";
            createMatView(VIEW3, query3);

            final String query4 = "select ts, avg(v) as v_avg from " + TABLE2 + " sample by 15m";
            createMatView(VIEW4, query4);

            assertQueryAndDualPlan(
                    """
                            view_name\tview_sql\tview_table_dir_name\tinvalidation_reason\tview_status\tview_status_update_time
                            view1\tselect ts, k, max(v) as v_max from table1 where v > 4\tview1~3\t\tvalid\t2025-06-19T15:00:00.000000Z
                            view2\tview1 where v_max > 6\tview2~4\t\tvalid\t2025-06-19T15:00:00.000000Z
                            """,
                    "views() order by 1",
                    null,
                    true,
                    false,
                    """
                            QUERY PLAN
                            Encode sort
                              keys: [view_name]
                                views()
                            """,
                    BATCH_PLAN_VIEWS_ORDERED
            );

            // The refresh_avg_commit_nanos / refresh_avg_scan_sample_nanos /
            // refresh_avg_scan_range_ts_units / refresh_gap_threshold_ts_units
            // columns hold timing-derived EMA values populated by the
            // immediate refresh that happens in this test setup, so they
            // are not stable across runs. Project the deterministic columns
            // only.
            assertQueryAndDualPlan(
                    """
                            view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_table_dir_name\tinvalidation_reason\tview_status\trefresh_period_hi\trefresh_base_table_txn\tbase_table_txn\trefresh_limit\trefresh_limit_unit\ttimer_time_zone\ttimer_start\ttimer_interval\ttimer_interval_unit\tperiod_length\tperiod_length_unit\tperiod_delay\tperiod_delay_unit
                            view3\timmediate\ttable1\t2025-06-19T15:00:00.000000Z\t2025-06-19T15:00:00.000000Z\tselect ts, k, max(v) as v_max from table1 sample by 1m\tview3~5\t\tvalid\t\t9\t9\t0\t\t\t\t0\t\t0\t\t0\t
                            view4\timmediate\ttable2\t2025-06-19T15:00:00.000000Z\t2025-06-19T15:00:00.000000Z\tselect ts, avg(v) as v_avg from table2 sample by 15m\tview4~6\t\tvalid\t\t9\t9\t0\t\t\t\t0\t\t0\t\t0\t
                            """,
                    "select view_name, refresh_type, base_table_name, last_refresh_start_timestamp, " +
                            "last_refresh_finish_timestamp, view_sql, view_table_dir_name, invalidation_reason, " +
                            "view_status, refresh_period_hi, refresh_base_table_txn, base_table_txn, " +
                            "refresh_limit, refresh_limit_unit, timer_time_zone, timer_start, " +
                            "timer_interval, timer_interval_unit, period_length, period_length_unit, " +
                            "period_delay, period_delay_unit from materialized_views() order by 1",
                    null,
                    true,
                    false,
                    """
                            QUERY PLAN
                            Encode sort
                              keys: [view_name]
                                SelectedRecord
                                    materialized_views()
                            """,
                    """
                            -------------------------------------------------------
                            | Id | Operation       | Table              | Workers |
                            -------------------------------------------------------
                            |  0 | Sort            |                    |       1 |
                            |  1 | └─Function Scan | materialized_views |       1 |
                            -------------------------------------------------------
                            
                              0 - keys: [view_name]
                            """
            );

            assertQueryAndDualPlan(
                    """
                            id	table_name	designatedTimestamp	partitionBy	walEnabled	dedup	ttlValue	ttlUnit	table_suspended	table_type
                            1	table1	ts	DAY	true	false	0	HOUR	false	T
                            2	table2	ts	DAY	true	false	0	HOUR	false	T
                            3	view1		N/A	true	false	0	HOUR	false	V
                            4	view2		N/A	true	false	0	HOUR	false	V
                            5	view3	ts	DAY	true	false	0	HOUR	false	M
                            6	view4	ts	DAY	true	false	0	HOUR	false	M
                            """,
                    "select id,table_name,designatedTimestamp,partitionBy,walEnabled,dedup,ttlValue,ttlUnit,table_suspended,table_type from tables() order by 1",
                    null,
                    true,
                    true,
                    """
                            QUERY PLAN
                            Encode sort
                              keys: [id]
                                SelectedRecord
                                    tables()
                            """,
                    """
                            -------------------------------------------
                            | Id | Operation       | Table  | Workers |
                            -------------------------------------------
                            |  0 | Sort            |        |       1 |
                            |  1 | └─Function Scan | tables |       1 |
                            -------------------------------------------
                            
                              0 - keys: [id]
                            """
            );

            // each materialized view's first refresh writes the view state event that persists its base table id
            // and the data commit
            assertQueryAndDualPlan(
                    """
                            name\tsuspended\twriterTxn\tbufferedTxnSize\tsequencerTxn\terrorTag\terrorMessage\tmemoryPressure\tdurableEpochSeqTxn\trecoveryIncarnation\tlocalDurableSeqTxn\tlastEpochTs
                            table1\tfalse\t9\t0\t9\t\t\t0\t0\t0\t-1\t
                            table2\tfalse\t9\t0\t9\t\t\t0\t0\t0\t-1\t
                            view1\tfalse\t0\t0\t0\t\t\t0\t0\t0\t-1\t
                            view2\tfalse\t0\t0\t0\t\t\t0\t0\t0\t-1\t
                            view3\tfalse\t2\t0\t2\t\t\t0\t0\t0\t-1\t
                            view4\tfalse\t2\t0\t2\t\t\t0\t0\t0\t-1\t
                            """,
                    "wal_tables() order by 1",
                    null,
                    true,
                    false,
                    """
                            QUERY PLAN
                            Encode sort
                              keys: [name]
                                wal_tables()
                            """,
                    """
                            -----------------------------------------------
                            | Id | Operation       | Table      | Workers |
                            -----------------------------------------------
                            |  0 | Sort            |            |       1 |
                            |  1 | └─Function Scan | wal_tables |       1 |
                            -----------------------------------------------
                            
                              0 - keys: [name]
                            """
            );

            assertQueryAndDualPlan(
                    """
                            table_name
                            table1
                            table2
                            view1
                            view2
                            view3
                            view4
                            """,
                    "all_tables() order by 1",
                    null,
                    true,
                    false,
                    """
                            QUERY PLAN
                            Encode sort
                              keys: [table_name]
                                all_tables()
                            """,
                    """
                            -----------------------------------------------
                            | Id | Operation       | Table      | Workers |
                            -----------------------------------------------
                            |  0 | Sort            |            |       1 |
                            |  1 | └─Function Scan | all_tables |       1 |
                            -----------------------------------------------
                            
                              0 - keys: [table_name]
                            """
            );
        });
    }

    @Test
    public void testViewsStatement() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(1750345200000000L);

            createTable(TABLE1);
            createTable(TABLE2);

            assertQueryAndDualPlan(
                    "view_name\tview_sql\tview_table_dir_name\tinvalidation_reason\tview_status\tview_status_update_time\n",
                    "views() order by 1",
                    null,
                    true,
                    false,
                    """
                            QUERY PLAN
                            Encode sort
                              keys: [view_name]
                                views()
                            """,
                    BATCH_PLAN_VIEWS_ORDERED
            );

            final String query1 = "select ts, k, max(v) as v_max from " + TABLE1 + " where v > 4";
            createView(VIEW1, query1, TABLE1);

            final String query2 = VIEW1 + " where v_max > 6";
            createView(VIEW2, query2, TABLE1, VIEW1);

            final String query3 = VIEW2 + " where v_max > 7";
            createView(VIEW3, query3, TABLE1, VIEW1, VIEW2);

            final String query4 = "select date_trunc('hour', ts), avg(v) as v_avg from " + TABLE2;
            createView(VIEW4, query4, TABLE2);

            assertQueryAndDualPlan(
                    """
                            view_name\tview_sql\tview_table_dir_name\tinvalidation_reason\tview_status\tview_status_update_time
                            view1\tselect ts, k, max(v) as v_max from table1 where v > 4\tview1~3\t\tvalid\t2025-06-19T15:00:00.000000Z
                            view2\tview1 where v_max > 6\tview2~4\t\tvalid\t2025-06-19T15:00:00.000000Z
                            view3\tview2 where v_max > 7\tview3~5\t\tvalid\t2025-06-19T15:00:00.000000Z
                            view4\tselect date_trunc('hour', ts), avg(v) as v_avg from table2\tview4~6\t\tvalid\t2025-06-19T15:00:00.000000Z
                            """,
                    "views() order by 1",
                    null,
                    true,
                    false,
                    """
                            QUERY PLAN
                            Encode sort
                              keys: [view_name]
                                views()
                            """,
                    BATCH_PLAN_VIEWS_ORDERED
            );

            execute("DROP VIEW " + VIEW2);
            execute("DROP VIEW " + VIEW4);

            assertQueryAndDualPlan(
                    """
                            view_name\tview_sql\tview_table_dir_name\tinvalidation_reason\tview_status\tview_status_update_time
                            view1\tselect ts, k, max(v) as v_max from table1 where v > 4\tview1~3\t\tvalid\t2025-06-19T15:00:00.000000Z
                            view3\tview2 where v_max > 7\tview3~5\t\tvalid\t2025-06-19T15:00:00.000000Z
                            """,
                    "views() order by 1",
                    null,
                    true,
                    false,
                    """
                            QUERY PLAN
                            Encode sort
                              keys: [view_name]
                                views()
                            """,
                    BATCH_PLAN_VIEWS_ORDERED
            );

            execute("DROP VIEW " + VIEW1);
            execute("DROP VIEW " + VIEW3);

            assertQueryAndDualPlan(
                    "view_name\tview_sql\tview_table_dir_name\tinvalidation_reason\tview_status\tview_status_update_time\n",
                    "views() order by 1",
                    null,
                    true,
                    false,
                    """
                            QUERY PLAN
                            Encode sort
                              keys: [view_name]
                                views()
                            """,
                    BATCH_PLAN_VIEWS_ORDERED
            );
        });
    }
}
