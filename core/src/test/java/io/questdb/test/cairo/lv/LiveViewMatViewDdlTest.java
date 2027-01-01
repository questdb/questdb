/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
 *
 *  Copyright (c) 2014-2019 Appsicle
 *  Copyright (c) 2019-2026 QuestDB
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

package io.questdb.test.cairo.lv;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TxWriter;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.wal.WalEventCursor;
import io.questdb.cairo.wal.WalTxnTypeHandler;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.SqlException;
import io.questdb.std.NumericException;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Live views on a materialized view across the view's own DDL. Live-view invalidation must not change (design,
 * "Behaviour of base and parent operations"): a view DROP COLUMN invalidates only the live views that read the
 * column, as a base DROP COLUMN does; ADD COLUMN, DROP PARTITION, ALTER ... AS, RESUME, CONVERT PARTITION and SET
 * FORMAT leave the live views active and feeding on the view's commits; a FULL refresh that truncates the view
 * invalidates them as a rebuild.
 * <p>
 * A seal of a view partition, which Enterprise's storage policy writes into the view's WAL, makes the partition
 * read-only and leaves the live views active: they follow the view's rows, which keep the sealed partition as it
 * was, also when a refresh's commit holds rows for it that the WAL apply skips. A FULL refresh without REFRESH LIMIT
 * truncates the view, clearing its writable partitions and keeping the read-only ones; because the truncate is the
 * rebuild half of a full refresh, it invalidates the live views. With REFRESH LIMIT, a FULL refresh does not truncate
 * the view, so the live views stay active and follow the replace commits. The tests seal a partition the way
 * Enterprise does: this class's engine applies a downstream WAL event by setting the partition's read-only flag, as
 * {@code MatViewSealedZoneTest} does.
 * <p>
 * The live views sum a column over the current and the three preceding buckets of a key, so expected rows are
 * running sums of the view's buckets.
 */
public class LiveViewMatViewDdlTest extends AbstractLiveViewTest {
    // the view's rows after insertFiveBuckets()
    private static final String FIVE_BUCKETS = """
            ts\tk\tsv\tsw
            2026-01-01T00:00:00.000000Z\ta\t1.0\t10.0
            2026-01-01T01:00:00.000000Z\ta\t2.0\t20.0
            2026-01-02T00:00:00.000000Z\ta\t3.0\t30.0
            2026-01-02T01:00:00.000000Z\ta\t4.0\t40.0
            2026-01-03T00:00:00.000000Z\ta\t5.0\t50.0
            """;
    private static final String LV_V_SQL = "SELECT ts, k, sum(sv) OVER (PARTITION BY k ORDER BY ts "
            + "ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS s FROM mvbase";
    private static final String LV_W_SQL = "SELECT ts, k, sum(sw) OVER (PARTITION BY k ORDER BY ts "
            + "ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS s FROM mvbase";
    // A WAL event type of a downstream distribution, see WalTxnType. Its apply makes the partition at the timestamp in
    // its payload read-only, as Enterprise's PARTITION_SEAL does.
    private static final byte SEAL_TXN_TYPE = 64;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        AbstractCairoTest.engineFactory = configuration -> new CairoEngine(configuration) {
            @Override
            public WalTxnTypeHandler getWalTxnTypeHandler() {
                return LiveViewMatViewDdlTest::applySeal;
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @Test
    public void testAddColumnAndDropPartitionKeepLiveViewActive() throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            createViewAndLiveViews();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                insertTwoBuckets(job);

                execute("ALTER MATERIALIZED VIEW mvbase ADD COLUMN extra INT");
                drainWalAndMatViewQueues();
                driveRefreshToQuiescence(job);
                execute("INSERT INTO base VALUES ('2026-01-01T02:00:00.000000Z', 'a', 3.0, 30.0)");
                drainWalAndMatViewQueues();
                driveRefreshToQuiescence(job);
                assertLiveViewStatus("active", "", "active", "");
                assertQuery("lv_v ORDER BY ts").noLeakCheck().timestamp("ts").expectSize().returns("""
                        ts\tk\ts
                        2026-01-01T00:00:00.000000Z\ta\t1.0
                        2026-01-01T01:00:00.000000Z\ta\t3.0
                        2026-01-01T02:00:00.000000Z\ta\t6.0
                        """);

                // A view DROP PARTITION, like a TTL drop, invalidates no live view.
                execute("INSERT INTO base VALUES ('2026-01-02T00:00:00.000000Z', 'a', 4.0, 40.0)");
                drainWalAndMatViewQueues();
                driveRefreshToQuiescence(job);
                execute("ALTER MATERIALIZED VIEW mvbase DROP PARTITION LIST '2026-01-01'");
                drainWalAndMatViewQueues();
                driveRefreshToQuiescence(job);
                assertLiveViewStatus("active", "", "active", "");
                assertNoRefreshFaults("lv_v");
                assertNoRefreshFaults("lv_w");
            }
        });
    }

    @Test
    public void testAlterAsKeepsLiveViewActiveAndFullInvalidatesIt() throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            createViewAndLiveViews();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                insertTwoBuckets(job);

                // The new SQL doubles sv for the buckets the view refreshes from now on.
                execute("ALTER MATERIALIZED VIEW mvbase AS (SELECT ts, k, sum(v) * 2 AS sv, sum(w) AS sw FROM base SAMPLE BY 1h)");
                drainWalAndMatViewQueues();
                driveRefreshToQuiescence(job);
                execute("INSERT INTO base VALUES ('2026-01-01T02:00:00.000000Z', 'a', 3.0, 30.0)");
                drainWalAndMatViewQueues();
                driveRefreshToQuiescence(job);
                assertLiveViewStatus("active", "", "active", "");
                assertQuery("lv_v ORDER BY ts").noLeakCheck().timestamp("ts").expectSize().returns("""
                        ts\tk\ts
                        2026-01-01T00:00:00.000000Z\ta\t1.0
                        2026-01-01T01:00:00.000000Z\ta\t3.0
                        2026-01-01T02:00:00.000000Z\ta\t9.0
                        """);

                execute("REFRESH MATERIALIZED VIEW mvbase FULL");
                drainWalAndMatViewQueues();
                driveRefreshToQuiescence(job);
                assertLiveViewStatus("invalid", "base materialized view was rebuilt", "invalid", "base materialized view was rebuilt");
            }
            drainWalQueue();
            // FULL rebuilt every bucket with the new SQL
            assertQuery("mvbase ORDER BY ts").noLeakCheck().timestamp("ts").expectSize().returns("""
                    ts\tk\tsv\tsw
                    2026-01-01T00:00:00.000000Z\ta\t2.0\t10.0
                    2026-01-01T01:00:00.000000Z\ta\t4.0\t20.0
                    2026-01-01T02:00:00.000000Z\ta\t6.0\t30.0
                    """);
        });
    }

    @Test
    public void testConvertPartitionAndSetFormatKeepLiveViewsActive() throws Exception {
        // CONVERT PARTITION and SET FORMAT change how the view stores its rows, not the rows. The live views walk past
        // both in the view's WAL and go on feeding on its commits, including the replace commits that late base rows
        // make the refresh write into converted and born-Parquet partitions, which the live views repair from the
        // view's applied rows.
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            createViewAndLiveViews();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                insertTwoBuckets(job);
                execute("INSERT INTO base VALUES ('2026-01-02T00:00:00.000000Z', 'a', 3.0, 30.0)");
                drainWalAndMatViewQueues();
                driveRefreshToQuiescence(job);

                execute("ALTER MATERIALIZED VIEW mvbase CONVERT PARTITION TO PARQUET LIST '2026-01-01'");
                drainWalAndMatViewQueues();
                driveRefreshToQuiescence(job);
                assertLiveViewStatus("active", "", "active", "");
                assertViewPartitions("""
                        name\tisParquet\treadOnly
                        2026-01-01\ttrue\tfalse
                        2026-01-02\tfalse\tfalse
                        """);
                assertLiveViews("""
                        ts\tk\ts
                        2026-01-01T00:00:00.000000Z\ta\t1.0
                        2026-01-01T01:00:00.000000Z\ta\t3.0
                        2026-01-02T00:00:00.000000Z\ta\t6.0
                        """, """
                        ts\tk\ts
                        2026-01-01T00:00:00.000000Z\ta\t10.0
                        2026-01-01T01:00:00.000000Z\ta\t30.0
                        2026-01-02T00:00:00.000000Z\ta\t60.0
                        """);

                // a late row into the Parquet partition: the bucket 00:00 becomes 11 and 110
                execute("INSERT INTO base VALUES ('2026-01-01T00:30:00.000000Z', 'a', 10.0, 100.0)");
                drainWalAndMatViewQueues();
                driveRefreshToQuiescence(job);
                assertLiveViewStatus("active", "", "active", "");
                assertLiveViews("""
                        ts\tk\ts
                        2026-01-01T00:00:00.000000Z\ta\t11.0
                        2026-01-01T01:00:00.000000Z\ta\t13.0
                        2026-01-02T00:00:00.000000Z\ta\t16.0
                        """, """
                        ts\tk\ts
                        2026-01-01T00:00:00.000000Z\ta\t110.0
                        2026-01-01T01:00:00.000000Z\ta\t130.0
                        2026-01-02T00:00:00.000000Z\ta\t160.0
                        """);

                // back to native, and a late row into it: the bucket 01:00 becomes 22 and 220
                execute("ALTER MATERIALIZED VIEW mvbase CONVERT PARTITION TO NATIVE LIST '2026-01-01'");
                drainWalAndMatViewQueues();
                driveRefreshToQuiescence(job);
                assertLiveViewStatus("active", "", "active", "");
                execute("INSERT INTO base VALUES ('2026-01-01T01:30:00.000000Z', 'a', 20.0, 200.0)");
                drainWalAndMatViewQueues();
                driveRefreshToQuiescence(job);
                assertViewPartitions("""
                        name\tisParquet\treadOnly
                        2026-01-01\tfalse\tfalse
                        2026-01-02\tfalse\tfalse
                        """);
                assertLiveViewStatus("active", "", "active", "");
                assertLiveViews("""
                        ts\tk\ts
                        2026-01-01T00:00:00.000000Z\ta\t11.0
                        2026-01-01T01:00:00.000000Z\ta\t33.0
                        2026-01-02T00:00:00.000000Z\ta\t36.0
                        """, """
                        ts\tk\ts
                        2026-01-01T00:00:00.000000Z\ta\t110.0
                        2026-01-01T01:00:00.000000Z\ta\t330.0
                        2026-01-02T00:00:00.000000Z\ta\t360.0
                        """);
                // neither conversion changes the view's metadata, so no refresh cycle failed
                assertNoRefreshFaults("lv_v");
                assertNoRefreshFaults("lv_w");

                // The partition of a new day is born in Parquet, and a late row replaces its bucket: 44 and 440.
                execute("ALTER MATERIALIZED VIEW mvbase SET FORMAT PARQUET");
                drainWalAndMatViewQueues();
                driveRefreshToQuiescence(job);
                assertLiveViewStatus("active", "", "active", "");
                execute("INSERT INTO base VALUES ('2026-01-03T00:00:00.000000Z', 'a', 4.0, 40.0)");
                drainWalAndMatViewQueues();
                driveRefreshToQuiescence(job);
                assertLiveViews("""
                        ts\tk\ts
                        2026-01-01T00:00:00.000000Z\ta\t11.0
                        2026-01-01T01:00:00.000000Z\ta\t33.0
                        2026-01-02T00:00:00.000000Z\ta\t36.0
                        2026-01-03T00:00:00.000000Z\ta\t40.0
                        """, """
                        ts\tk\ts
                        2026-01-01T00:00:00.000000Z\ta\t110.0
                        2026-01-01T01:00:00.000000Z\ta\t330.0
                        2026-01-02T00:00:00.000000Z\ta\t360.0
                        2026-01-03T00:00:00.000000Z\ta\t400.0
                        """);
                execute("INSERT INTO base VALUES ('2026-01-03T00:30:00.000000Z', 'a', 40.0, 400.0)");
                drainWalAndMatViewQueues();
                driveRefreshToQuiescence(job);
                assertViewPartitions("""
                        name\tisParquet\treadOnly
                        2026-01-01\tfalse\tfalse
                        2026-01-02\tfalse\tfalse
                        2026-01-03\ttrue\tfalse
                        """);
                assertLiveViewStatus("active", "", "active", "");
                assertLiveViews("""
                        ts\tk\ts
                        2026-01-01T00:00:00.000000Z\ta\t11.0
                        2026-01-01T01:00:00.000000Z\ta\t33.0
                        2026-01-02T00:00:00.000000Z\ta\t36.0
                        2026-01-03T00:00:00.000000Z\ta\t80.0
                        """, """
                        ts\tk\ts
                        2026-01-01T00:00:00.000000Z\ta\t110.0
                        2026-01-01T01:00:00.000000Z\ta\t330.0
                        2026-01-02T00:00:00.000000Z\ta\t360.0
                        2026-01-03T00:00:00.000000Z\ta\t800.0
                        """);
                // SET FORMAT rewrites the view's _meta. The live views' first replay after it meets the new metadata
                // version and recompiles, as after any metadata change of their base, without charging a retry.
                for (String liveViewName : new String[]{"lv_v", "lv_w"}) {
                    final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance(liveViewName);
                    Assert.assertEquals(liveViewName, 1, instance.getRefreshFaultCount());
                    Assert.assertEquals(liveViewName, 0, instance.getFlushRetryCount());
                }
            }
        });
    }

    @Test
    public void testDropColumnInvalidatesOnlyLiveViewReadingIt() throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            createViewAndLiveViews();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                insertTwoBuckets(job);
                assertQuery("lv_w ORDER BY ts").noLeakCheck().timestamp("ts").expectSize().returns("""
                        ts\tk\ts
                        2026-01-01T00:00:00.000000Z\ta\t10.0
                        2026-01-01T01:00:00.000000Z\ta\t30.0
                        """);

                execute("ALTER MATERIALIZED VIEW mvbase DROP COLUMN sw");
                drainWalAndMatViewQueues();
                driveRefreshToQuiescence(job);
                assertLiveViewStatus("active", "", "invalid", "drop column operation [column=sw]");

                execute("INSERT INTO base VALUES ('2026-01-01T02:00:00.000000Z', 'a', 3.0, 30.0)");
                drainWalAndMatViewQueues();
                driveRefreshToQuiescence(job);
                assertLiveViewStatus("active", "", "invalid", "drop column operation [column=sw]");
                assertQuery("lv_v ORDER BY ts").noLeakCheck().timestamp("ts").expectSize().returns("""
                        ts\tk\ts
                        2026-01-01T00:00:00.000000Z\ta\t1.0
                        2026-01-01T01:00:00.000000Z\ta\t3.0
                        2026-01-01T02:00:00.000000Z\ta\t6.0
                        """);
                assertNoRefreshFaults("lv_v");
            }
        });
    }

    @Test
    public void testFullRefreshWithRefreshLimitAndSealedPartitionKeepsLiveViewsActive() throws Exception {
        // With REFRESH LIMIT set, a FULL refresh does not truncate the view, so the live views stay active and follow
        // the replace commits while the sealed day keeps its rows.
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            createViewAndLiveViews();
            execute("ALTER MATERIALIZED VIEW mvbase SET REFRESH LIMIT 30 DAYS");
            drainWalAndMatViewQueues();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                insertFiveBuckets(job);
                seal("2026-01-02");
                driveRefreshToQuiescence(job);

                // base drops 2026-01-02 (sealed) and updates 2026-01-03; 2026-01-01 stays in base
                execute("ALTER TABLE base DROP PARTITION LIST '2026-01-02'");
                execute("INSERT INTO base VALUES ('2026-01-03T05:00:00.000000Z', 'a', 100.0, 1000.0)");
                drainWalQueue();
                execute("REFRESH MATERIALIZED VIEW mvbase FULL");
                drainWalAndMatViewQueues();
                driveRefreshToQuiescence(job);

                assertLiveViewStatus("active", "", "active", "");
                assertQuery("mvbase ORDER BY ts").noLeakCheck().timestamp("ts").expectSize().returns("""
                        ts\tk\tsv\tsw
                        2026-01-01T00:00:00.000000Z\ta\t1.0\t10.0
                        2026-01-01T01:00:00.000000Z\ta\t2.0\t20.0
                        2026-01-02T00:00:00.000000Z\ta\t3.0\t30.0
                        2026-01-02T01:00:00.000000Z\ta\t4.0\t40.0
                        2026-01-03T00:00:00.000000Z\ta\t5.0\t50.0
                        2026-01-03T05:00:00.000000Z\ta\t100.0\t1000.0
                        """);
                assertViewPartitions("""
                        name\tisParquet\treadOnly
                        2026-01-01\tfalse\tfalse
                        2026-01-02\tfalse\ttrue
                        2026-01-03\tfalse\tfalse
                        """);
                assertLiveViews("""
                        ts\tk\ts
                        2026-01-01T00:00:00.000000Z\ta\t1.0
                        2026-01-01T01:00:00.000000Z\ta\t3.0
                        2026-01-02T00:00:00.000000Z\ta\t6.0
                        2026-01-02T01:00:00.000000Z\ta\t10.0
                        2026-01-03T00:00:00.000000Z\ta\t14.0
                        2026-01-03T05:00:00.000000Z\ta\t112.0
                        """, """
                        ts\tk\ts
                        2026-01-01T00:00:00.000000Z\ta\t10.0
                        2026-01-01T01:00:00.000000Z\ta\t30.0
                        2026-01-02T00:00:00.000000Z\ta\t60.0
                        2026-01-02T01:00:00.000000Z\ta\t100.0
                        2026-01-03T00:00:00.000000Z\ta\t140.0
                        2026-01-03T05:00:00.000000Z\ta\t1120.0
                        """);
                assertNoRefreshFaults("lv_v");
                assertNoRefreshFaults("lv_w");
            }
        });
    }

    @Test
    public void testFullRefreshWithSealedPartitionInvalidatesLiveViews() throws Exception {
        // A FULL refresh without REFRESH LIMIT truncates the view, clearing the writable partitions while keeping the
        // sealed day, and rebuilds the writable rows from the base. Because the truncate is the rebuild half of a full
        // refresh, it invalidates the live views.
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            createViewAndLiveViews();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                insertFiveBuckets(job);
                seal("2026-01-02");
                driveRefreshToQuiescence(job);

                // the base keeps one new row only
                execute("TRUNCATE TABLE base");
                execute("INSERT INTO base VALUES ('2026-01-03T05:00:00.000000Z', 'a', 100.0, 1000.0)");
                drainWalQueue();
                execute("REFRESH MATERIALIZED VIEW mvbase FULL");
                drainWalAndMatViewQueues();
                driveRefreshToQuiescence(job);

                assertLiveViewStatus("invalid", "base materialized view was rebuilt", "invalid", "base materialized view was rebuilt");
                assertQuery("mvbase ORDER BY ts").noLeakCheck().timestamp("ts").expectSize().returns("""
                        ts\tk\tsv\tsw
                        2026-01-02T00:00:00.000000Z\ta\t3.0\t30.0
                        2026-01-02T01:00:00.000000Z\ta\t4.0\t40.0
                        2026-01-03T05:00:00.000000Z\ta\t100.0\t1000.0
                        """);
                assertViewPartitions("""
                        name\tisParquet\treadOnly
                        2026-01-02\tfalse\ttrue
                        2026-01-03\tfalse\tfalse
                        """);
            }
        });
    }

    @Test
    public void testFullRefreshTruncateRacingSealInvalidatesLiveViews() throws Exception {
        // A seal sequenced in the view's WAL before a FULL refresh's TRUNCATE applies first. The TRUNCATE keeps the
        // sealed day and clears the writable ones, and invalidates the live views as a rebuild.
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            createViewAndLiveViews();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                insertFiveBuckets(job);

                appendSeal("2026-01-02");
                execute("REFRESH MATERIALIZED VIEW mvbase FULL");
                drainMatViewQueue(engine);
                drainWalQueue();
                driveRefreshToQuiescence(job);

                assertLiveViewStatus("invalid", "base materialized view was rebuilt", "invalid", "base materialized view was rebuilt");
            }
            drainWalQueue();
            assertQuery("mvbase ORDER BY ts").noLeakCheck().timestamp("ts").expectSize().returns(FIVE_BUCKETS);
            assertViewPartitions("""
                    name\tisParquet\treadOnly
                    2026-01-01\tfalse\tfalse
                    2026-01-02\tfalse\ttrue
                    2026-01-03\tfalse\tfalse
                    """);
        });
    }

    @Test
    public void testResumeCatchUpFeedsLiveView() throws Exception {
        // The view is invalid while the base receives a row; RESUME catches it up, and the live view consumes the
        // catch-up refresh's commit like any other.
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            createViewAndLiveViews();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                insertTwoBuckets(job);

                engine.getMatViewStateStore().enqueueInvalidate(engine.verifyTableName("mvbase"), "test invalidation");
                drainWalAndMatViewQueues();
                execute("INSERT INTO base VALUES ('2026-01-01T02:00:00.000000Z', 'a', 3.0, 30.0)");
                drainWalAndMatViewQueues();
                driveRefreshToQuiescence(job);
                // the invalid view did not refresh, so the live view has nothing new
                assertQuery("lv_v ORDER BY ts").noLeakCheck().timestamp("ts").expectSize().returns("""
                        ts\tk\ts
                        2026-01-01T00:00:00.000000Z\ta\t1.0
                        2026-01-01T01:00:00.000000Z\ta\t3.0
                        """);

                execute("REFRESH MATERIALIZED VIEW mvbase RESUME");
                drainWalAndMatViewQueues();
                driveRefreshToQuiescence(job);
                assertLiveViewStatus("active", "", "active", "");
                assertQuery("lv_v ORDER BY ts").noLeakCheck().timestamp("ts").expectSize().returns("""
                        ts\tk\ts
                        2026-01-01T00:00:00.000000Z\ta\t1.0
                        2026-01-01T01:00:00.000000Z\ta\t3.0
                        2026-01-01T02:00:00.000000Z\ta\t6.0
                        """);
                assertNoRefreshFaults("lv_v");
            }
        });
    }

    @Test
    public void testSealKeepsLiveViewsOnTheViewRows() throws Exception {
        // A seal is a downstream event in the view's WAL, which the live views walk past. The refresh leaves the
        // sealed day out, so late base rows reach the live views only through the writable days. A refresh that read
        // the view's partitions before a seal applied writes rows for the sealed day into a commit after the seal; the
        // WAL apply skips them, and the live views, which drain the view's WAL, end on the view's applied rows.
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        // wal_transactions() reports the timestamp range and the row count of a transaction only from the chunked
        // sequencer log
        setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 100);
        assertMemoryLeak(() -> {
            createViewAndLiveViews();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                insertTwoBuckets(job);
                execute("INSERT INTO base VALUES ('2026-01-02T00:00:00.000000Z', 'a', 3.0, 30.0)");
                drainWalAndMatViewQueues();
                driveRefreshToQuiescence(job);
                seal("2026-01-01");
                driveRefreshToQuiescence(job);
                assertLiveViewStatus("active", "", "active", "");

                // late rows into the sealed day, which the refresh leaves out, and into 2026-01-02
                execute("""
                        INSERT INTO base VALUES
                        ('2026-01-01T00:30:00.000000Z', 'a', 10.0, 100.0),
                        ('2026-01-02T00:30:00.000000Z', 'a', 10.0, 100.0)
                        """);
                drainWalAndMatViewQueues();
                driveRefreshToQuiescence(job);
                assertLiveViewStatus("active", "", "active", "");
                assertLiveViews("""
                        ts\tk\ts
                        2026-01-01T00:00:00.000000Z\ta\t1.0
                        2026-01-01T01:00:00.000000Z\ta\t3.0
                        2026-01-02T00:00:00.000000Z\ta\t16.0
                        """, """
                        ts\tk\ts
                        2026-01-01T00:00:00.000000Z\ta\t10.0
                        2026-01-01T01:00:00.000000Z\ta\t30.0
                        2026-01-02T00:00:00.000000Z\ta\t160.0
                        """);

                // A late row into 2026-01-02 and a row of a new day. The refresh runs while the seal of 2026-01-02
                // waits in the view's WAL, so its commit after the seal holds a row of the sealed day.
                execute("""
                        INSERT INTO base VALUES
                        ('2026-01-02T00:40:00.000000Z', 'a', 100.0, 1000.0),
                        ('2026-01-03T00:00:00.000000Z', 'a', 4.0, 40.0)
                        """);
                drainWalQueue();
                final long sealSeqTxn = appendSeal("2026-01-02");
                drainMatViewQueue(engine);
                assertQuery("SELECT count() FROM wal_transactions('mvbase') WHERE sequencerTxn > " + sealSeqTxn
                        + " AND rowCount > 0 AND minTimestamp < '2026-01-03' AND maxTimestamp >= '2026-01-02'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n1\n");
                // the live views drain the view's WAL before the apply too
                advanceClockToNextRefreshPass();
                drainJob(job);
                drainWalQueue();
                driveRefreshToQuiescence(job);

                assertLiveViewStatus("active", "", "active", "");
                assertQuery("mvbase ORDER BY ts").noLeakCheck().timestamp("ts").expectSize().returns("""
                        ts\tk\tsv\tsw
                        2026-01-01T00:00:00.000000Z\ta\t1.0\t10.0
                        2026-01-01T01:00:00.000000Z\ta\t2.0\t20.0
                        2026-01-02T00:00:00.000000Z\ta\t13.0\t130.0
                        2026-01-03T00:00:00.000000Z\ta\t4.0\t40.0
                        """);
                assertViewPartitions("""
                        name\tisParquet\treadOnly
                        2026-01-01\tfalse\ttrue
                        2026-01-02\tfalse\ttrue
                        2026-01-03\tfalse\tfalse
                        """);
                assertLiveViews("""
                        ts\tk\ts
                        2026-01-01T00:00:00.000000Z\ta\t1.0
                        2026-01-01T01:00:00.000000Z\ta\t3.0
                        2026-01-02T00:00:00.000000Z\ta\t16.0
                        2026-01-03T00:00:00.000000Z\ta\t20.0
                        """, """
                        ts\tk\ts
                        2026-01-01T00:00:00.000000Z\ta\t10.0
                        2026-01-01T01:00:00.000000Z\ta\t30.0
                        2026-01-02T00:00:00.000000Z\ta\t160.0
                        2026-01-03T00:00:00.000000Z\ta\t200.0
                        """);
                assertNoRefreshFaults("lv_v");
                assertNoRefreshFaults("lv_w");
            }
        });
    }

    // Sequences a seal of the view's partition of the given day in the view's WAL, without applying it, and returns
    // the seal's seqTxn.
    private static long appendSeal(String day) {
        final TableToken viewToken = engine.verifyTableName("mvbase");
        try (WalWriter walWriter = engine.getWalWriter(viewToken)) {
            final long partitionTimestamp = MicrosTimestampDriver.floor(day);
            walWriter.appendCustomEvent(SEAL_TXN_TYPE, mem -> mem.putLong(partitionTimestamp));
        } catch (NumericException e) {
            throw new AssertionError(e);
        }
        return engine.getTableSequencerAPI().lastTxn(viewToken);
    }

    private static int applySeal(byte walTxnType, TableWriter writer, WalEventCursor cursor, long seqTxn) {
        Assert.assertEquals(SEAL_TXN_TYPE, walTxnType);
        final long partitionTimestamp = Unsafe.getLong(cursor.getUnknownInfo().getPayloadAddr());
        final TxWriter txWriter = writer.getTxWriter();
        txWriter.setPartitionReadOnlyByTimestamp(partitionTimestamp, true);
        txWriter.bumpPartitionTableVersion();
        writer.commitSeqTxn(seqTxn);
        return 0;
    }

    // A view of hourly sums of v and w, and two live views: lv_v over sv, lv_w over sw. Both start before any row,
    // so they consume the view's commits incrementally.
    private static void createViewAndLiveViews() throws SqlException {
        execute("CREATE TABLE base (ts TIMESTAMP, k SYMBOL, v DOUBLE, w DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE MATERIALIZED VIEW mvbase AS (SELECT ts, k, sum(v) AS sv, sum(w) AS sw FROM base SAMPLE BY 1h) PARTITION BY DAY");
        drainWalAndMatViewQueues();
        setCurrentMicros(0L);
        execute("CREATE LIVE VIEW lv_v FLUSH EVERY 100ms START FROM NOW AS " + LV_V_SQL);
        execute("CREATE LIVE VIEW lv_w FLUSH EVERY 100ms START FROM NOW AS " + LV_W_SQL);
    }

    private void assertLiveViewStatus(String vStatus, String vReason, String wStatus, String wReason) throws Exception {
        assertQuery("SELECT view_name, view_status, invalidation_reason FROM live_views() ORDER BY view_name")
                .noLeakCheck()
                .returns("view_name\tview_status\tinvalidation_reason\n"
                        + "lv_v\t" + vStatus + '\t' + vReason + '\n'
                        + "lv_w\t" + wStatus + '\t' + wReason + '\n');
    }

    // Asserts the rows of lv_v and lv_w, and that each equals its SQL over the view's rows.
    private void assertLiveViews(String expectedV, String expectedW) throws Exception {
        assertQuery("lv_v ORDER BY ts").noLeakCheck().timestamp("ts").expectSize().returns(expectedV);
        assertQuery("lv_w ORDER BY ts").noLeakCheck().timestamp("ts").expectSize().returns(expectedW);
        assertQuery("(" + LV_V_SQL + ") ORDER BY ts").noLeakCheck().timestamp("ts").noRandomAccess().expectSize().returns(expectedV);
        assertQuery("(" + LV_W_SQL + ") ORDER BY ts").noLeakCheck().timestamp("ts").noRandomAccess().expectSize().returns(expectedW);
    }

    private void assertViewPartitions(String expected) throws Exception {
        assertQuery("SELECT name, isParquet, readOnly FROM table_partitions('mvbase') ORDER BY name")
                .noLeakCheck()
                .expectSize()
                .returns(expected);
    }

    // Buckets a@00:00 (v 1, w 10) and a@01:00 (v 2, w 20) of 2026-01-01, a@00:00 (v 3, w 30) and a@01:00 (v 4, w 40)
    // of 2026-01-02, and a@00:00 (v 5, w 50) of 2026-01-03.
    private void insertFiveBuckets(LiveViewRefreshJob job) throws Exception {
        insertTwoBuckets(job);
        execute("""
                INSERT INTO base VALUES
                ('2026-01-02T00:00:00.000000Z', 'a', 3.0, 30.0),
                ('2026-01-02T01:00:00.000000Z', 'a', 4.0, 40.0),
                ('2026-01-03T00:00:00.000000Z', 'a', 5.0, 50.0)
                """);
        drainWalAndMatViewQueues();
        driveRefreshToQuiescence(job);
        assertQuery("mvbase ORDER BY ts").noLeakCheck().timestamp("ts").expectSize().returns(FIVE_BUCKETS);
        assertLiveViews("""
                ts\tk\ts
                2026-01-01T00:00:00.000000Z\ta\t1.0
                2026-01-01T01:00:00.000000Z\ta\t3.0
                2026-01-02T00:00:00.000000Z\ta\t6.0
                2026-01-02T01:00:00.000000Z\ta\t10.0
                2026-01-03T00:00:00.000000Z\ta\t14.0
                """, """
                ts\tk\ts
                2026-01-01T00:00:00.000000Z\ta\t10.0
                2026-01-01T01:00:00.000000Z\ta\t30.0
                2026-01-02T00:00:00.000000Z\ta\t60.0
                2026-01-02T01:00:00.000000Z\ta\t100.0
                2026-01-03T00:00:00.000000Z\ta\t140.0
                """);
    }

    // Buckets a@00:00 (v 1, w 10) and a@01:00 (v 2, w 20).
    private void insertTwoBuckets(LiveViewRefreshJob job) throws Exception {
        execute("""
                INSERT INTO base VALUES
                ('2026-01-01T00:00:00.000000Z', 'a', 1.0, 10.0),
                ('2026-01-01T01:00:00.000000Z', 'a', 2.0, 20.0)
                """);
        drainWalAndMatViewQueues();
        driveRefreshToQuiescence(job);
        assertQuery("lv_v ORDER BY ts").noLeakCheck().timestamp("ts").expectSize().returns("""
                ts\tk\ts
                2026-01-01T00:00:00.000000Z\ta\t1.0
                2026-01-01T01:00:00.000000Z\ta\t3.0
                """);
    }

    // Seals the view's partition of the given day through the view's WAL, and applies the seal.
    private void seal(String day) throws Exception {
        appendSeal(day);
        drainWalQueue();
        assertQuery("SELECT readOnly FROM table_partitions('mvbase') WHERE name = '" + day + "'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("readOnly\ntrue\n");
    }
}
