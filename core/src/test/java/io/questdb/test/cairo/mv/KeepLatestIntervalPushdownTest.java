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

package io.questdb.test.cairo.mv;

import io.questdb.PropertyKey;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.TestTimestampType;
import io.questdb.test.std.TestFilesFacadeImpl;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;

@RunWith(Parameterized.class)
public class KeepLatestIntervalPushdownTest extends AbstractCairoTest {
    private final TestTimestampType timestampType;

    public KeepLatestIntervalPushdownTest(TestTimestampType timestampType) {
        this.timestampType = timestampType;
    }

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> data() {
        return Arrays.asList(new Object[][]{
                {TestTimestampType.MICRO},
                {TestTimestampType.NANO}
        });
    }

    @Before
    public void setUp() {
        super.setUp();
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
    }

    @Test
    public void testAllRowsOlderThanLowerBound() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor("2026-01-10T15:00:00.000000Z"));
            createOrdersAndKeepLatestView("BTCSOrderID", false);
            execute("""
                    INSERT INTO orders VALUES
                    ('2026-01-01T10:00:00.000000Z', 'o1', 'BTC-USD', 'EX1', 'NEW', 'c1', 'a1'),
                    ('2026-01-02T10:00:00.000000Z', 'o2', 'BTC-USD', 'EX1', 'FILLED', 'c2', 'a2')
                    """);
            drainWalAndMatViewQueues();

            String sql = "SELECT BTCSOrderID, OrdStatus FROM mv WHERE TransactTime >= dateadd('h', -1, now())";
            assertQuery(sql)
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("BTCSOrderID\tOrdStatus\n");
        });
    }

    @Test
    public void testAliasedTimestampAndVirtualProjection() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor("2026-01-05T15:00:00.000000Z"));
            execute("CREATE TABLE t (ts " + timestampType.getTypeName()
                    + ", k VARCHAR, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2026-01-01T10:00:00.000000Z', 'k1', 10.0),
                    ('2026-01-05T14:30:00.000000Z', 'k1', 20.0),
                    ('2026-01-05T14:45:00.000000Z', 'k2', 3.0)
                    """);

            // Renamed timestamp in LATEST ON subquery
            String aliasedSql = """
                    SELECT k, price FROM (
                        SELECT ts AS t_alias, k, price FROM t LATEST ON ts PARTITION BY k
                    ) WHERE t_alias >= dateadd('h', -1, now())
                    """;
            assertQuery(aliasedSql)
                    .withPlanContaining("Interval backward scan on: t")
                    .returns("""
                            k\tprice
                            k1\t20.0
                            k2\t3.0
                            """);

            // Virtual projection column alongside timestamp filter
            String virtualSql = """
                    SELECT k, p2 FROM (
                        SELECT ts, k, price * 2 AS p2 FROM t LATEST ON ts PARTITION BY k
                    ) WHERE ts >= dateadd('h', -1, now()) AND p2 > 10.0
                    """;
            assertQuery(virtualSql)
                    .withPlanContaining("Interval backward scan on: t")
                    .returns("""
                            k\tp2
                            k1\t40.0
                            """);
        });
    }

    @Test
    public void testBindVariableReusedFactory() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersAndKeepLatestView("BTCSOrderID", false);
            execute("""
                    INSERT INTO orders VALUES
                    ('2026-01-01T10:00:00.000000Z', 'o1', 'BTC-USD', 'EX1', 'NEW', 'c1', 'a1'),
                    ('2026-01-02T10:00:00.000000Z', 'o2', 'BTC-USD', 'EX1', 'NEW', 'c2', 'a2'),
                    ('2026-01-03T10:00:00.000000Z', 'o3', 'BTC-USD', 'EX1', 'FILLED', 'c3', 'a3'),
                    ('2026-01-04T10:00:00.000000Z', 'o1', 'BTC-USD', 'EX1', 'FILLED', 'c1', 'a1')
                    """);
            drainWalAndMatViewQueues();

            String sql = "SELECT BTCSOrderID, OrdStatus FROM mv WHERE TransactTime >= :lo";
            bindVariableService.setTimestamp("lo", MicrosTimestampDriver.floor("2026-01-03T00:00:00.000000Z"));
            assertQuery(sql).assertsPlanContaining("Interval backward scan on: mv");

            try (RecordCursorFactory factory = select(sql)) {
                assertFactory(factory).withContext(sqlExecutionContext).returns("""
                        BTCSOrderID\tOrdStatus
                        o3\tFILLED
                        o1\tFILLED
                        """);

                bindVariableService.setTimestamp("lo", MicrosTimestampDriver.floor("2026-01-04T00:00:00.000000Z"));
                assertFactory(factory).withContext(sqlExecutionContext).returns("""
                        BTCSOrderID\tOrdStatus
                        o1\tFILLED
                        """);

                // NULL bind variable yields empty result
                bindVariableService.setTimestamp("lo", Long.MIN_VALUE);
                assertFactory(factory).withContext(sqlExecutionContext).returns("BTCSOrderID\tOrdStatus\n");

                // Earlier bind variable sees older latest rows again
                bindVariableService.setTimestamp("lo", MicrosTimestampDriver.floor("2026-01-02T00:00:00.000000Z"));
                assertFactory(factory).withContext(sqlExecutionContext).returns("""
                        BTCSOrderID\tOrdStatus
                        o2\tNEW
                        o3\tFILLED
                        o1\tFILLED
                        """);
            }
        });
    }

    @Test
    public void testBoundaryAndTieBreaking() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersAndKeepLatestView("BTCSOrderID", false);
            execute("""
                    INSERT INTO orders VALUES
                    ('2026-01-01T12:00:00.000000Z', 'o1', 'BTC-USD', 'EX1', 'OLD', 'c1', 'a1'),
                    ('2026-01-02T00:00:00.000000Z', 'o1', 'BTC-USD', 'EX1', 'FIRST_AT_BOUND', 'c1', 'a1'),
                    ('2026-01-02T00:00:00.000000Z', 'o1', 'BTC-USD', 'EX1', 'SECOND_AT_BOUND', 'c1', 'a1'),
                    ('2026-01-02T00:00:00.000000Z', 'o2', 'BTC-USD', 'EX1', 'AT_BOUND', 'c2', 'a2'),
                    ('2026-01-02T00:00:01.000000Z', 'o3', 'BTC-USD', 'EX1', 'AFTER_BOUND', 'c3', 'a3')
                    """);
            drainWalAndMatViewQueues();

            // Inclusive >= includes ties at exact boundary and picks last tie row
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE TransactTime >= '2026-01-02T00:00:00.000000Z'")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("""
                            BTCSOrderID\tOrdStatus
                            o1\tSECOND_AT_BOUND
                            o2\tAT_BOUND
                            o3\tAFTER_BOUND
                            """);

            // Strict > excludes exact boundary rows
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE TransactTime > '2026-01-02T00:00:00.000000Z'")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("""
                            BTCSOrderID\tOrdStatus
                            o3\tAFTER_BOUND
                            """);

            // Contradiction yields empty table scan
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE TransactTime >= '2026-01-05' AND TransactTime < '2026-01-02'")
                    .returns("BTCSOrderID\tOrdStatus\n");

            // NULL bound yields empty
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE TransactTime >= NULL")
                    .returns("BTCSOrderID\tOrdStatus\n");
        });
    }

    @Test
    public void testColumnComparisonAndUnstableBoundsNotPushed() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts " + timestampType.getTypeName()
                    + ", other_ts " + timestampType.getTypeName()
                    + ", k VARCHAR, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM t) EXPIRE ROWS KEEP LATEST PARTITION BY k");
            execute("""
                    INSERT INTO t VALUES
                    ('2026-01-01T10:00:00.000000Z', '2026-01-01T09:00:00.000000Z', 'k1', 1),
                    ('2026-01-02T10:00:00.000000Z', '2026-01-02T11:00:00.000000Z', 'k1', 2),
                    ('2026-01-02T10:00:00.000000Z', '2026-01-02T09:00:00.000000Z', 'k2', 3)
                    """);
            drainWalAndMatViewQueues();

            // ts >= other_ts must NOT be pushed: k1's latest row (v=2) fails ts >= other_ts,
            // so k1 must NOT surface its older row (v=1).
            assertQuery("SELECT k, v FROM mv WHERE ts >= other_ts")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("""
                            k\tv
                            k2\t3
                            """);

            // Unstable systimestamp() must NOT be pushed
            setCurrentMicros(MicrosTimestampDriver.floor("2026-01-02T00:00:00.000000Z"));
            assertQuery("SELECT k, v FROM mv WHERE ts >= systimestamp()")
                    .assertsPlanContaining("Frame backward scan on: mv");

            // Scalar subquery must NOT be pushed (no double-execution)
            assertQuery("SELECT k, v FROM mv WHERE ts >= (SELECT max(ts) FROM t)")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("""
                            k\tv
                            k1\t2
                            k2\t3
                            """);
        });
    }

    @Test
    public void testCompositeKeyAndNullKeys() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor("2026-01-05T15:00:00.000000Z"));
            createOrdersAndKeepLatestView("ClientID, BTCSOrderID", false);
            execute("""
                    INSERT INTO orders VALUES
                    ('2026-01-01T10:00:00.000000Z', 'o1', 'BTC-USD', 'EX1', 'OLD', 'c1', 'a1'),
                    ('2026-01-01T10:00:00.000000Z', NULL, 'BTC-USD', 'EX1', 'OLD_NULL', NULL, 'a1'),
                    ('2026-01-05T14:30:00.000000Z', 'o1', 'BTC-USD', 'EX1', 'NEW', 'c1', 'a1'),
                    ('2026-01-05T14:40:00.000000Z', NULL, 'BTC-USD', 'EX1', 'NEW_NULL', NULL, 'a1')
                    """);
            drainWalAndMatViewQueues();

            assertQuery("SELECT ClientID, BTCSOrderID, OrdStatus FROM mv WHERE TransactTime >= dateadd('h', -1, now())")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("""
                            ClientID\tBTCSOrderID\tOrdStatus
                            c1\to1\tNEW
                            \t\tNEW_NULL
                            """);
        });
    }

    @Test
    public void testDisjointOrWithGapUpdate() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersAndKeepLatestView("BTCSOrderID", false);
            execute("""
                    INSERT INTO orders VALUES
                    ('2026-01-01T10:00:00.000000Z', 'o_old', 'BTC-USD', 'EX1', 'NEW', 'c1', 'a1'),
                    ('2026-01-02T10:00:00.000000Z', 'o_gap', 'BTC-USD', 'EX1', 'DAY2', 'c1', 'a1'),
                    ('2026-01-02T11:00:00.000000Z', 'o_day2', 'BTC-USD', 'EX1', 'DAY2', 'c1', 'a1'),
                    ('2026-01-03T10:00:00.000000Z', 'o_gap', 'BTC-USD', 'EX1', 'DAY3_IN_GAP', 'c1', 'a1'),
                    ('2026-01-04T10:00:00.000000Z', 'o_day4', 'BTC-USD', 'EX1', 'DAY4', 'c1', 'a1'),
                    ('2026-01-05T10:00:00.000000Z', 'o_day4', 'BTC-USD', 'EX1', 'DAY5_AFTER', 'c1', 'a1')
                    """);
            drainWalAndMatViewQueues();

            // Disjoint OR: [Jan 2] OR [Jan 4].
            // - o_gap was updated on Jan 3 (in the gap!) -> must NOT surface its Jan 2 row!
            // - o_day4 was updated on Jan 5 (after the window!) -> must NOT surface its Jan 4 row!
            // - o_day2's latest row IS on Jan 2 -> MUST be returned!
            // - Jan 1 partition is before minLo (Jan 2) -> skipped!
            String sql = "SELECT BTCSOrderID, OrdStatus FROM mv WHERE TransactTime IN '2026-01-02' OR TransactTime IN '2026-01-04'";
            assertQuery(sql)
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("""
                            BTCSOrderID\tOrdStatus
                            o_day2\tDAY2
                            """);
        });
    }

    @Test
    public void testEmptyTable() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor("2026-01-05T15:00:00.000000Z"));
            createOrdersAndKeepLatestView("BTCSOrderID", false);
            drainWalAndMatViewQueues();

            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE TransactTime >= dateadd('h', -1, now())")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("BTCSOrderID\tOrdStatus\n");
        });
    }

    @Test
    public void testFutureRowsWithNowAndTodayWindows() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor("2026-01-05T15:00:00.000000Z"));
            createOrdersAndKeepLatestView("BTCSOrderID", false);
            execute("""
                    INSERT INTO orders VALUES
                    ('2026-01-01T10:00:00.000000Z', 'o_old', 'BTC-USD', 'EX1', 'OLD', 'c1', 'a1'),
                    ('2026-01-05T14:30:00.000000Z', 'o_active', 'BTC-USD', 'EX1', 'TODAY', 'c1', 'a1'),
                    ('2026-01-05T14:30:00.000000Z', 'o_future_now', 'BTC-USD', 'EX1', 'BEFORE_NOW', 'c1', 'a1'),
                    ('2026-01-05T16:00:00.000000Z', 'o_future_now', 'BTC-USD', 'EX1', 'AFTER_NOW_TODAY', 'c1', 'a1'),
                    ('2026-01-05T14:30:00.000000Z', 'o_tomorrow', 'BTC-USD', 'EX1', 'TODAY', 'c1', 'a1'),
                    ('2026-01-06T01:00:00.000000Z', 'o_tomorrow', 'BTC-USD', 'EX1', 'TOMORROW', 'c1', 'a1')
                    """);
            drainWalAndMatViewQueues();

            // Unbounded above (ts >= now - 1h): future rows win and ARE returned
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE TransactTime >= dateadd('h', -1, now())")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("""
                            BTCSOrderID\tOrdStatus
                            o_active\tTODAY
                            o_future_now\tAFTER_NOW_TODAY
                            o_tomorrow\tTOMORROW
                            """);

            // Upper-bounded at now(): o_future_now's latest row is 16:00 (> 15:00), so it must NOT surface 14:30!
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE TransactTime >= dateadd('h', -1, now()) AND TransactTime <= now()")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("""
                            BTCSOrderID\tOrdStatus
                            o_active\tTODAY
                            """);

            // IN today(): o_tomorrow's latest row is on Jan 6, so it must NOT surface its Jan 5 row!
            // o_future_now's latest row IS still on Jan 5 (16:00), so it IS returned!
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE TransactTime IN today()")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("""
                            BTCSOrderID\tOrdStatus
                            o_active\tTODAY
                            o_future_now\tAFTER_NOW_TODAY
                            """);

            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE TransactTime IN '$today'")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("""
                            BTCSOrderID\tOrdStatus
                            o_active\tTODAY
                            o_future_now\tAFTER_NOW_TODAY
                            """);
        });
    }

    @Test
    public void testHandWrittenLatestOnSubQueryWithInnerInterval() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor("2026-01-05T15:00:00.000000Z"));
            execute("CREATE TABLE t (ts " + timestampType.getTypeName()
                    + ", k VARCHAR, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2026-01-01T10:00:00.000000Z', 'k1', 1),
                    ('2026-01-02T10:00:00.000000Z', 'k1', 2),
                    ('2026-01-03T10:00:00.000000Z', 'k2', 3),
                    ('2026-01-04T10:00:00.000000Z', 'k1', 4),
                    ('2026-01-05T14:30:00.000000Z', 'k3', 5)
                    """);

            // Inner upper bound + outer dynamic lower bound -> exercises LowerBoundRuntimeIntervalModel with baseModel != null
            String sql = """
                    SELECT k, v FROM (
                        SELECT * FROM t WHERE ts < '2026-01-04T00:00:00.000000Z' LATEST ON ts PARTITION BY k
                    ) WHERE ts >= dateadd('d', -3, now())
                    """;
            assertQuery(sql)
                    .withPlanContaining("Interval backward scan on: t")
                    .returns("""
                            k\tv
                            k2\t3
                            """);

            // Inner upper bound + outer static lower bound
            String staticSql = """
                    SELECT k, v FROM (
                        SELECT * FROM t WHERE ts < '2026-01-04T00:00:00.000000Z' LATEST ON ts PARTITION BY k
                    ) WHERE ts >= '2026-01-02T00:00:00.000000Z'
                    """;
            assertQuery(staticSql)
                    .withPlanContaining("Interval backward scan on: t")
                    .returns("""
                            k\tv
                            k1\t2
                            k2\t3
                            """);
        });
    }

    @Test
    public void testHistoricalUpperBoundedWindows() throws Exception {
        assertMemoryLeak(() -> {
            createOrdersAndKeepLatestView("BTCSOrderID", false);
            execute("""
                    INSERT INTO orders VALUES
                    ('2026-01-01T10:00:00.000000Z', 'o_day1', 'BTC-USD', 'EX1', 'D1', 'c1', 'a1'),
                    ('2026-01-02T10:00:00.000000Z', 'o_in_window', 'BTC-USD', 'EX1', 'D2', 'c1', 'a1'),
                    ('2026-01-02T12:00:00.000000Z', 'o_updated_later', 'BTC-USD', 'EX1', 'D2_STALE', 'c2', 'a2'),
                    ('2026-01-02T15:00:00.000000Z', 'o_in_window', 'BTC-USD', 'EX1', 'D2_LATEST', 'c1', 'a1'),
                    ('2026-01-03T09:00:00.000000Z', 'o_updated_later', 'BTC-USD', 'EX1', 'D3_NEWER', 'c2', 'a2'),
                    ('2026-01-04T10:00:00.000000Z', 'o_day4', 'BTC-USD', 'EX1', 'D4', 'c3', 'a3')
                    """);
            drainWalAndMatViewQueues();

            // Range [Jan 2, Jan 3): o_updated_later has a newer row on Jan 3, so it MUST NOT return D2_STALE!
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE TransactTime >= '2026-01-02' AND TransactTime < '2026-01-03'")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("""
                            BTCSOrderID\tOrdStatus
                            o_in_window\tD2_LATEST
                            """);

            // BETWEEN (normal and reversed)
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE TransactTime BETWEEN '2026-01-02T00:00:00.000000Z' AND '2026-01-02T23:59:59.999999Z'")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("""
                            BTCSOrderID\tOrdStatus
                            o_in_window\tD2_LATEST
                            """);

            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE TransactTime BETWEEN '2026-01-02T23:59:59.999999Z' AND '2026-01-02T00:00:00.000000Z'")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("""
                            BTCSOrderID\tOrdStatus
                            o_in_window\tD2_LATEST
                            """);

            // IN '2026-01-02'
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE TransactTime IN '2026-01-02'")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("""
                            BTCSOrderID\tOrdStatus
                            o_in_window\tD2_LATEST
                            """);

            // Exact equality
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE TransactTime = '2026-01-02T15:00:00.000000Z'")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("""
                            BTCSOrderID\tOrdStatus
                            o_in_window\tD2_LATEST
                            """);

            // Exact equality on a superseded row must return empty
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE TransactTime = '2026-01-02T12:00:00.000000Z'")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("BTCSOrderID\tOrdStatus\n");
        });
    }

    @Test
    public void testIndexedSymbolKeepLatestPreservesLatestByAllIndexed() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor("2026-01-05T15:00:00.000000Z"));
            createOrdersAndKeepLatestView("ClientID", true);
            execute("""
                    INSERT INTO orders VALUES
                    ('2026-01-01T10:00:00.000000Z', 'o1', 'BTC-USD', 'EX1', 'OLD', 'c1', 'a1'),
                    ('2026-01-01T11:00:00.000000Z', 'o2', 'BTC-USD', 'EX1', 'OLD_INACTIVE', 'c_inactive', 'a2'),
                    ('2026-01-05T14:30:00.000000Z', 'o3', 'BTC-USD', 'EX1', 'NEW', 'c1', 'a1'),
                    ('2026-01-05T14:45:00.000000Z', 'o4', 'BTC-USD', 'EX1', 'FILLED', 'c2', 'a2')
                    """);
            drainWalAndMatViewQueues();

            // Must keep LatestByAllIndexed AND use Interval backward scan!
            assertQuery("SELECT ClientID, OrdStatus FROM mv WHERE TransactTime >= dateadd('h', -1, now())")
                    .withPlanContaining("LatestByAllIndexed", "Interval backward scan on: mv")
                    .returns("""
                            ClientID\tOrdStatus
                            c1\tNEW
                            c2\tFILLED
                            """);

            // With residual non-timestamp filter too: filter stays outside LatestBy so LatestByAllIndexed stays active!
            assertQuery("SELECT ClientID, OrdStatus FROM mv WHERE TransactTime >= dateadd('h', -1, now()) AND OrdStatus = 'FILLED'")
                    .withPlanContaining("LatestByAllIndexed", "Interval backward scan on: mv")
                    .returns("""
                            ClientID\tOrdStatus
                            c2\tFILLED
                            """);
        });
    }

    @Test
    public void testMonotonicTimestampFunction() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor("2026-01-05T15:00:00.000000Z"));
            createOrdersAndKeepLatestView("BTCSOrderID", false);
            execute("""
                    INSERT INTO orders VALUES
                    ('2026-01-01T10:00:00.000000Z', 'o1', 'BTC-USD', 'EX1', 'OLD', 'c1', 'a1'),
                    ('2026-01-05T14:30:00.000000Z', 'o2', 'BTC-USD', 'EX1', 'RECENT', 'c2', 'a2')
                    """);
            drainWalAndMatViewQueues();

            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE dateadd('h', 1, TransactTime) >= now()")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("""
                            BTCSOrderID\tOrdStatus
                            o2\tRECENT
                            """);

            // Upper-only monotonic predicate must stay full backward scan
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE dateadd('h', 1, TransactTime) < now()")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("""
                            BTCSOrderID\tOrdStatus
                            o1\tOLD
                            """);
        });
    }

    @Test
    public void testNonIndexedSymbolKeepLatest() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor("2026-01-05T15:00:00.000000Z"));
            createOrdersAndKeepLatestView("ClientID", false);
            execute("""
                    INSERT INTO orders VALUES
                    ('2026-01-01T10:00:00.000000Z', 'o1', 'BTC-USD', 'EX1', 'OLD', 'c1', 'a1'),
                    ('2026-01-01T11:00:00.000000Z', 'o2', 'BTC-USD', 'EX1', 'INACTIVE', 'c_old', 'a2'),
                    ('2026-01-05T14:30:00.000000Z', 'o3', 'BTC-USD', 'EX1', 'NEW', 'c1', 'a1')
                    """);
            drainWalAndMatViewQueues();

            assertQuery("SELECT ClientID, OrdStatus FROM mv WHERE TransactTime >= dateadd('h', -1, now())")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("""
                            ClientID\tOrdStatus
                            c1\tNEW
                            """);
        });
    }

    @Test
    public void testNonPartitionedTable() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor("2026-01-05T15:00:00.000000Z"));
            execute("CREATE TABLE t (ts " + timestampType.getTypeName()
                    + ", k VARCHAR, v INT) TIMESTAMP(ts) PARTITION BY NONE");
            execute("""
                    INSERT INTO t VALUES
                    ('2026-01-01T10:00:00.000000Z', 'k1', 1),
                    ('2026-01-05T14:30:00.000000Z', 'k1', 2),
                    ('2026-01-05T14:45:00.000000Z', 'k2', 3)
                    """);

            assertQuery("SELECT k, v FROM (SELECT * FROM t LATEST ON ts PARTITION BY k) WHERE ts >= dateadd('h', -1, now())")
                    .withPlanContaining("Interval backward scan on: t")
                    .returns("""
                            k\tv
                            k1\t2
                            k2\t3
                            """);
        });
    }

    @Test
    public void testOneHourTodayAndUnboundedWindowsSkipOlderPartitions() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor("2026-01-05T15:00:00.000000Z"));
            createOrdersAndKeepLatestView("BTCSOrderID", false);
            execute("""
                    INSERT INTO orders VALUES
                    ('2026-01-01T10:00:00.000000Z', 'o1', 'BTC-USD', 'EX1', 'NEW', 'c1', 'a1'),
                    ('2026-01-01T11:00:00.000000Z', 'o_old_only', 'BTC-USD', 'EX1', 'NEW', 'c2', 'a2'),
                    ('2026-01-03T12:00:00.000000Z', 'o2', 'BTC-USD', 'EX1', 'NEW', 'c2', 'a2'),
                    ('2026-01-05T08:00:00.000000Z', 'o3', 'BTC-USD', 'EX1', 'PARTIAL', 'c3', 'a3'),
                    ('2026-01-05T14:15:00.000000Z', 'o1', 'BTC-USD', 'EX1', 'FILLED', 'c1', 'a1'),
                    ('2026-01-05T14:45:00.000000Z', 'o4', 'BTC-USD', 'EX1', 'NEW', 'c4', 'a4')
                    """);
            drainWalAndMatViewQueues();

            // Unbounded: returns all latest rows, uses PageFrame backward scan
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv")
                    .expectSize()
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("""
                            BTCSOrderID\tOrdStatus
                            o_old_only\tNEW
                            o2\tNEW
                            o3\tPARTIAL
                            o1\tFILLED
                            o4\tNEW
                            """);

            // Release readers and install FilesFacade that fails if the 2026-01-01 or 2026-01-03 partitions are opened!
            engine.releaseAllReaders();
            ff = failOpenForPartitions("2026-01-01", "2026-01-03");

            // One-hour window: must NOT open 2026-01-01 or 2026-01-03 partitions
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE TransactTime >= dateadd('h', -1, now())")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("""
                            BTCSOrderID\tOrdStatus
                            o1\tFILLED
                            o4\tNEW
                            """);

            // Today windows: IN today(), IN '$today', IN today('UTC'), >= date_trunc('day', now())
            String expectedToday = """
                    BTCSOrderID\tOrdStatus
                    o3\tPARTIAL
                    o1\tFILLED
                    o4\tNEW
                    """;
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE TransactTime IN today()")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns(expectedToday);
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE TransactTime IN '$today'")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns(expectedToday);
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE TransactTime IN today('UTC')")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns(expectedToday);
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE TransactTime >= date_trunc('day', now())")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns(expectedToday);
        });
    }

    @Test
    public void testParquetPartitions() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor("2026-01-05T15:00:00.000000Z"));
            execute("CREATE TABLE t ("
                    + "TransactTime " + timestampType.getTypeName() + ", "
                    + "BTCSOrderID VARCHAR, "
                    + "OrdStatus SYMBOL"
                    + ") TIMESTAMP(TransactTime) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO t VALUES
                    ('2026-01-01T10:00:00.000000Z', 'o1', 'OLD'),
                    ('2026-01-02T10:00:00.000000Z', 'o2', 'MID'),
                    ('2026-01-05T14:30:00.000000Z', 'o1', 'NEW')
                    """);
            drainWalQueue();

            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE TransactTime < '2026-01-05'");
            drainWalQueue();

            assertQuery("SELECT BTCSOrderID, OrdStatus FROM (SELECT * FROM t LATEST ON TransactTime PARTITION BY BTCSOrderID) WHERE TransactTime >= dateadd('h', -1, now())")
                    .withPlanContaining("Interval backward scan on: t")
                    .returns("""
                            BTCSOrderID\tOrdStatus
                            o1\tNEW
                            """);

            assertQuery("SELECT BTCSOrderID, OrdStatus FROM (SELECT * FROM t LATEST ON TransactTime PARTITION BY BTCSOrderID) WHERE TransactTime >= '2026-01-02' AND TransactTime < '2026-01-03'")
                    .withPlanContaining("Interval backward scan on: t")
                    .returns("""
                            BTCSOrderID\tOrdStatus
                            o2\tMID
                            """);
        });
    }

    @Test
    public void testSqlContextsJoinsGroupBySampleByOrderLimitUnionCte() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor("2026-01-05T15:00:00.000000Z"));
            createOrdersAndKeepLatestView("BTCSOrderID", false);
            execute("""
                    INSERT INTO orders VALUES
                    ('2026-01-01T10:00:00.000000Z', 'o1', 'BTC-USD', 'EX1', 'OLD', 'c1', 'a1'),
                    ('2026-01-05T14:10:00.000000Z', 'o1', 'BTC-USD', 'EX1', 'NEW', 'c1', 'a1'),
                    ('2026-01-05T14:30:00.000000Z', 'o2', 'BTC-USD', 'EX1', 'FILLED', 'c2', 'a2')
                    """);
            execute("CREATE TABLE clients (ClientID SYMBOL, tier VARCHAR)");
            execute("INSERT INTO clients VALUES ('c1', 'GOLD'), ('c2', 'SILVER')");
            execute("CREATE TABLE quotes (ts " + timestampType.getTypeName() + ", sym SYMBOL, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO quotes VALUES ('2026-01-05T14:05:00.000000Z', 'BTC-USD', 100.0), ('2026-01-05T14:25:00.000000Z', 'BTC-USD', 101.0)");
            drainWalAndMatViewQueues();

            // GROUP BY / count()
            assertQuery("SELECT count() FROM mv WHERE TransactTime >= dateadd('h', -1, now())")
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("count\n2\n");

            // Residual filter + ORDER BY + LIMIT
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE TransactTime >= dateadd('h', -1, now()) AND OrdStatus = 'NEW' ORDER BY TransactTime DESC LIMIT 1")
                    .expectSize()
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("BTCSOrderID\tOrdStatus\no1\tNEW\n");

            // SAMPLE BY
            final String tsSuffix = timestampType == TestTimestampType.NANO ? ".000000000Z" : ".000000Z";
            assertQuery("SELECT TransactTime, count() FROM mv WHERE TransactTime >= dateadd('h', -1, now()) SAMPLE BY 1h")
                    .noRandomAccess()
                    .timestamp("TransactTime")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("TransactTime\tcount\n2026-01-05T14:00:00" + tsSuffix + "\t2\n");

            // INNER JOIN
            assertQuery("SELECT mv.BTCSOrderID, clients.tier FROM mv JOIN clients ON mv.ClientID = clients.ClientID WHERE mv.TransactTime >= dateadd('h', -1, now()) ORDER BY mv.BTCSOrderID")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("""
                            BTCSOrderID\ttier
                            o1\tGOLD
                            o2\tSILVER
                            """);

            // WINDOW JOIN with KEEP LATEST view on left side (guards RuntimeIntervalModel cast)
            assertQuery("""
                    SELECT mv.BTCSOrderID, count(quotes.px) c
                    FROM mv
                    WINDOW JOIN quotes ON mv.BTCSInstrumentID = quotes.sym
                    RANGE BETWEEN 10 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING
                    WHERE mv.TransactTime >= dateadd('h', -1, now())
                    """)
                    .noRandomAccess()
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("""
                            BTCSOrderID\tc
                            o1\t1
                            o2\t1
                            """);

            // UNION ALL
            assertQuery("""
                    SELECT BTCSOrderID FROM mv WHERE TransactTime >= dateadd('h', -1, now()) AND OrdStatus = 'NEW'
                    UNION ALL
                    SELECT BTCSOrderID FROM mv WHERE TransactTime >= dateadd('h', -1, now()) AND OrdStatus = 'FILLED'
                    """)
                    .noRandomAccess()
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("""
                            BTCSOrderID
                            o1
                            o2
                            """);

            // Single-use CTE
            assertQuery("""
                    WITH recent AS (SELECT * FROM mv)
                    SELECT BTCSOrderID FROM recent WHERE TransactTime >= dateadd('h', -1, now())
                    """)
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("""
                            BTCSOrderID
                            o1
                            o2
                            """);

            // Shared (multi-use) CTE: must still return exact rows without corrupting the other consumer
            assertQuery("""
                    WITH all_latest AS (SELECT * FROM mv)
                    SELECT BTCSOrderID FROM all_latest WHERE TransactTime >= dateadd('h', -1, now())
                    UNION ALL
                    SELECT BTCSOrderID FROM all_latest WHERE TransactTime < '2026-01-05'
                    """)
                    .noRandomAccess()
                    .returns("""
                            BTCSOrderID
                            o1
                            o2
                            """);
        });
    }

    @Test
    public void testUpperBoundOnlyAndNegatedStayFullScan() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor("2026-01-05T15:00:00.000000Z"));
            createOrdersAndKeepLatestView("BTCSOrderID", false);
            execute("""
                    INSERT INTO orders VALUES
                    ('2026-01-01T10:00:00.000000Z', 'o1', 'BTC-USD', 'EX1', 'D1', 'c1', 'a1'),
                    ('2026-01-02T10:00:00.000000Z', 'o2', 'BTC-USD', 'EX1', 'D2', 'c2', 'a2'),
                    ('2026-01-05T14:30:00.000000Z', 'o3', 'BTC-USD', 'EX1', 'D5', 'c3', 'a3')
                    """);
            drainWalAndMatViewQueues();

            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime < '2026-01-03'")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("BTCSOrderID\no1\no2\n");

            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime < now()")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("BTCSOrderID\no1\no2\no3\n");

            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime != '2026-01-02T10:00:00.000000Z'")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("BTCSOrderID\no1\no3\n");

            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime NOT IN today()")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("BTCSOrderID\no1\no2\n");

            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime NOT IN '$today'")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("BTCSOrderID\no1\no2\n");

            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime != now()")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("BTCSOrderID\no1\no2\no3\n");

            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime NOT BETWEEN dateadd('h', -2, now()) AND now()")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("BTCSOrderID\no1\no2\n");
        });
    }

    @Test
    public void testDynamicBetweenAndMixedStaticDynamicBounds() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor("2026-01-05T15:00:00.000000Z"));
            createOrdersAndKeepLatestView("BTCSOrderID", false);
            execute("""
                    INSERT INTO orders VALUES
                    ('2026-01-01T10:00:00.000000Z', 'o1', 'BTC-USD', 'EX1', 'D1', 'c1', 'a1'),
                    ('2026-01-02T10:00:00.000000Z', 'o2', 'BTC-USD', 'EX1', 'D2', 'c2', 'a2'),
                    ('2026-01-04T10:00:00.000000Z', 'o4', 'BTC-USD', 'EX1', 'D4', 'c4', 'a4'),
                    ('2026-01-05T14:30:00.000000Z', 'o5', 'BTC-USD', 'EX1', 'D5', 'c5', 'a5')
                    """);
            drainWalAndMatViewQueues();

            // Dynamic BETWEEN (both ends dynamic)
            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime BETWEEN dateadd('h', -2, now()) AND now()")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("BTCSOrderID\no5\n");

            // Dynamic upper + static lower prefix
            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime >= '2026-01-02' AND TransactTime < now()")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("BTCSOrderID\no2\no4\no5\n");

            // Dynamic upper followed by static lower
            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime < now() AND TransactTime >= '2026-01-04'")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("BTCSOrderID\no4\no5\n");

            // Dynamic upper followed by static multi-interval IN
            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime < now() AND TransactTime IN '2026-01-02;1d;2d;2'")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("BTCSOrderID\no2\no4\n");

            // Dynamic upper-only + static upper-only -> still unbounded below, stays full scan
            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime < now() AND TransactTime < '2026-01-05'")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("BTCSOrderID\no1\no2\no4\n");
        });
    }

    @Test
    public void testInnerLimitNotPushedAndQuotedTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor("2026-01-05T15:00:00.000000Z"));
            execute("CREATE TABLE t (\"transact time\" " + timestampType.getTypeName()
                    + ", k VARCHAR, v INT) TIMESTAMP(\"transact time\") PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2026-01-01T10:00:00.000000Z', 'k1', 1),
                    ('2026-01-05T14:30:00.000000Z', 'k2', 2)
                    """);

            // Inner LIMIT must block lower-bound pushdown: LIMIT 1 picks k1 (oldest latest row),
            // which then fails the outer >= now()-1h filter -> empty result!
            assertQuery("""
                    SELECT k, v FROM (
                        SELECT * FROM t LATEST ON "transact time" PARTITION BY k LIMIT 1
                    ) WHERE "transact time" >= dateadd('h', -1, now())
                    """)
                    .withPlanContaining("Frame backward scan on: t")
                    .returns("k\tv\n");

            // Quoted timestamp without inner LIMIT pushes cleanly
            assertQuery("""
                    SELECT k, v FROM (
                        SELECT * FROM t LATEST ON "transact time" PARTITION BY k
                    ) WHERE "transact time" >= dateadd('h', -1, now())
                    """)
                    .withPlanContaining("Interval backward scan on: t")
                    .returns("k\tv\nk2\t2\n");

            // Multi-interval inner baseModel + dynamic lower bound exercises comma formatting in toPlan()
            assertQuery("""
                    SELECT k, v FROM (
                        SELECT * FROM t WHERE "transact time" IN '2026-01-01;1d;4d;2' LATEST ON "transact time" PARTITION BY k
                    ) WHERE "transact time" >= dateadd('d', -10, now())
                    """)
                    .withPlanContaining("Interval backward scan on: t")
                    .returns("k\tv\nk1\t1\nk2\t2\n");
        });
    }

    private static TestFilesFacadeImpl failOpenForPartitions(String... partitions) {
        return new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                for (String p : partitions) {
                    if (Utf8s.containsAscii(name, p)) {
                        return -1;
                    }
                }
                return TestFilesFacadeImpl.INSTANCE.openRO(name);
            }
        };
    }

    private void createOrdersAndKeepLatestView(String partitionBy, boolean indexClientId) throws Exception {
        execute("CREATE TABLE orders ("
                + "TransactTime " + timestampType.getTypeName() + ", "
                + "BTCSOrderID VARCHAR, "
                + "BTCSInstrumentID SYMBOL, "
                + "ExDestination SYMBOL, "
                + "OrdStatus SYMBOL, "
                + "ClientID SYMBOL" + (indexClientId ? " INDEX" : "") + ", "
                + "AccountId SYMBOL"
                + ") TIMESTAMP(TransactTime) PARTITION BY DAY WAL");
        execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM orders) EXPIRE ROWS KEEP LATEST PARTITION BY " + partitionBy);
    }
}
