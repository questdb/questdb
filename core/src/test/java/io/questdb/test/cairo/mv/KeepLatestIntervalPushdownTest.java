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

import io.questdb.ParanoiaState;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.lv.LiveViewInMemoryTier;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.lv.LiveViewRecordCursorFactory;
import io.questdb.std.Chars;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.millitime.DateFormatUtils;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.TestTimestampType;
import io.questdb.test.std.TestFilesFacadeImpl;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.atomic.AtomicBoolean;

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
    public void testAliasedTimestampAndVirtualProjection() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor("2026-01-05T15:00:00.000000Z"));
            execute("CREATE TABLE t (ts " + timestampType.getTypeName()
                    + ", other_ts " + timestampType.getTypeName()
                    + ", k VARCHAR, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2026-01-01T10:00:00.000000Z', '2026-01-01T10:00:00.000000Z', 'k1', 10.0),
                    ('2026-01-01T14:30:00.000000Z', '2026-01-05T14:30:00.000000Z', 'k0', 5.0),
                    ('2026-01-05T14:30:00.000000Z', '2026-01-01T10:00:00.000000Z', 'k1', 20.0),
                    ('2026-01-05T14:45:00.000000Z', '2026-01-05T14:45:00.000000Z', 'k2', 3.0)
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

            // Shadowed timestamp alias (other_ts AS ts) must NOT push down onto t.ts
            String shadowedSql = """
                    SELECT k, price FROM (
                        SELECT other_ts AS ts, k, price FROM t LATEST ON ts PARTITION BY k
                    ) WHERE ts >= dateadd('h', -1, now())
                    """;
            assertQuery(shadowedSql)
                    .withPlanContaining("Frame backward scan on: t")
                    .returns("""
                            k\tprice
                            k0\t5.0
                            k2\t3.0
                            """);

            // Computed timestamp alias (dateadd(...) AS ts) must NOT push down onto t.ts
            String computedSql = """
                    SELECT k, price FROM (
                        SELECT dateadd('d', 4, ts) AS ts, k, price FROM t LATEST ON ts PARTITION BY k
                    ) WHERE ts >= dateadd('h', -1, now())
                    """;
            assertQuery(computedSql)
                    .withPlanContaining("Frame backward scan on: t")
                    .returns("""
                            k\tprice
                            k0\t5.0
                            k1\t20.0
                            k2\t3.0
                            """);
        });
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
                    .withPlanContaining("Empty table")
                    .returns("BTCSOrderID\tOrdStatus\n");

            // Typed NULL timestamp bound returns empty result (new planner keeps Filter ts>=null on plain tables too)
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE TransactTime >= NULL::timestamp")
                    .returns("BTCSOrderID\tOrdStatus\n");

            // Outer intrinsic FALSE (TransactTime > TransactTime) short-circuits and frees dynamic bound
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE TransactTime > TransactTime AND TransactTime >= now()")
                    .withPlanContaining("Empty table")
                    .returns("BTCSOrderID\tOrdStatus\n");

            // Bare NULL bound yields empty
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
    public void testDayIntervalWithTimezoneStability() throws Exception {
        assertMemoryLeak(() -> {
            final long baseNow = MicrosTimestampDriver.floor("2026-01-05T15:00:00.000000Z");
            final long laterNow = MicrosTimestampDriver.floor("2026-01-05T15:00:02.000000Z");
            setCurrentMicros(baseNow);
            execute("CREATE TABLE t (ts " + timestampType.getTypeName()
                    + ", k VARCHAR, v INT, tz STRING) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2026-01-04T10:00:00.000000Z', 'k1', 1, 'UTC'),
                    ('2026-01-04T14:00:00.000000Z', 'k2', 2, 'UTC'),
                    ('2026-01-05T10:00:00.000000Z', 'k3', 3, 'UTC'),
                    ('2026-01-05T14:00:00.000000Z', 'k4', 4, 'UTC'),
                    ('2026-01-06T10:00:00.000000Z', 'k5', 5, 'UTC'),
                    ('2026-01-06T14:00:00.000000Z', 'k6', 6, 'UTC')
                    """);

            // Unstable timezone arguments must prevent advisory lower-bound pushdown into LATEST ON,
            // while stable constant/bind timezones and 0-arg day functions push down and column
            // timezones stay Frame backward scan.
            final String[][] dayFunctions = {
                    {"today", "k\tv\nk3\t3\nk4\t4\n", "k3", "3"},
                    {"yesterday", "k\tv\nk1\t1\nk2\t2\n", "k1", "1"},
                    {"tomorrow", "k\tv\nk5\t5\nk6\t6\n", "k5", "5"}
            };
            for (String[] entry : dayFunctions) {
                final String fn = entry[0];
                final String expected = entry[1];
                final String matchKey = entry[2];
                final String matchVal = entry[3];

                // Unstable timezone argument must prevent advisory lower-bound pushdown into LATEST ON
                assertQuery("SELECT k, v FROM (SELECT * FROM t LATEST ON ts PARTITION BY k) WHERE ts IN "
                        + fn + "(CASE WHEN systimestamp() > 0 THEN 'UTC' ELSE 'EST' END)")
                        .withPlanContaining("Frame backward scan on: t")
                        .withPlanNotContaining("Interval backward scan on: t")
                        .returns(expected);

                // Stable constant timezone pushes down into Interval backward scan
                assertQuery("SELECT k, v FROM (SELECT * FROM t LATEST ON ts PARTITION BY k) WHERE ts IN " + fn + "('UTC')")
                        .withPlanContaining("Interval backward scan on: t")
                        .returns(expected);

                // Stable 0-arg day function also pushes down
                assertQuery("SELECT k, v FROM (SELECT * FROM t LATEST ON ts PARTITION BY k) WHERE ts IN " + fn + "()")
                        .withPlanContaining("Interval backward scan on: t")
                        .returns(expected);

                // Behavioral check for AbstractDayIntervalWithTimezoneFunction.isStableWithinExecution():
                // FilteredAsOfJoinNoKeyFastRecordCursorFactory caches slave no-match ranges across toTop()
                // when slaveRecordFilter.isStableWithinExecution() is true. With an unstable timezone arg
                // switching from '+12:00' (no slave match <= 10:00) on pass 1 to 'UTC' (matches 10:00) on
                // pass 2, toTop() must reset the cross-pass cache and find the slave row.
                final String asofRewindSql = "SELECT m.k AS mk, s.k AS sk, s.v FROM ("
                        + "SELECT ts, k FROM t WHERE k = '" + matchKey + "'"
                        + ") m ASOF JOIN ("
                        + "SELECT * FROM t WHERE ts IN " + fn
                        + "(CASE WHEN systimestamp() < '2026-01-05T15:00:01.000000Z' THEN '+12:00' ELSE 'UTC' END)"
                        + ") s";
                assertQuery(asofRewindSql).assertsPlanContaining("Filtered AsOf Join Fast");
                try (RecordCursorFactory factory = select(asofRewindSql)) {
                    setCurrentMicros(baseNow);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertCursor("mk\tsk\tv\n" + matchKey + "\t\tnull\n", cursor, factory.getMetadata(), true);
                        setCurrentMicros(laterNow);
                        cursor.toTop();
                        assertCursor("mk\tsk\tv\n" + matchKey + "\t" + matchKey + "\t" + matchVal + "\n", cursor, factory.getMetadata(), true);
                    } finally {
                        setCurrentMicros(baseNow);
                    }
                    Assert.assertFalse(fn + " ASOF join with unstable tz must not report rewind stability", factory.isStableAcrossRewinds());
                }
            }

            // Stable bind variable (RuntimeConstFunc) pushes down; column argument (Func) stays Frame backward scan
            bindVariableService.setStr("tz", "UTC");
            assertQuery("""
                    SELECT k, v FROM (SELECT * FROM t LATEST ON ts PARTITION BY k)
                    WHERE ts IN today(:tz)
                    """)
                    .withPlanContaining("Interval backward scan on: t")
                    .returns("k\tv\nk3\t3\nk4\t4\n");

            assertQuery("""
                    SELECT k, v FROM (SELECT * FROM t LATEST ON ts PARTITION BY k)
                    WHERE ts IN today(tz)
                    """)
                    .withPlanContaining("Frame backward scan on: t")
                    .returns("k\tv\nk3\t3\nk4\t4\n");

            // Stable column timezone (Func) in FilteredAsOfJoinNoKeyFastRecordCursorFactory reports rewind stability
            final String stableAsofSql = """
                    SELECT m.k AS mk, s.k AS sk, s.v
                    FROM (SELECT ts, k FROM t WHERE k = 'k3') m
                    ASOF JOIN (SELECT * FROM t WHERE ts IN today(tz)) s
                    """;
            assertQuery(stableAsofSql)
                    .noRandomAccess()
                    .withPlanContaining("Filtered AsOf Join Fast")
                    .returns("mk\tsk\tv\nk3\tk3\t3\n");
            try (RecordCursorFactory factory = select(stableAsofSql)) {
                Assert.assertTrue("today(tz) ASOF join must report rewind stability", factory.isStableAcrossRewinds());
            }
        });
    }

    @Test
    public void testDerivedTableCaseDiscardedBranchFilterPushdown() throws Exception {
        assertMemoryLeak(() -> {
            Assert.assertTrue("PLAN_PARANOIA_MODE must be active", ParanoiaState.PLAN_PARANOIA_MODE);
            setCurrentMicros(MicrosTimestampDriver.floor("2026-01-10T00:00:00.000000Z"));
            execute("CREATE TABLE t (ts " + timestampType.getTypeName()
                    + ", k SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t_nots (k SYMBOL, v INT)");
            execute("""
                    INSERT INTO t VALUES
                    ('2026-01-01T00:00:00.000000Z', 'a', 1),
                    ('2026-01-02T00:00:00.000000Z', 'b', 2)
                    """);
            execute("""
                    INSERT INTO t_nots VALUES
                    ('a', 1),
                    ('b', 2)
                    """);

            final String expectedAll = "k\na\nb\n";
            final String expectedOnlyA = "k\na\n";

            // Discarded ELSE branch referencing a computed expression (v + 1) or constant (42):
            // FilterPushdown must walk all call arguments even when the CASE call is RUNTIME_CONSTANT or CONSTANT.
            for (String table : new String[]{"t", "t_nots"}) {
                for (String innerExpr : new String[]{"v + 1 AS v1", "42 AS v1"}) {
                    assertQuery("""
                            SELECT k
                            FROM (SELECT k, %s FROM %s)
                            WHERE CASE now() > '2020-01-01T00:00:00.000000Z' WHEN true THEN true WHEN false THEN false ELSE v1 > 0 END
                            """.formatted(innerExpr, table))
                            .expectSize()
                            .withPlanContaining("VirtualRecord")
                            .returns(expectedAll);

                    assertQuery("""
                            SELECT k
                            FROM (SELECT k, v, %s FROM %s)
                            WHERE CASE true WHEN true THEN ARRAY[1.0] WHEN false THEN ARRAY[2.0] ELSE ARRAY[v1::DOUBLE] END = ARRAY[v::DOUBLE]
                            """.formatted(innerExpr, table))
                            .withPlanContaining("VirtualRecord")
                            .returns(expectedOnlyA);
                }
            }

            // Same CASE shapes with designated ts kept in the derived table projection.
            for (String innerExpr : new String[]{"v + 1 AS v1", "42 AS v1"}) {
                assertQuery("""
                        SELECT k
                        FROM (SELECT ts, k, %s FROM t)
                        WHERE CASE now() > '2020-01-01T00:00:00.000000Z' WHEN true THEN true WHEN false THEN false ELSE v1 > 0 END
                        """.formatted(innerExpr))
                        .expectSize()
                        .withPlanContaining("VirtualRecord")
                        .returns(expectedAll);

                assertQuery("""
                        SELECT k
                        FROM (SELECT ts, k, v, %s FROM t)
                        WHERE CASE true WHEN true THEN ARRAY[1.0] WHEN false THEN ARRAY[2.0] ELSE ARRAY[v1::DOUBLE] END = ARRAY[v::DOUBLE]
                        """.formatted(innerExpr))
                        .withPlanContaining("VirtualRecord")
                        .returns(expectedOnlyA);
            }

            // Discarded ELSE branch referencing a projected timestamp offset (with and without raw ts in projection):
            // RUNTIME_CONSTANT CASE mixes RUNTIME_LEAVES with OFFSET_LEAVES, so FilterPushdown keeps it above VirtualRecord;
            // CONSTANT CASE pushes only when raw ts is absent from the projection.
            for (String selectCols : new String[]{"k, v, dateadd('h', 1, ts) AS ts1", "ts, k, v, dateadd('h', 1, ts) AS ts1"}) {
                assertQuery("""
                        SELECT k
                        FROM (SELECT %s FROM t)
                        WHERE CASE now() > '2020-01-01T00:00:00.000000Z' WHEN true THEN true WHEN false THEN false ELSE ts1 > '2026-01-01' END
                        """.formatted(selectCols))
                        .expectSize()
                        .withPlanContaining("VirtualRecord")
                        .returns(expectedAll);

                final var arrayCaseQuery = assertQuery("""
                        SELECT k
                        FROM (SELECT %s FROM t)
                        WHERE CASE true WHEN true THEN ARRAY[1.0] WHEN false THEN ARRAY[2.0] ELSE ARRAY[ts1::LONG::DOUBLE] END = ARRAY[v::DOUBLE]
                        """.formatted(selectCols));
                if (selectCols.startsWith("ts,")) {
                    arrayCaseQuery.withPlanContaining("VirtualRecord");
                } else {
                    arrayCaseQuery.withPlanNotContaining("VirtualRecord");
                }
                arrayCaseQuery.returns(expectedOnlyA);
            }

            // Discarded ELSE branch referencing only a plain pass-through column pushes below the projection and prunes v + 1.
            assertQuery("""
                    SELECT k
                    FROM (SELECT k, v + 1 AS v1 FROM t)
                    WHERE CASE now() > '2020-01-01T00:00:00.000000Z' WHEN true THEN true WHEN false THEN false ELSE k = 'a' END
                    """)
                    .expectSize()
                    .withPlanNotContaining("VirtualRecord")
                    .returns(expectedAll);

            // Order-independent zero-arg ROW function (pg_postmaster_start_time) pushes past a non-offset projection,
            // yet stays above a projected timestamp offset because projectedLeaves treats zero-arg non-constant calls as RUNTIME_LEAVES.
            assertQuery("""
                    SELECT k
                    FROM (SELECT k, v + 1 AS v1 FROM t)
                    WHERE pg_postmaster_start_time() >= '1970-01-01'
                    """)
                    .withPlanNotContaining("VirtualRecord")
                    .returns(expectedAll);

            assertQuery("""
                    SELECT k
                    FROM (SELECT k, dateadd('h', 1, ts) AS ts1 FROM t)
                    WHERE ts1 >= pg_postmaster_start_time() OR ts1 < pg_postmaster_start_time()
                    """)
                    .withPlanContaining("VirtualRecord")
                    .returns(expectedAll);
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

            // Semi-dynamic BETWEEN (IS_HI_DYNAMIC with finite static constValue > LONG_NULL)
            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime BETWEEN '2026-01-04' AND now()")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("BTCSOrderID\no4\no5\n");

            // Dynamic upper on RHS followed by static lower on LHS (case null INTERSECT)
            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime >= '2026-01-02' AND TransactTime < now()")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("BTCSOrderID\no2\no4\no5\n");

            // Static lower on RHS (static prefix) followed by dynamic upper on LHS
            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime < now() AND TransactTime >= '2026-01-04'")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("BTCSOrderID\no4\no5\n");

            // Static multi-interval IN on RHS (static prefix) + dynamic upper on LHS
            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime < now() AND TransactTime IN '2026-01-02;1d;2d;2'")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("BTCSOrderID\no2\no4\n");

            // Static multi-interval IN on LHS + dynamic upper on RHS (hits case null -> INTERSECT_INTERVALS)
            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime IN '2026-01-02;1d;2d;2' AND TransactTime < now()")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("BTCSOrderID\no2\no4\n");

            // 3 conjuncts: < now() -> NOT IN (INTERSECT_INTERVALS, 2 slots, lo == LONG_NULL) -> trailing >= '2026-01-04'
            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime >= '2026-01-04' AND TransactTime NOT IN '2026-01-02' AND TransactTime < now()")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("BTCSOrderID\no4\no5\n");

            // Dynamic OR where every disjunct is lower-bounded
            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime = dateadd('m', -30, now()) OR TransactTime = '2026-01-02T10:00:00.000000Z'")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("BTCSOrderID\no2\no5\n");

            // Lower bound combined with dynamic SUBTRACT* in both conjunct orders: subtracting cannot lower minLo
            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime >= '2026-01-02' AND TransactTime NOT IN today()")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("BTCSOrderID\no2\no4\n");

            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime NOT IN today() AND TransactTime >= '2026-01-02'")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("BTCSOrderID\no2\no4\n");

            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime >= '2026-01-02' AND TransactTime NOT IN '$today'")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("BTCSOrderID\no2\no4\n");

            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime NOT IN '$today' AND TransactTime >= '2026-01-02'")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("BTCSOrderID\no2\no4\n");

            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime >= '2026-01-02' AND TransactTime != dateadd('m', -30, now())")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("BTCSOrderID\no2\no4\n");

            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime != dateadd('m', -30, now()) AND TransactTime >= '2026-01-02'")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("BTCSOrderID\no2\no4\n");

            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime >= '2026-01-02' AND TransactTime NOT BETWEEN dateadd('h', -2, now()) AND now()")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("BTCSOrderID\no2\no4\n");

            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime NOT BETWEEN dateadd('h', -2, now()) AND now() AND TransactTime >= '2026-01-02'")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("BTCSOrderID\no2\no4\n");

            // Dynamic upper-only + static upper-only in both conjunct orders -> stays full scan
            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime < now() AND TransactTime < '2026-01-05'")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("BTCSOrderID\no1\no2\no4\n");

            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime < '2026-01-05' AND TransactTime < now()")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("BTCSOrderID\no1\no2\no4\n");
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
    public void testFallibleAndInListRuntimeBoundsNotPushed() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor("2026-01-05T15:00:00.000000Z"));
            createOrdersAndKeepLatestView("BTCSOrderID", false);
            execute("""
                    INSERT INTO orders VALUES
                    ('2026-01-01T10:00:00.000000Z', 'o1', 'BTC-USD', 'EX1', 'OLD', 'c1', 'a1'),
                    ('2026-01-05T10:00:00.000000Z', 'o2', 'BTC-USD', 'EX1', 'NEW', 'c1', 'a1')
                    """);
            drainWalAndMatViewQueues();

            // 1. IN list with runtime string bind must not push down (stays full backward scan).
            bindVariableService.clear();
            bindVariableService.setStr("s", "2026-01-04T00:00:00.000000Z");
            assertQuery("SELECT BTCSOrderID FROM mv WHERE BTCSOrderID = 'o2' AND TransactTime IN ('2026-01-05T10:00:00.000000Z', :s)")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("""
                            BTCSOrderID
                            o2
                            """);

            // 2. Fallible dateadd('M', :n, now()) must not push down eagerly when short-circuited.
            bindVariableService.clear();
            bindVariableService.setInt("n", 1_000_000_000);
            assertQuery("SELECT BTCSOrderID FROM mv WHERE BTCSOrderID = 'none' AND TransactTime >= dateadd('M', :n, now())")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("BTCSOrderID\n");

            // 3. Ordering comparison with fallible runtime string-to-int conversion must not push down eagerly.
            bindVariableService.clear();
            bindVariableService.setStr("s", "not-an-int");
            assertQuery("SELECT BTCSOrderID FROM mv WHERE BTCSOrderID = 'none' AND TransactTime >= dateadd('d', CASE WHEN :s > 1 THEN 1 ELSE 0 END, now())")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("BTCSOrderID\n");

            // 4. Correlated outer column inside a LATERAL subquery over LATEST ON must not push down.
            execute("CREATE TABLE probe (ts " + timestampType.getTypeName() + ", k SYMBOL) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO probe VALUES
                    ('2026-01-03T00:00:00.000000Z', 'p1'),
                    ('2026-01-06T00:00:00.000000Z', 'p2')
                    """);
            assertQuery("""
                    SELECT p.k, l.cnt FROM probe p
                    CROSS JOIN LATERAL (
                        SELECT count() cnt FROM mv WHERE TransactTime >= p.ts
                    ) l
                    ORDER BY p.k
                    """)
                    .returns("""
                            k\tcnt
                            p1\t1
                            p2\t0
                            """);

            // 5. Self-comparison tautology (ts = ts) folds to null outer predicate and stays full backward scan.
            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime = TransactTime ORDER BY BTCSOrderID")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("""
                            BTCSOrderID
                            o1
                            o2
                            """);

            // 6. Contradictory outer predicate with an existing inner interval extractor folds cleanly to Empty table.
            assertQuery("""
                    SELECT BTCSOrderID FROM (
                        SELECT * FROM orders WHERE TransactTime >= '2026-01-01' LATEST ON TransactTime PARTITION BY BTCSOrderID
                    ) WHERE TransactTime < TransactTime
                    """)
                    .withPlanContaining("Empty table")
                    .returns("BTCSOrderID\n");
            assertQuery("""
                    SELECT BTCSOrderID FROM (
                        SELECT * FROM orders WHERE TransactTime >= '2026-01-01' LATEST ON TransactTime PARTITION BY BTCSOrderID
                    ) WHERE TransactTime >= '2026-01-06' AND TransactTime < '2026-01-02'
                    """)
                    .withPlanContaining("Empty table")
                    .returns("BTCSOrderID\n");

            // 7. Stacked outer filters separated by a non-deterministic conjunct still push the combined lower bound.
            final String tsSuffix = timestampType == TestTimestampType.NANO ? ".000000000Z" : ".000000Z";
            final String stackedSql = """
                    SELECT BTCSOrderID FROM (
                        SELECT * FROM mv WHERE rnd_double() >= 0 AND TransactTime >= '2026-01-02'
                    ) WHERE TransactTime >= '2026-01-04'
                    """;
            assertQuery(stackedSql)
                    .withPlanContaining(
                            "Interval backward scan on: mv",
                            "intervals: [(\"2026-01-04T00:00:00" + tsSuffix + "\",\"MAX\")]"
                    )
                    .returns("""
                            BTCSOrderID
                            o2
                            """);

            // 8. Non-temporal numeric ordering bounds (DOUBLE/FLOAT/SHORT/BYTE literals, casts, and binds)
            // must not fail advisory analysis with "Invalid date", and sibling valid timestamp conjuncts still push down.
            final String allOrders = """
                    BTCSOrderID
                    o1
                    o2
                    """;
            for (String numericBound : new String[]{"1.5", "10::DOUBLE", "10::FLOAT", "10::SHORT", "10::BYTE"}) {
                assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime > " + numericBound + " ORDER BY BTCSOrderID")
                        .withPlanContaining("Frame backward scan on: mv")
                        .returns(allOrders);
                assertQuery("SELECT BTCSOrderID FROM mv WHERE " + numericBound + " < TransactTime ORDER BY BTCSOrderID")
                        .withPlanContaining("Frame backward scan on: mv")
                        .returns(allOrders);
                assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime >= '2026-01-04' AND TransactTime > " + numericBound)
                        .withPlanContaining("Interval backward scan on: mv")
                        .returns("""
                                BTCSOrderID
                                o2
                                """);
            }
            bindVariableService.clear();
            bindVariableService.setDouble("d", 1.5);
            bindVariableService.setFloat("f", 1.5f);
            bindVariableService.setShort("sh", (short) 10);
            bindVariableService.setByte("by", (byte) 10);
            for (String bindName : new String[]{":d", ":f", ":sh", ":by"}) {
                assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime > " + bindName + " ORDER BY BTCSOrderID")
                        .withPlanContaining("Frame backward scan on: mv")
                        .returns(allOrders);
                assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime >= '2026-01-04' AND TransactTime > " + bindName)
                        .withPlanContaining("Interval backward scan on: mv")
                        .returns("""
                                BTCSOrderID
                                o2
                                """);
            }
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
                    ('2026-01-04T12:00:00.000000Z', 'o_yesterday', 'BTC-USD', 'EX1', 'YESTERDAY', 'c1', 'a1'),
                    ('2026-01-04T13:00:00.000000Z', 'o_active', 'BTC-USD', 'EX1', 'YESTERDAY_STALE', 'c1', 'a1'),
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

            // IN yesterday() / yesterday('UTC'): o_active has a newer row on Jan 5, so it must NOT surface its Jan 4 row!
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE TransactTime IN yesterday()")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("""
                            BTCSOrderID\tOrdStatus
                            o_yesterday\tYESTERDAY
                            """);

            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE TransactTime IN yesterday('UTC')")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("""
                            BTCSOrderID\tOrdStatus
                            o_yesterday\tYESTERDAY
                            """);

            // IN tomorrow() / tomorrow('UTC'): pushes down cleanly for both 0-arg and tz-arg day-interval functions
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE TransactTime IN tomorrow()")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("""
                            BTCSOrderID\tOrdStatus
                            o_tomorrow\tTOMORROW
                            """);

            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE TransactTime IN tomorrow('UTC')")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("""
                            BTCSOrderID\tOrdStatus
                            o_tomorrow\tTOMORROW
                            """);
        });
    }

    @Test
    public void testGuardedAndEmptyTableThrowingCastBound() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts " + timestampType.getTypeName()
                    + ", k VARCHAR, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2026-01-05T10:00:00.000000Z', 'k1', 1)");
            bindVariableService.setChar("c", 'x');

            // Throwing runtime-constant cast guarded by a false AND conjunct must short-circuit
            String guardedSql = """
                    SELECT k, v FROM (
                        SELECT * FROM t LATEST ON ts PARTITION BY k
                    ) WHERE v > 100 AND ts >= cast(:c AS TIMESTAMP)
                    """;
            assertQuery(guardedSql)
                    .withPlanContaining("Frame backward scan on: t")
                    .returns("k\tv\n");

            // Same under OR (BETWEEN evaluates runtime-constant bounds in init() on the new planner,
            // so verify BETWEEN stays Frame backward scan without lower-bound pushdown using a valid char)
            assertQuery("""
                    SELECT k, v FROM (
                        SELECT * FROM t LATEST ON ts PARTITION BY k
                    ) WHERE v > 100 AND (ts >= cast(:c AS TIMESTAMP) OR ts >= '2026-01-05')
                    """)
                    .withPlanContaining("Frame backward scan on: t")
                    .returns("k\tv\n");

            bindVariableService.setChar("c", '1');
            assertQuery("""
                    SELECT k, v FROM (
                        SELECT * FROM t LATEST ON ts PARTITION BY k
                    ) WHERE v > 100 AND ts BETWEEN cast(:c AS TIMESTAMP) AND '2026-01-06'
                    """)
                    .withPlanContaining("Frame backward scan on: t")
                    .returns("k\tv\n");
            bindVariableService.setChar("c", 'x');

            // Empty table must not evaluate throwing cast eagerly
            execute("CREATE TABLE empty_t (ts " + timestampType.getTypeName()
                    + ", k VARCHAR, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            assertQuery("""
                    SELECT k, v FROM (
                        SELECT * FROM empty_t LATEST ON ts PARTITION BY k
                    ) WHERE ts >= cast(:c AS TIMESTAMP)
                    """)
                    .withPlanContaining("Frame backward scan on: empty_t")
                    .returns("k\tv\n");

            // True guard still throws ImplicitCastException when outer filter runs on row
            try {
                assertQuery("""
                        SELECT k, v FROM (
                            SELECT * FROM t LATEST ON ts PARTITION BY k
                        ) WHERE v > 0 AND ts >= cast(:c AS TIMESTAMP)
                        """).returns("k\tv\n");
                Assert.fail("Expected ImplicitCastException");
            } catch (ImplicitCastException expected) {
                // expected
            }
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

            final String tsSuffix = timestampType == TestTimestampType.NANO ? ".000000000Z" : ".000000Z";
            final String tsHiSuffix = timestampType == TestTimestampType.NANO ? ".999999999Z" : ".999999Z";
            engine.releaseAllReaders();
            ff = failOpenForPartitions("2026-01-01", "2026-01-04", "2026-01-05");

            // Inner upper bound + outer dynamic lower bound -> exercises LowerBoundRuntimeIntervalModel with baseModel != null
            String sql = """
                    SELECT k, v FROM (
                        SELECT * FROM t WHERE ts < '2026-01-04T00:00:00.000000Z' LATEST ON ts PARTITION BY k
                    ) WHERE ts >= dateadd('d', -3, now())
                    """;
            assertQuery(sql)
                    .withPlanContaining(
                            "Interval backward scan on: t",
                            "intervals: [(\"2026-01-02T15:00:00" + tsSuffix + "\",\"2026-01-03T23:59:59" + tsHiSuffix + "\")]"
                    )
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
                    .withPlanContaining(
                            "Interval backward scan on: t",
                            "intervals: [(\"2026-01-02T00:00:00" + tsSuffix + "\",\"2026-01-03T23:59:59" + tsHiSuffix + "\")]"
                    )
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
    public void testHorizonJoinEmptyOuterLowerBoundOnLatestOnSlave() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (ts " + timestampType.getTypeName()
                    + ", sym SYMBOL, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE prices (ts " + timestampType.getTypeName()
                    + ", sym SYMBOL, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW latest_prices AS (SELECT * FROM prices) EXPIRE ROWS KEEP LATEST PARTITION BY sym");
            execute("INSERT INTO trades VALUES ('2026-01-05T10:00:00.000000Z', 'BTC', 100.0)");
            execute("INSERT INTO prices VALUES ('2026-01-05T09:00:00.000000Z', 'BTC', 99.0)");
            drainWalAndMatViewQueues();

            final String expectedErr = "right-hand side of HORIZON JOIN can only be a table with an optional filter";

            // Wrapper subquery over LATEST ON with no inner WHERE and statically empty outer timestamp filters
            for (String outerPred : new String[]{
                    "ts >= '2026-01-05' AND ts < '2026-01-02'",
                    "ts >= NULL::timestamp",
                    "ts > ts",
                    "ts IN '2000-01-02' AND ts IN '2000-01-03'"
            }) {
                final String subQuerySql = "SELECT t.sym, count() FROM trades t HORIZON JOIN "
                        + "(SELECT * FROM (SELECT * FROM prices LATEST ON ts PARTITION BY sym) WHERE " + outerPred + ") p "
                        + "ON (t.sym = p.sym) RANGE FROM -1m TO 1m STEP 1m AS h";
                assertQuery(subQuerySql).fails(subQuerySql.indexOf("HORIZON JOIN"), expectedErr);

                final String mvSql = "SELECT t.sym, count() FROM trades t HORIZON JOIN "
                        + "(SELECT * FROM latest_prices WHERE " + outerPred + ") p "
                        + "ON (t.sym = p.sym) RANGE FROM -1m TO 1m STEP 1m AS h";
                assertQuery(mvSql).fails(mvSql.indexOf("HORIZON JOIN"), expectedErr);
            }

            // Empty outer filter pushed via HORIZON JOIN ON clause onto a KEEP LATEST MV
            final String onClauseSql = "SELECT t.sym, count() FROM trades t HORIZON JOIN latest_prices p "
                    + "ON (t.sym = p.sym AND p.ts >= '2026-01-05' AND p.ts < '2026-01-02') "
                    + "RANGE FROM -1m TO 1m STEP 1m AS h";
            assertQuery(onClauseSql).fails(
                    onClauseSql.indexOf("latest_prices"),
                    "right-hand side of HORIZON JOIN cannot be materialized view 'latest_prices' because its EXPIRE ROWS policy uses KEEP or a window function"
            );

            // Inner WHERE with empty intrinsic on LATEST ON slave also fails with the same clean SqlException
            final String innerEmptySql = "SELECT t.sym, count() FROM trades t HORIZON JOIN "
                    + "(SELECT * FROM prices WHERE ts > ts LATEST ON ts PARTITION BY sym) p "
                    + "ON (t.sym = p.sym) RANGE FROM -1m TO 1m STEP 1m AS h";
            assertQuery(innerEmptySql).fails(innerEmptySql.indexOf("HORIZON JOIN"), expectedErr);
        });
    }

    @Test
    public void testIndexedSymbolColumnTopNullAndInnerWhereGuard() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor("2026-01-05T15:00:00.000000Z"));
            execute("CREATE TABLE t (ts " + timestampType.getTypeName() + ", v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2026-01-01T10:00:00.000000Z', 0),
                    ('2026-01-05T08:00:00.000000Z', 1),
                    ('2026-01-05T14:10:00.000000Z', 2)
                    """);
            execute("ALTER TABLE t ADD COLUMN sym SYMBOL INDEX");
            execute("""
                    INSERT INTO t VALUES
                    ('2026-01-05T14:20:00.000000Z', 3, 's1'),
                    ('2026-01-05T14:30:00.000000Z', 4, 's2')
                    """);

            // Partial partition (indexRowLo = 1 > 0) including column-top NULL row (row 1, v = 2)
            assertQuery("""
                    SELECT sym, v FROM (
                        SELECT * FROM t LATEST ON ts PARTITION BY sym
                    ) WHERE ts >= dateadd('h', -1, now())
                    """)
                    .withPlanContaining("LatestByAllIndexed", "Interval backward scan on: t")
                    .returns("""
                            sym\tv
                            \t2
                            s1\t3
                            s2\t4
                            """);

            // Partial partition starting at column top (indexRowLo = 2): column-top NULL excluded
            assertQuery("""
                    SELECT sym, v FROM (
                        SELECT * FROM t LATEST ON ts PARTITION BY sym
                    ) WHERE ts >= '2026-01-05T14:20:00.000000Z'
                    """)
                    .withPlanContaining("LatestByAllIndexed", "Interval backward scan on: t")
                    .returns("""
                            sym\tv
                            s1\t3
                            s2\t4
                            """);

            // Inner WHERE (even timestamp-only with filter == null) disables isAllIndexedPreserved
            final String tsSuffix = timestampType == TestTimestampType.NANO ? ".000000000Z" : ".000000Z";
            final String tsHiSuffix = timestampType == TestTimestampType.NANO ? ".999999999Z" : ".999999Z";
            assertQuery("""
                    SELECT sym, v FROM (
                        SELECT * FROM t WHERE ts < '2026-01-06T00:00:00.000000Z' LATEST ON ts PARTITION BY sym
                    ) WHERE ts >= dateadd('h', -1, now())
                    """)
                    .withPlanContaining(
                            "LatestByDeferredListValuesFiltered",
                            "Interval backward scan on: t",
                            "intervals: [(\"2026-01-05T14:00:00" + tsSuffix + "\",\"2026-01-05T23:59:59" + tsHiSuffix + "\")]"
                    )
                    .withPlanNotContaining("LatestByAllIndexed")
                    .returns("""
                            sym\tv
                            \t2
                            s1\t3
                            s2\t4
                            """);

            // Explicit indexed NULL after column top supersedes the column-top NULL row
            execute("INSERT INTO t VALUES ('2026-01-05T14:40:00.000000Z', 5, NULL)");
            assertQuery("""
                    SELECT sym, v FROM (
                        SELECT * FROM t LATEST ON ts PARTITION BY sym
                    ) WHERE ts >= dateadd('h', -1, now())
                    """)
                    .withPlanContaining("LatestByAllIndexed", "Interval backward scan on: t")
                    .returns("""
                            sym\tv
                            s1\t3
                            s2\t4
                            \t5
                            """);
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
                    ('2026-01-05T08:00:00.000000Z', 'o2b', 'BTC-USD', 'EX1', 'MORNING_ONLY', 'c_morning', 'a1'),
                    ('2026-01-05T09:00:00.000000Z', 'o2c', 'BTC-USD', 'EX1', 'MORNING_OLD', 'c1', 'a1'),
                    ('2026-01-05T14:30:00.000000Z', 'o3', 'BTC-USD', 'EX1', 'NEW', 'c1', 'a1'),
                    ('2026-01-05T14:40:00.000000Z', 'o3n', 'BTC-USD', 'EX1', 'NULL_KEY', NULL, 'a1'),
                    ('2026-01-05T14:45:00.000000Z', 'o4', 'BTC-USD', 'EX1', 'FILLED', 'c2', 'a2')
                    """);
            drainWalAndMatViewQueues();

            // Must keep LatestByAllIndexed AND use Interval backward scan on partial partition (indexRowLo > 0)
            assertQuery("SELECT ClientID, OrdStatus FROM mv WHERE TransactTime >= dateadd('h', -1, now())")
                    .withPlanContaining("LatestByAllIndexed", "Interval backward scan on: mv")
                    .returns("""
                            ClientID\tOrdStatus
                            c1\tNEW
                            \tNULL_KEY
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

            // SqlOptimiser.pushLimitFromChooseToNone pushes limitLo directly onto the nested SELECT_MODEL_NONE
            // for an inner multi-column ORDER BY + LIMIT; isLatestByLowerBoundPushable's nested.getLimitLo() == null
            // guard must still block lower-bound pushdown. Compiling with :lim = 1 pushes :lim onto nested,
            // and re-executing the same factory with :lim = -1 picks the oldest latest row (k1), so the outer
            // WHERE filters it out instead of returning k2 from a pre-pruned scan.
            execute("CREATE TABLE t_lim (ts " + timestampType.getTypeName()
                    + ", k VARCHAR, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_lim VALUES
                    ('2026-01-01T10:00:00.000000Z', 'k1', 1),
                    ('2026-01-05T14:30:00.000000Z', 'k2', 2)
                    """);

            assertQuery("""
                    SELECT k, v FROM (
                        t_lim LATEST ON ts PARTITION BY k ORDER BY ts DESC, k LIMIT 1
                    ) WHERE ts >= dateadd('h', -1, now())
                    """)
                    .withPlanContaining("Frame backward scan on: t_lim")
                    .withPlanNotContaining("Interval backward scan on: t_lim")
                    .returns("k\tv\nk2\t2\n");

            final String dynamicLimitSql = """
                    SELECT k, v FROM (
                        t_lim LATEST ON ts PARTITION BY k ORDER BY ts DESC, k LIMIT :lim
                    ) WHERE ts >= dateadd('h', -1, now())
                    """;
            bindVariableService.setLong("lim", 1L);
            assertQuery(dynamicLimitSql)
                    .withPlanContaining("Frame backward scan on: t_lim")
                    .withPlanNotContaining("Interval backward scan on: t_lim")
                    .returns("k\tv\nk2\t2\n");
            try (RecordCursorFactory factory = select(dynamicLimitSql)) {
                assertFactory(factory)
                        .withContext(sqlExecutionContext)
                        .returns("k\tv\nk2\t2\n");

                bindVariableService.setLong("lim", -1L);
                assertFactory(factory)
                        .withContext(sqlExecutionContext)
                        .returns("k\tv\n");
            }

            // Negative LIMIT on ORDER BY ts ASC, k pushes limitLo onto nested via rewriteMultipleTermLimitedOrderByPart1
            assertQuery("""
                    SELECT k, v FROM (
                        t_lim LATEST ON ts PARTITION BY k ORDER BY ts ASC, k LIMIT -1
                    ) WHERE ts >= dateadd('h', -1, now())
                    """)
                    .withPlanContaining("Frame backward scan on: t_lim")
                    .withPlanNotContaining("Interval backward scan on: t_lim")
                    .returns("k\tv\nk2\t2\n");

            // Quoted timestamp without inner LIMIT pushes cleanly
            assertQuery("""
                    SELECT k, v FROM (
                        SELECT * FROM t LATEST ON "transact time" PARTITION BY k
                    ) WHERE "transact time" >= dateadd('h', -1, now())
                    """)
                    .withPlanContaining("Interval backward scan on: t")
                    .returns("k\tv\nk2\t2\n");

            // Shorthand table-expression queries (with unselected ORDER BY column and without outer SELECT) push cleanly
            assertQuery("""
                    SELECT k FROM (
                        t LATEST ON "transact time" PARTITION BY k
                    ) WHERE "transact time" >= dateadd('h', -1, now()) AND v > 1
                    ORDER BY v
                    """)
                    .withPlanContaining("Interval backward scan on: t")
                    .returns("k\nk2\n");

            final String tsSuffix = timestampType == TestTimestampType.NANO ? ".000000000Z" : ".000000Z";
            assertQuery("""
                    (t LATEST ON "transact time" PARTITION BY k)
                    WHERE "transact time" >= dateadd('h', -1, now()) AND v > 1
                    """)
                    .timestamp("transact time")
                    .withPlanContaining("Interval backward scan on: t")
                    .returns("transact time\tk\tv\n2026-01-05T14:30:00" + tsSuffix + "\tk2\t2\n");

            // Table-qualified quoted timestamp in projection and outer WHERE still pushes after column-prefix erasure
            assertQuery("""
                    SELECT s.k, s.v FROM (
                        SELECT t."transact time", t.k, t.v FROM t LATEST ON "transact time" PARTITION BY k
                    ) s WHERE s."transact time" >= dateadd('h', -1, now())
                    """)
                    .withPlanContaining("Interval backward scan on: t")
                    .returns("k\tv\nk2\t2\n");

            // Dotted timestamp alias pushes cleanly after column-prefix erasure
            assertQuery("""
                    SELECT s.k, s.v FROM (
                        SELECT "transact time" AS "t.ts", k, v FROM t LATEST ON "transact time" PARTITION BY k
                    ) s WHERE s."t.ts" >= dateadd('h', -1, now())
                    """)
                    .withPlanContaining("Interval backward scan on: t")
                    .returns("k\tv\nk2\t2\n");

            // Multi-interval inner baseModel + dynamic lower bound exercises minLo intersection and comma formatting in toPlan()
            final String tsHiSuffix = timestampType == TestTimestampType.NANO ? ".999999999Z" : ".999999Z";
            assertQuery("""
                    SELECT k, v FROM (
                        SELECT * FROM t WHERE "transact time" IN '2026-01-01;1d;4d;2' LATEST ON "transact time" PARTITION BY k
                    ) WHERE "transact time" >= dateadd('h', -105, now())
                    """)
                    .withPlanContaining(
                            "Interval backward scan on: t",
                            "intervals: [(\"2026-01-01T06:00:00" + tsSuffix + "\",\"2026-01-01T23:59:59" + tsHiSuffix
                                    + "\"),(\"2026-01-05T00:00:00" + tsSuffix + "\",\"2026-01-05T23:59:59" + tsHiSuffix + "\")]"
                    )
                    .returns("k\tv\nk1\t1\nk2\t2\n");
        });
    }

    @Test
    public void testLateralComputedDerivedTableFilterOverKeepLatest() throws Exception {
        assertMemoryLeak(() -> {
            Assert.assertTrue("PLAN_PARANOIA_MODE must be active", ParanoiaState.PLAN_PARANOIA_MODE);
            execute("CREATE TABLE t (ts " + timestampType.getTypeName()
                    + ", k SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM t) EXPIRE ROWS KEEP LATEST PARTITION BY k");
            execute("""
                    INSERT INTO t VALUES
                    ('2026-01-01T00:00:00.000000Z', 'a', 1),
                    ('2026-01-01T01:00:00.000000Z', 'b', 0),
                    ('2026-01-02T00:00:00.000000Z', 'a', 5),
                    ('2026-01-02T01:00:00.000000Z', 'b', 9),
                    ('2026-01-03T00:00:00.000000Z', 'c', NULL)
                    """);
            drainWalAndMatViewQueues();

            final String tsSuffix = timestampType == TestTimestampType.NANO ? ".000000000Z" : ".000000Z";
            final String tsA = "2026-01-02T00:00:00" + tsSuffix;
            final String tsB = "2026-01-02T01:00:00" + tsSuffix;

            // Latest rows per key: ('a', 5) at 2026-01-02T00:00, ('b', 9) at 2026-01-02T01:00, ('c', NULL) at 2026-01-03T00:00.
            // Self-join on k duplicates ('a', 5) and ('b', 9) twice each (two rows of 'a' and two rows of 'b' in t2).
            // For outer o:
            // - o = ('a', 1): matches j.v > 1 -> a(5) x2, b(9) x2
            // - o = ('b', 0): matches j.v > 0 -> a(5) x2, b(9) x2
            // - o = ('a', 5): matches j.v > 5 -> b(9) x2
            // - o = ('b', 9): matches nothing
            // - o = ('c', NULL): matches nothing
            // v1 = j.v + 1 -> 6 for 'a', 10 for 'b'.
            final String expectedAllMatches = "k\tmk\tts\n"
                    + "a\ta\t" + tsA + "\n"
                    + "a\ta\t" + tsA + "\n"
                    + "a\tb\t" + tsB + "\n"
                    + "a\tb\t" + tsB + "\n"
                    + "a\tb\t" + tsB + "\n"
                    + "a\tb\t" + tsB + "\n"
                    + "b\ta\t" + tsA + "\n"
                    + "b\ta\t" + tsA + "\n"
                    + "b\tb\t" + tsB + "\n"
                    + "b\tb\t" + tsB + "\n";

            final String expectedOnlyB = "k\tmk\tts\n"
                    + "a\tb\t" + tsB + "\n"
                    + "a\tb\t" + tsB + "\n"
                    + "a\tb\t" + tsB + "\n"
                    + "a\tb\t" + tsB + "\n"
                    + "b\tb\t" + tsB + "\n"
                    + "b\tb\t" + tsB + "\n";

            for (String source : new String[]{"(SELECT * FROM t LATEST ON ts PARTITION BY k)", "mv"}) {
                final String scanTable = "mv".equals(source) ? "mv" : "t";
                // Comparison over computed non-timestamp projection
                assertQuery(lateralDerivedFilterSql(source, "j.v + 1 AS v1, j.k, j.ts", "v1 > 1", true, true))
                        .expectSize()
                        .returns(expectedAllMatches);

                // Negated comparison over computed non-timestamp projection
                assertQuery(lateralDerivedFilterSql(source, "j.v + 1 AS v1, j.k, j.ts", "NOT (v1 < 8)", true, true))
                        .expectSize()
                        .returns(expectedOnlyB);

                // OR equality union over computed non-timestamp projection
                assertQuery(lateralDerivedFilterSql(source, "j.v + 1 AS v1, j.k, j.ts", "v1 = 6 OR v1 = 10", true, true))
                        .expectSize()
                        .returns(expectedAllMatches);

                // IN + OR union over computed non-timestamp projection
                assertQuery(lateralDerivedFilterSql(source, "j.v + 1 AS v1, j.k, j.ts", "v1 IN (6, 7) OR v1 = 10", true, true))
                        .expectSize()
                        .returns(expectedAllMatches);

                // Combined computed filter and timestamp lower bound (without projecting ts in the LATERAL output)
                assertQuery(lateralDerivedFilterSql(source, "j.v + 1 AS v1, j.k, j.ts", "v1 > 1 AND ts >= '2026-01-02T01:00:00.000000Z'", false, true))
                        .expectSize()
                        .withPlanContaining("Interval backward scan on: " + scanTable)
                        .returns("""
                                k\tmk
                                a\tb
                                a\tb
                                a\tb
                                a\tb
                                b\tb
                                b\tb
                                """);
            }
        });
    }

    @Test
    public void testLateralComputedDerivedTableFilterSubstitutionShapes() throws Exception {
        assertMemoryLeak(() -> {
            Assert.assertTrue("PLAN_PARANOIA_MODE must be active", ParanoiaState.PLAN_PARANOIA_MODE);
            execute("CREATE TABLE t (ts " + timestampType.getTypeName()
                    + ", k SYMBOL INDEX, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2026-01-01T00:00:00.000000Z', 'a', 1),
                    ('2026-01-02T00:00:00.000000Z', 'a', 5),
                    ('2026-01-02T02:00:00.000000Z', 'b', 9)
                    """);

            final String tsSuffix = timestampType == TestTimestampType.NANO ? ".000000000Z" : ".000000Z";
            final String tsA2 = "2026-01-02T00:00:00" + tsSuffix;
            final String tsB = "2026-01-02T02:00:00" + tsSuffix;

            // Plain table scan (no LATEST ON): filter pushes down to ScanPlan where IntervalExtractor runs.
            // o=('a',1): j.v>1 -> a(5) x2 (t2 has 2 'a' rows), b(9) x1
            // o=('a',5): j.v>5 -> b(9) x1
            // o=('b',9): nothing
            assertQuery(lateralDerivedFilterSql("t", "j.v + 1 AS v1, j.k, j.ts", "v1 > 6", true, true))
                    .expectSize()
                    .returns("k\tmk\tts\n"
                            + "a\tb\t" + tsB + "\n"
                            + "a\tb\t" + tsB + "\n");

            // Projected constant: must neither ClassCastException nor leave an unfolded constant predicate.
            assertQuery(lateralDerivedFilterSql("t", "42 AS c1, j.k, j.ts", "c1 > 1 AND k = 'b'", true, true))
                    .expectSize()
                    .returns("k\tmk\tts\n"
                            + "a\tb\t" + tsB + "\n"
                            + "a\tb\t" + tsB + "\n");

            assertQuery(lateralDerivedFilterSql("t", "42 AS c1, j.k, j.ts", "c1 < 1", true, false))
                    .noRandomAccess()
                    .returns("k\tmk\tts\n");

            // Projected NULL constant used in arithmetic expression.
            assertQuery(lateralDerivedFilterSql("t", "NULL::INT AS n1, j.v, j.k, j.ts", "n1 + v > 1", false, false))
                    .noRandomAccess()
                    .returns("k\tmk\n");

            // Projected bind variable.
            bindVariableService.clear();
            bindVariableService.setInt(0, 7);
            assertQuery(lateralDerivedFilterSql("t", "$1 AS p1, j.v, j.k, j.ts", "p1 < v", false, true))
                    .expectSize()
                    .returns("k\tmk\na\tb\na\tb\n");

            // Projected outer column.
            assertQuery(lateralDerivedFilterSql("t", "o.v AS ov, j.k, j.ts", "ov > 2", false, true))
                    .expectSize()
                    .returns("k\tmk\na\tb\n");

            // Projected subquery predicate (IN subquery): selecting is_max in the LATERAL output makes
            // isComputingProjectMergeable pass so ProjectionMerge.moveFiltersBelow calls trySubstituteProjection,
            // leaves isProjectedOffset unset, and declines moving the CursorExpression filter below the projection.
            assertQuery("""
                    SELECT o.k, l.mk, l.is_max
                    FROM t o
                    CROSS JOIN LATERAL (
                        SELECT k AS mk, is_max
                        FROM (
                            SELECT j.k IN (SELECT k FROM t WHERE v = 9) AS is_max, j.k, j.ts
                            FROM (
                                SELECT m.ts, m.v, m.k
                                FROM t m
                                JOIN t t2 ON m.k = t2.k
                            ) j
                            WHERE j.v > o.v
                        )
                        WHERE is_max
                    ) l
                    ORDER BY o.k, l.mk
                    """)
                    .expectSize()
                    .withPlanContaining("Filter filter: is_max", "VirtualRecord")
                    .returns("""
                            k\tmk\tis_max
                            a\tb\ttrue
                            a\tb\ttrue
                            """);

            // Projected dateadd with non-constant stride: must not be marked as projected offset.
            assertQuery(lateralDerivedFilterSql("t", "dateadd('h', j.v, j.ts) AS ts1, j.k, j.ts", "ts1 >= '2026-01-02T10:00:00.000000Z'", true, true))
                    .expectSize()
                    .returns("k\tmk\tts\n"
                            + "a\tb\t" + tsB + "\n"
                            + "a\tb\t" + tsB + "\n");

            // Projected dateadd over non-column expression (date_trunc) and nested dateadd.
            assertQuery(lateralDerivedFilterSql("t", "dateadd('h', 1, date_trunc('day', j.ts)) AS ts1, j.k, j.ts", "ts1 >= '2026-01-02T01:00:00.000000Z'", true, true))
                    .expectSize()
                    .returns("k\tmk\tts\n"
                            + "a\ta\t" + tsA2 + "\n"
                            + "a\ta\t" + tsA2 + "\n"
                            + "a\tb\t" + tsB + "\n"
                            + "a\tb\t" + tsB + "\n");

            assertQuery(lateralDerivedFilterSql("t", "dateadd('h', 1, dateadd('m', 5, j.ts)) AS ts1, j.k, j.ts", "ts1 >= '2026-01-02T02:00:00.000000Z'", true, true))
                    .expectSize()
                    .returns("k\tmk\tts\n"
                            + "a\tb\t" + tsB + "\n"
                            + "a\tb\t" + tsB + "\n");

            // Projected dateadd alongside raw ts: ts1 = ts must be empty and ts1 != ts must keep all matches.
            assertQuery(lateralDerivedFilterSql("t", "dateadd('h', 1, j.ts) AS ts1, j.k, j.ts", "ts1 = ts", true, false))
                    .noRandomAccess()
                    .returns("k\tmk\tts\n");

            assertQuery(lateralDerivedFilterSql("t", "dateadd('h', 1, j.ts) AS ts1, j.k, j.ts", "ts1 != ts", true, true))
                    .expectSize()
                    .returns("k\tmk\tts\n"
                            + "a\ta\t" + tsA2 + "\n"
                            + "a\ta\t" + tsA2 + "\n"
                            + "a\tb\t" + tsB + "\n"
                            + "a\tb\t" + tsB + "\n");

            // Mixed projected offsets on the same column: ts1 = ts2 must be empty and ts1 != ts2 must keep all matches.
            assertQuery(lateralDerivedFilterSql("t", "dateadd('h', 1, j.ts) AS ts1, dateadd('h', 2, j.ts) AS ts2, j.k, j.ts", "ts1 = ts2", true, false))
                    .noRandomAccess()
                    .returns("k\tmk\tts\n");

            assertQuery(lateralDerivedFilterSql("t", "dateadd('h', 1, j.ts) AS ts1, dateadd('h', 2, j.ts) AS ts2, j.k, j.ts", "ts1 != ts2", true, true))
                    .expectSize()
                    .returns("k\tmk\tts\n"
                            + "a\ta\t" + tsA2 + "\n"
                            + "a\ta\t" + tsA2 + "\n"
                            + "a\tb\t" + tsB + "\n"
                            + "a\tb\t" + tsB + "\n");

            // and_offset over a projected timestamp offset keeps isProjectedOffset on both layers and uses an interval scan.
            assertQuery(lateralDerivedFilterSql("t", "dateadd('m', 5, j.ts) AS ts1, j.k", "and_offset(ts1 >= '2026-01-02T01:05:00.000000Z', 'h', 1)", false, true))
                    .expectSize()
                    .withPlanContaining("Interval forward scan on: t")
                    .returns("k\tmk\na\tb\na\tb\n");

            // and_offset over a pass-through timestamp column keeps isProjectedOffset when substituted.
            assertQuery(lateralDerivedFilterSql("t", "j.v + 1 AS v1, j.ts, j.k", "and_offset(ts >= '2026-01-02T01:00:00.000000Z', 'h', 1) AND v1 > 1", false, true))
                    .expectSize()
                    .returns("k\tmk\na\tb\na\tb\n");

            // Equality keying the LATERAL body on a computed column stays above the computing projection.
            assertQuery(lateralDerivedFilterSql("t", "j.v - 4 AS v1, j.k, j.ts", "v1 = o.v", false, true))
                    .expectSize()
                    .returns("k\tmk\na\ta\na\ta\na\tb\n");

            // Projected offset pushdown declines cleanly when substituting the offset deepens past max depth.
            final String nestedOffsetSql = """
                    SELECT k
                    FROM (
                        SELECT k, dateadd('h', 1, ts1) AS ts2
                        FROM (
                            SELECT k, dateadd('m', 5, ts) AS ts1
                            FROM t
                        )
                    )
                    WHERE ts2 >= '2026-01-02T03:05:00.000000Z'
                    """;
            setProperty(PropertyKey.CAIRO_SQL_EXPRESSION_MAX_DEPTH, 2);
            try {
                assertQuery(nestedOffsetSql)
                        .withPlanContaining("Frame forward scan on: t", "VirtualRecord")
                        .withPlanNotContaining("Interval forward scan on: t")
                        .returns("k\nb\n");
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_EXPRESSION_MAX_DEPTH, 1000);
            }
            assertQuery(nestedOffsetSql)
                    .withPlanContaining("Interval forward scan on: t")
                    .withPlanNotContaining("Frame forward scan on: t")
                    .returns("k\nb\n");
        });
    }

    @Test
    public void testLateralProjectedDateaddIntervalScans() throws Exception {
        assertMemoryLeak(() -> {
            Assert.assertTrue("PLAN_PARANOIA_MODE must be active", ParanoiaState.PLAN_PARANOIA_MODE);
            execute("CREATE TABLE t (ts " + timestampType.getTypeName()
                    + ", other_ts " + timestampType.getTypeName()
                    + ", k SYMBOL INDEX, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM t) EXPIRE ROWS KEEP LATEST PARTITION BY k");
            execute("""
                    INSERT INTO t VALUES
                    ('2026-01-01T00:00:00.000000Z', '2026-01-10T00:00:00.000000Z', 'a', 1),
                    ('2026-01-02T00:00:00.000000Z', '2026-01-11T00:00:00.000000Z', 'a', 5),
                    ('2026-01-02T02:00:00.000000Z', '2026-01-12T00:00:00.000000Z', 'b', 9),
                    ('2026-01-05T00:00:00.000000Z', '2026-01-15T00:00:00.000000Z', 'c', 12)
                    """);
            drainWalAndMatViewQueues();

            final String tsSuffix = timestampType == TestTimestampType.NANO ? ".000000000Z" : ".000000Z";
            final String tsHiSuffix = timestampType == TestTimestampType.NANO ? ".999999999Z" : ".999999Z";
            final String tsA2 = "2026-01-02T00:00:00" + tsSuffix;
            final String tsB = "2026-01-02T02:00:00" + tsSuffix;
            final String tsC = "2026-01-05T00:00:00" + tsSuffix;

            // Plain table, both join-LATERAL and single-table LATERAL: projected dateadd('h', 1, ts) keeps exact
            // interval scans with zero residual Async Filter on !=, IN (t1, t2), NOT IN 'day', and OR unions.
            // On TIMESTAMP_NS, a positive shift over an open-lower interval (!= and NOT IN) wraps near Long.MAX_VALUE,
            // so invertConstantShift declines those two shapes by design; a negative shift does not wrap and keeps
            // interval scans on both precisions.
            final String[] fixedPredicates = {
                    "ts1 != '2026-01-02T01:00:00.000000Z'",
                    "ts1 IN ('2026-01-02T01:00:00.000000Z', '2026-01-02T03:00:00.000000Z')",
                    "ts1 NOT IN '2026-01-02'",
                    "ts1 = '2026-01-02T01:00:00.000000Z' OR ts1 = '2026-01-02T03:00:00.000000Z'"
            };
            final boolean[] hasOpenLowerBound = {true, false, true, false};
            final String[] joinExpected = {
                    "k\tmk\tts\n"
                            + "a\tb\t" + tsB + "\n"
                            + "a\tb\t" + tsB + "\n"
                            + "a\tc\t" + tsC + "\n"
                            + "a\tc\t" + tsC + "\n"
                            + "b\tc\t" + tsC + "\n",
                    "k\tmk\tts\n"
                            + "a\ta\t" + tsA2 + "\n"
                            + "a\ta\t" + tsA2 + "\n"
                            + "a\tb\t" + tsB + "\n"
                            + "a\tb\t" + tsB + "\n",
                    "k\tmk\tts\n"
                            + "a\tc\t" + tsC + "\n"
                            + "a\tc\t" + tsC + "\n"
                            + "b\tc\t" + tsC + "\n",
                    "k\tmk\tts\n"
                            + "a\ta\t" + tsA2 + "\n"
                            + "a\ta\t" + tsA2 + "\n"
                            + "a\tb\t" + tsB + "\n"
                            + "a\tb\t" + tsB + "\n"
            };
            final String[] singleExpected = {
                    "k\tmk\tts\n"
                            + "a\tb\t" + tsB + "\n"
                            + "a\tb\t" + tsB + "\n"
                            + "a\tc\t" + tsC + "\n"
                            + "a\tc\t" + tsC + "\n"
                            + "b\tc\t" + tsC + "\n",
                    "k\tmk\tts\n"
                            + "a\ta\t" + tsA2 + "\n"
                            + "a\tb\t" + tsB + "\n"
                            + "a\tb\t" + tsB + "\n",
                    "k\tmk\tts\n"
                            + "a\tc\t" + tsC + "\n"
                            + "a\tc\t" + tsC + "\n"
                            + "b\tc\t" + tsC + "\n",
                    "k\tmk\tts\n"
                            + "a\ta\t" + tsA2 + "\n"
                            + "a\tb\t" + tsB + "\n"
                            + "a\tb\t" + tsB + "\n"
            };
            for (int i = 0; i < fixedPredicates.length; i++) {
                final boolean expectIntervalScan = timestampType != TestTimestampType.NANO || !hasOpenLowerBound[i];
                final var joinAssertion = assertQuery(lateralDerivedFilterSql("t", "dateadd('h', 1, j.ts) AS ts1, j.k, j.ts", fixedPredicates[i], true, true))
                        .expectSize();
                if (expectIntervalScan) {
                    joinAssertion.withPlanContaining("Interval forward scan on: t").withPlanNotContaining("Async Filter");
                }
                joinAssertion.returns(joinExpected[i]);

                final var singleAssertion = assertQuery(lateralSingleTableFilterSql("t", "dateadd('h', 1, m.ts) AS ts1, m.k, m.ts", fixedPredicates[i], true))
                        .expectSize();
                if (expectIntervalScan) {
                    singleAssertion.withPlanContaining("Interval forward scan on: t").withPlanNotContaining("Async Filter");
                }
                singleAssertion.returns(singleExpected[i]);
            }

            // Negative shift on != and NOT IN keeps exact Interval forward scan with zero residual on both precisions.
            assertQuery(lateralSingleTableFilterSql("t", "dateadd('h', -1, m.ts) AS ts1, m.k, m.ts", "ts1 != '2026-01-01T23:00:00.000000Z'", true))
                    .expectSize()
                    .withPlanContaining("Interval forward scan on: t")
                    .withPlanNotContaining("Async Filter")
                    .returns(singleExpected[0]);

            assertQuery(lateralSingleTableFilterSql("t", "dateadd('h', -1, m.ts) AS ts1, m.k, m.ts", "ts1 NOT IN '2026-01-02'", true))
                    .expectSize()
                    .withPlanContaining("Interval forward scan on: t")
                    .withPlanNotContaining("Async Filter")
                    .returns("k\tmk\tts\n"
                            + "a\ta\t" + tsA2 + "\n"
                            + "a\tc\t" + tsC + "\n"
                            + "a\tc\t" + tsC + "\n"
                            + "b\tc\t" + tsC + "\n");

            // KEEP LATEST MV and LATEST ON with ts1 IN (t1, t2) and ts1 = t1 OR ts1 = t2 keep Interval backward scan.
            // Also verify ts1 != ts and ts1 != ts2 do not misclassify as self-contradiction on KEEP LATEST / LATEST ON.
            final String expectedLatestIn = "k\tmk\tts\n"
                    + "a\ta\t" + tsA2 + "\n"
                    + "a\ta\t" + tsA2 + "\n"
                    + "a\tb\t" + tsB + "\n"
                    + "a\tb\t" + tsB + "\n";
            final String expectedLatestAll = "k\tmk\tts\n"
                    + "a\ta\t" + tsA2 + "\n"
                    + "a\ta\t" + tsA2 + "\n"
                    + "a\tb\t" + tsB + "\n"
                    + "a\tb\t" + tsB + "\n"
                    + "a\tc\t" + tsC + "\n"
                    + "a\tc\t" + tsC + "\n"
                    + "b\tc\t" + tsC + "\n";
            final String expectedLowerInterval = "intervals: [(\"2026-01-02T00:00:00" + tsSuffix + "\",\"MAX\")]";
            for (String source : new String[]{"(SELECT * FROM t LATEST ON ts PARTITION BY k)", "mv"}) {
                final String scanTable = "mv".equals(source) ? "mv" : "t";
                for (String predicate : new String[]{
                        "ts1 IN ('2026-01-02T01:00:00.000000Z', '2026-01-02T03:00:00.000000Z')",
                        "ts1 = '2026-01-02T01:00:00.000000Z' OR ts1 = '2026-01-02T03:00:00.000000Z'"
                }) {
                    assertQuery(lateralDerivedFilterSql(source, "dateadd('h', 1, j.ts) AS ts1, j.k, j.ts", predicate, true, true))
                            .expectSize()
                            .withPlanContaining("Interval backward scan on: " + scanTable, expectedLowerInterval)
                            .returns(expectedLatestIn);
                }

                assertQuery(lateralDerivedFilterSql(source, "dateadd('h', 1, j.ts) AS ts1, j.k, j.ts", "ts1 != ts", true, true))
                        .expectSize()
                        .returns(expectedLatestAll);

                assertQuery(lateralDerivedFilterSql(source, "dateadd('h', 1, j.ts) AS ts1, j.k, j.ts", "ts != ts1", true, true))
                        .expectSize()
                        .returns(expectedLatestAll);

                assertQuery(lateralDerivedFilterSql(source, "dateadd('h', 1, j.ts) AS ts1, dateadd('h', 2, j.ts) AS ts2, j.k, j.ts", "ts1 != ts2", true, true))
                        .expectSize()
                        .returns(expectedLatestAll);

                assertQuery(lateralDerivedFilterSql(source, "dateadd('h', 1, j.ts) AS ts1, dateadd('m', 1, j.ts) AS ts2, j.k, j.ts", "ts1 != ts2", true, true))
                        .expectSize()
                        .returns(expectedLatestAll);

                assertQuery(lateralDerivedFilterSql(source, "dateadd('h', 1, dateadd('m', 5, j.ts)) AS ts1, dateadd('h', 1, j.ts) AS ts2, j.k, j.ts", "ts1 != ts2", true, true))
                        .expectSize()
                        .returns(expectedLatestAll);

                // Distinct designated-timestamp aliases and identical projected offset chains still fold !=, <, > to Empty table.
                final String expectedAliasedTs = timestampType == TestTimestampType.NANO ? "b" : "a";
                for (String op : new String[]{"!=", "<", ">"}) {
                    assertQuery("""
                            SELECT a, b, k
                            FROM (SELECT ts AS a, ts AS b, ts::TIMESTAMP AS ts_cast, k FROM %s)
                            WHERE a %s b AND ts_cast >= '2026-01-01' AND rnd_double() >= 0.0
                            """.formatted(source, op))
                            .timestamp(expectedAliasedTs)
                            .withPlanContaining("Empty table")
                            .returns("a\tb\tk\n");
                }

                assertQuery("""
                        SELECT k
                        FROM (SELECT dateadd('h', 1, ts) AS ts1, dateadd('h', 1, ts) AS ts2, k FROM %s)
                        WHERE ts1 != ts2
                        """.formatted(source))
                        .withPlanContaining("Empty table")
                        .returns("k\n");

                assertQuery("""
                        SELECT k
                        FROM (
                            SELECT dateadd('h', 1, ts1) AS ts2, dateadd('h', 1, ts1) AS ts3, k
                            FROM (SELECT dateadd('m', 5, ts) AS ts1, k FROM %s)
                        )
                        WHERE ts2 != ts3
                        """.formatted(source))
                        .withPlanContaining("Empty table")
                        .returns("k\n");
            }

            // Calendar unit dateadd('M', 1, m.ts): keeps tight 4-day bounds and Interval forward scan rather than
            // widening by a full month or falling back to a full scan.
            assertQuery(lateralSingleTableFilterSql("t", "dateadd('M', 1, m.ts) AS ts1, m.k, m.ts", "ts1 IN '2026-02-02'", true))
                    .expectSize()
                    .withPlanContaining(
                            "Interval forward scan on: t",
                            "intervals: [(\"2026-01-02T00:00:00" + tsSuffix + "\",\"2026-01-05T23:59:59" + tsHiSuffix + "\")]"
                    )
                    .withPlanNotContaining("2025-12-02")
                    .returns("k\tmk\tts\n"
                            + "a\ta\t" + tsA2 + "\n"
                            + "a\tb\t" + tsB + "\n"
                            + "a\tb\t" + tsB + "\n");

            assertQuery(lateralSingleTableFilterSql("t", "dateadd('M', 1, m.ts) AS ts1, m.k, m.ts", "ts1 >= '2026-02-02'", true))
                    .expectSize()
                    .withPlanContaining(
                            "Interval forward scan on: t",
                            "intervals: [(\"2026-01-02T00:00:00" + tsSuffix + "\",\"MAX\")]"
                    )
                    .withPlanNotContaining("2025-12-02")
                    .returns("k\tmk\tts\n"
                            + "a\ta\t" + tsA2 + "\n"
                            + "a\tb\t" + tsB + "\n"
                            + "a\tb\t" + tsB + "\n"
                            + "a\tc\t" + tsC + "\n"
                            + "a\tc\t" + tsC + "\n"
                            + "b\tc\t" + tsC + "\n");

            assertQuery(lateralSingleTableFilterSql(
                    "t",
                    "dateadd('M', 1, m.ts) AS ts1, m.k, m.ts",
                    "ts1 IN ('2026-02-02T00:00:00.000000Z', '2026-02-05T00:00:00.000000Z')",
                    true
            ))
                    .expectSize()
                    .withPlanContaining(
                            "Interval forward scan on: t",
                            "intervals: [(\"2026-01-02T00:00:00" + tsSuffix + "\",\"2026-01-08T00:00:00" + tsSuffix + "\")]"
                    )
                    .returns("k\tmk\tts\n"
                            + "a\ta\t" + tsA2 + "\n"
                            + "a\tc\t" + tsC + "\n"
                            + "a\tc\t" + tsC + "\n"
                            + "b\tc\t" + tsC + "\n");

            // Projected offset over a non-designated timestamp column stays a residual filter without shifting ts.
            assertQuery(lateralSingleTableFilterSql("t", "dateadd('h', 1, m.other_ts) AS ots1, m.k, m.ts", "ots1 >= '2026-01-12T01:00:00.000000Z'", true))
                    .expectSize()
                    .returns("k\tmk\tts\n"
                            + "a\tb\t" + tsB + "\n"
                            + "a\tb\t" + tsB + "\n"
                            + "a\tc\t" + tsC + "\n"
                            + "a\tc\t" + tsC + "\n"
                            + "b\tc\t" + tsC + "\n");
        });
    }

    @Test
    public void testLiveViewEmptyAndNonEmptyLatestOnOuterFilters() throws Exception {
        assertMemoryLeak(() -> {
            Assert.assertTrue("PLAN_PARANOIA_MODE must be active", ParanoiaState.PLAN_PARANOIA_MODE);
            setCurrentMicros(0L);
            execute("CREATE TABLE base (ts " + timestampType.getTypeName()
                    + ", sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s IN MEMORY 30m START FROM NOW AS "
                    + "SELECT ts, sym, price, count(*) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 100 PRECEDING AND CURRENT ROW) AS rn "
                    + "FROM base");

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("""
                        INSERT INTO base VALUES
                        ('2026-01-01T10:00:00.000000Z', 's1', 10.0),
                        ('2026-01-03T10:00:00.000000Z', 's2', 20.0),
                        ('2026-01-05T14:30:00.000000Z', 's1', 30.0)
                        """);
                drainWalQueue();
                while (job.run()) {
                    // first tick at clock 0 flushes the batch to disk
                }
                drainWalQueue();

                // Add an unflushed lead row at clock 0 so the live view holds both flushed disk rows and an active RAM lead.
                execute("INSERT INTO base VALUES ('2026-01-05T14:45:00.000000Z', 's3', 40.0)");
                drainWalQueue();
                while (job.run()) {
                    // consume into RAM lead without advancing past FLUSH EVERY 1s
                }
            }

            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            final LiveViewInMemoryTier tier = instance.getInMemoryTier();
            Assert.assertNotNull(tier);
            Assert.assertTrue("live view tier must hold rows", tier.getSlot(tier.getPublishedIdx()).rowCount() > 0);
            Assert.assertTrue("live view must have unflushed lead rows", instance.getLeadRowCount() > 0);

            setCurrentMicros(MicrosTimestampDriver.floor("2026-01-05T15:00:00.000000Z"));

            final String[] emptySqls = {
                    // Contradictory static outer interval pushed onto Live View LATEST ON
                    """
                            SELECT sym, price FROM (
                                SELECT * FROM lv LATEST ON ts PARTITION BY sym
                            ) WHERE ts > '2026-01-05' AND ts < '2026-01-01'
                            """,
                    // Self-comparison false outer filter pushed onto Live View LATEST ON
                    """
                            SELECT sym, price FROM (
                                SELECT * FROM lv LATEST ON ts PARTITION BY sym
                            ) WHERE ts > ts
                            """,
                    // Contradictory inner + outer static intervals on Live View LATEST ON
                    """
                            SELECT sym, price FROM (
                                SELECT * FROM lv WHERE ts < '2026-01-02' LATEST ON ts PARTITION BY sym
                            ) WHERE ts >= '2026-01-05'
                            """,
                    // Empty inner self-comparison on Live View LATEST ON
                    "SELECT sym, price FROM lv WHERE ts != ts LATEST ON ts PARTITION BY sym",
                    "SELECT sym, price FROM lv WHERE ts > ts LATEST ON ts PARTITION BY sym",
                    // Contradictory inner timestamp equality intervals on Live View LATEST ON
                    "SELECT sym, price FROM lv WHERE ts = '2026-01-05' AND ts = '2026-01-01' LATEST ON ts PARTITION BY sym",
                    // Constant-false inner filter on Live View LATEST ON
                    "SELECT sym, price FROM lv WHERE false LATEST ON ts PARTITION BY sym",
                    // Contradictory inner key filter on Live View LATEST ON
                    "SELECT sym, price FROM lv WHERE sym = 's1' AND sym = 's2' LATEST ON ts PARTITION BY sym",
                    // Plain Live View scan with intrinsic-false interval
                    "SELECT sym, price FROM lv WHERE ts != ts",
                    "SELECT sym, price FROM lv WHERE ts = '2026-01-05' AND ts = '2026-01-01'"
            };

            final AtomicBoolean slotPinned = new AtomicBoolean();
            for (String sql : emptySqls) {
                slotPinned.set(false);
                LiveViewRecordCursorFactory.setOnSlotPinnedHook(() -> slotPinned.set(true));
                try {
                    assertQuery(sql)
                            .noLeakCheck()
                            .withPlanContaining("Empty table")
                            .withPlanNotContaining("LiveView")
                            .returns("sym\tprice\n");

                    try (RecordCursorFactory factory = select(sql)) {
                        Assert.assertFalse("empty scan must not be wrapped in LiveViewRecordCursorFactory",
                                containsLiveViewFactory(factory));
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertFalse(cursor.hasNext());
                            Assert.assertFalse("empty scan must not pin the live-view tier", slotPinned.get());
                            Assert.assertFalse("empty scan must not hold a live-view tier pin", isPublishedSlotReaderPinned(tier));
                        }
                    }
                } finally {
                    LiveViewRecordCursorFactory.setOnSlotPinnedHook(null);
                }
                Assert.assertFalse("tier must remain unpinned after cursor close", isPublishedSlotReaderPinned(tier));
            }

            // Security authorization must still be enforced when opening an empty Live View scan.
            try (SqlExecutionContext denyCtx = new SqlExecutionContextImpl(engine, 1).with(
                    new AllowAllSecurityContext() {
                        @Override
                        public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
                            for (int i = 0, n = columnNames.size(); i < n; i++) {
                                if (Chars.equalsIgnoreCase(columnNames.getQuick(i), "price")) {
                                    throw CairoException.nonCritical()
                                            .put("permission denied [table=").put(tableToken.getTableName())
                                            .put(", column=price]");
                                }
                            }
                        }
                    }
            )) {
                assertQuery("""
                        SELECT sym, price FROM (
                            SELECT * FROM lv LATEST ON ts PARTITION BY sym
                        ) WHERE ts > '2026-01-05' AND ts < '2026-01-01'
                        """)
                        .withContext(denyCtx)
                        .noLeakCheck()
                        .failsWith("permission denied [table=lv, column=price]");
            }

            // Non-empty static and dynamic outer lower bounds on Live View LATEST ON still work under PLAN_PARANOIA_MODE.
            // Direct LATEST ON on a live view is disk-only (s1=30.0 is flushed; s3=40.0 is still in RAM lead).
            final String nonEmptyStaticSql = """
                    SELECT sym, price FROM (
                        SELECT * FROM lv LATEST ON ts PARTITION BY sym
                    ) WHERE ts >= '2026-01-04' ORDER BY sym
                    """;
            assertQuery(nonEmptyStaticSql)
                    .noLeakCheck()
                    .withPlanContaining("LiveView", "Interval backward scan on: lv")
                    .returns("""
                            sym\tprice
                            s1\t30.0
                            """);

            // Confirm the slot-pin hook observes transient tier pinning on a wrapped Live View scan.
            slotPinned.set(false);
            LiveViewRecordCursorFactory.setOnSlotPinnedHook(() -> slotPinned.set(true));
            try (RecordCursorFactory factory = select(nonEmptyStaticSql)) {
                Assert.assertTrue("non-empty scan must be wrapped in LiveViewRecordCursorFactory",
                        containsLiveViewFactory(factory));
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertTrue("non-empty LiveView scan must trigger the slot-pin hook", slotPinned.get());
                }
            } finally {
                LiveViewRecordCursorFactory.setOnSlotPinnedHook(null);
            }
            Assert.assertFalse("tier must remain unpinned after non-empty cursor close", isPublishedSlotReaderPinned(tier));

            assertQuery("""
                    SELECT sym, price FROM (
                        SELECT * FROM lv LATEST ON ts PARTITION BY sym
                    ) WHERE ts >= dateadd('h', -1, now()) ORDER BY sym
                    """)
                    .noLeakCheck()
                    .withPlanContaining("LiveView", "Interval backward scan on: lv")
                    .returns("""
                            sym\tprice
                            s1\t30.0
                            """);

            execute("DROP LIVE VIEW lv");
        });
    }

    @Test
    public void testMonotonicStringToStrAndDateBounds() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor("2026-01-05T15:00:00.000000Z"));
            createOrdersAndKeepLatestView("BTCSOrderID", false);
            execute("""
                    INSERT INTO orders VALUES
                    ('2026-01-01T10:00:00.000000Z', 'o1', 'BTC-USD', 'EX1', 'OLD', 'c1', 'a1'),
                    ('2026-01-05T14:30:00.000000Z', 'o2', 'BTC-USD', 'EX1', 'RECENT', 'c2', 'a2')
                    """);
            drainWalAndMatViewQueues();

            // Monotonic function with valid ISO STRING bind must stay on Frame backward scan and return exact rows
            bindVariableService.setStr(0, "2026-01-05");
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE date_trunc('day', TransactTime) >= $1")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("BTCSOrderID\tOrdStatus\no2\tRECENT\n");

            // Monotonic function with runtime STRING expression to_str(...)
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE date_trunc('day', TransactTime) >= to_str(now(), 'yyyy-MM-dd')")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("BTCSOrderID\tOrdStatus\no2\tRECENT\n");

            // Monotonic function with in-range DATE bind stays on Frame backward scan
            bindVariableService.setDate("d", DateFormatUtils.parseUTCDate("2026-01-05T00:00:00.000Z"));
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE date_trunc('day', TransactTime) >= :d")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("BTCSOrderID\tOrdStatus\no2\tRECENT\n");
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE date_trunc('day', TransactTime) = :d")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("BTCSOrderID\tOrdStatus\no2\tRECENT\n");

            // Direct comparison with DATE bind pushes down (widening allowed on advisory LATEST ON path)
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE TransactTime >= :d")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("BTCSOrderID\tOrdStatus\no2\tRECENT\n");

            // Pre-1970 negative-millis DATE bind returns all 2026 rows on both monotonic and direct comparisons
            bindVariableService.setDate("d", DateFormatUtils.parseUTCDate("1969-12-31T00:00:00.000Z"));
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE date_trunc('day', TransactTime) >= :d")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("BTCSOrderID\tOrdStatus\no1\tOLD\no2\tRECENT\n");
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE TransactTime >= :d")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("BTCSOrderID\tOrdStatus\no1\tOLD\no2\tRECENT\n");

            // Monotonic function with TIMESTAMP runtime-constant bound still pushes down
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE date_trunc('day', TransactTime) >= date_trunc('day', now())")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("BTCSOrderID\tOrdStatus\no2\tRECENT\n");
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

            // Dynamic monotonic BETWEEN (both-dynamic, semi-dynamic, and reversed bounds)
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE dateadd('h', 1, TransactTime) BETWEEN now() AND dateadd('h', 1, now())")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("""
                            BTCSOrderID\tOrdStatus
                            o2\tRECENT
                            """);

            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE dateadd('h', 1, TransactTime) BETWEEN '2026-01-05T15:00:00.000000Z' AND dateadd('h', 1, now())")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("""
                            BTCSOrderID\tOrdStatus
                            o2\tRECENT
                            """);

            assertQuery("SELECT BTCSOrderID, OrdStatus FROM mv WHERE dateadd('h', 1, TransactTime) BETWEEN dateadd('h', 1, now()) AND '2026-01-05T15:00:00.000000Z'")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("""
                            BTCSOrderID\tOrdStatus
                            o2\tRECENT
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
    public void testNonLowerBoundConjunctsSkippedAndNotCarriedIntoPushdown() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor("2026-01-05T15:00:00.000000Z"));
            final String tsType = timestampType.getTypeName();
            final String tsSuffix = timestampType == TestTimestampType.NANO ? ".000000000Z" : ".000000Z";
            final String identityUnit = timestampType == TestTimestampType.NANO ? "nanosecond" : "microsecond";
            final String sameTypeNow = timestampType == TestTimestampType.NANO ? "now_ns()" : "now()";
            final String crossTypeNow = timestampType == TestTimestampType.NANO ? "now()" : "now_ns()";
            execute("CREATE TABLE t (ts " + tsType + ", other_ts " + tsType
                    + ", k VARCHAR, v INT, flag BOOLEAN) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM t) EXPIRE ROWS KEEP LATEST PARTITION BY k");
            execute("""
                    INSERT INTO t VALUES
                    ('2026-01-01T10:00:00.000000Z', '2026-01-05T10:00:00.000000Z', 'k1', 1, true),
                    ('2026-01-02T10:00:00.000000Z', '2026-01-01T10:00:00.000000Z', 'k2', 2, false),
                    ('2026-01-05T14:30:00.000000Z', '2026-01-05T14:30:00.000000Z', 'k3', 3, true)
                    """);
            drainWalAndMatViewQueues();

            // 1. AccessPathPlanning skips large NOT IN lists alone and across a non-pushable column projection,
            //    and drops NOT IN before outerLatestByLowerBound so the scan interval starts at :lo itself
            //    instead of bumping past the excluded point.
            final StringBuilder notInList = new StringBuilder();
            notInList.append("'2026-01-02T10:00:00.000000Z'");
            for (int i = 1; i < 200; i++) {
                notInList.append(", '2025-01-01T00:00:00.").append(String.format("%06d", i)).append("Z'");
            }
            assertQuery("SELECT k FROM mv WHERE ts NOT IN (" + notInList + ")")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk1\nk3\n");
            assertQuery("SELECT k FROM (SELECT ts::" + tsType + " AS t_cast, ts AS t_alias, k FROM t LATEST ON ts PARTITION BY k) "
                    + "WHERE t_alias NOT IN (" + notInList + ") AND t_cast < '2026-01-06' AND systimestamp() >= 0")
                    .withPlanContaining("Frame backward scan on: t")
                    .returns("k\nk1\nk3\n");

            bindVariableService.clear();
            bindVariableService.setTimestamp("lo", MicrosTimestampDriver.floor("2026-01-02T10:00:00.000000Z"));
            final String expectedLoInterval = "intervals: [(\"2026-01-02T10:00:00" + tsSuffix + "\",\"MAX\")]";

            assertQuery("SELECT k FROM mv WHERE ts >= :lo AND ts NOT IN (" + notInList + ")")
                    .withPlanContaining("Interval backward scan on: mv", expectedLoInterval)
                    .returns("k\nk3\n");

            // 2. AccessPathPlanning omits dynamic upper bounds (<, <=, reversed >, >=), !=, <>, NOT BETWEEN,
            //    and same-type negated runtime comparisons from outerLatestByLowerBound when combined with ts >= :lo.
            bindVariableService.clear();
            bindVariableService.setTimestamp("lo", MicrosTimestampDriver.floor("2026-01-02T10:00:00.000000Z"));
            bindVariableService.setTimestamp("hi", MicrosTimestampDriver.floor("2026-01-01T10:00:00.000000Z"));
            assertQuery("SELECT k FROM mv WHERE ts >= :lo AND ts < :hi")
                    .withPlanContaining("Interval backward scan on: mv", expectedLoInterval)
                    .returns("k\n");
            assertQuery("SELECT k FROM mv WHERE ts >= :lo AND ts <= :hi")
                    .withPlanContaining("Interval backward scan on: mv", expectedLoInterval)
                    .returns("k\n");
            assertQuery("SELECT k FROM mv WHERE ts >= :lo AND :hi > ts")
                    .withPlanContaining("Interval backward scan on: mv", expectedLoInterval)
                    .returns("k\n");
            assertQuery("SELECT k FROM mv WHERE ts >= :lo AND :hi >= ts")
                    .withPlanContaining("Interval backward scan on: mv", expectedLoInterval)
                    .returns("k\n");
            assertQuery("SELECT k FROM mv WHERE ts >= :lo AND ts != :lo")
                    .withPlanContaining("Interval backward scan on: mv", expectedLoInterval)
                    .returns("k\nk3\n");
            assertQuery("SELECT k FROM mv WHERE ts >= :lo AND ts <> :lo")
                    .withPlanContaining("Interval backward scan on: mv", expectedLoInterval)
                    .returns("k\nk3\n");
            bindVariableService.setTimestamp("hi", MicrosTimestampDriver.floor("2026-01-04T00:00:00.000000Z"));
            assertQuery("SELECT k FROM mv WHERE ts >= :lo AND ts NOT BETWEEN :lo AND :hi")
                    .withPlanContaining("Interval backward scan on: mv", expectedLoInterval)
                    .returns("k\nk3\n");
            assertQuery("SELECT k FROM mv WHERE ts >= :lo AND NOT (ts < now())")
                    .withPlanContaining("Interval backward scan on: mv", expectedLoInterval)
                    .returns("k\n");
            assertQuery("SELECT k FROM mv WHERE ts >= :lo AND NOT (date_trunc('" + identityUnit + "', ts) < " + sameTypeNow + ")")
                    .withPlanContaining("Interval backward scan on: mv", expectedLoInterval)
                    .returns("k\n");

            // 3. Reversed operand order: AccessPathPlanning pushes down static and dynamic lower bounds
            //    and keeps static and dynamic upper bounds on a full scan.
            bindVariableService.clear();
            bindVariableService.setTimestamp("lo", MicrosTimestampDriver.floor("2026-01-02T10:00:00.000000Z"));
            assertQuery("SELECT k FROM mv WHERE '2026-01-02T10:00:00.000000Z' <= ts")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("k\nk2\nk3\n");
            assertQuery("SELECT k FROM mv WHERE '2026-01-02T10:00:00.000000Z' < ts")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("k\nk3\n");
            assertQuery("SELECT k FROM mv WHERE '2026-01-02T10:00:00.000000Z' = ts")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("k\nk2\n");
            assertQuery("SELECT k FROM mv WHERE :lo <= ts")
                    .withPlanContaining("Interval backward scan on: mv", expectedLoInterval)
                    .returns("k\nk2\nk3\n");
            assertQuery("SELECT k FROM mv WHERE dateadd('h', -1, now()) <= ts")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("k\nk3\n");
            assertQuery("SELECT k FROM mv WHERE '2026-01-05' > ts")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk1\nk2\n");
            assertQuery("SELECT k FROM mv WHERE '2026-01-05' >= ts")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk1\nk2\n");
            assertQuery("SELECT k FROM mv WHERE now() > ts")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk1\nk2\nk3\n");
            assertQuery("SELECT k FROM mv WHERE now() >= ts")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk1\nk2\nk3\n");

            // 4. NOT over ordering and non-ordering predicates: static lower complements push down, static upper
            //    complements stay full scan alone (and fold contradictions with a lower bound), direct and same-type
            //    identity dynamic NOT (<) stay full scan, cross-type identity and monotonic dynamic NOT (<) push down,
            //    and non-ordering NOT predicates stay full scan.
            assertQuery("SELECT k FROM mv WHERE NOT (ts < '2026-01-05')")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("k\nk3\n");
            assertQuery("SELECT k FROM mv WHERE NOT (ts <= '2026-01-02T10:00:00.000000Z')")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("k\nk3\n");
            assertQuery("SELECT k FROM mv WHERE NOT ('2026-01-05' > ts)")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("k\nk3\n");
            assertQuery("SELECT k FROM mv WHERE NOT ('2026-01-02T10:00:00.000000Z' >= ts)")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("k\nk3\n");
            assertQuery("SELECT k FROM mv WHERE NOT (ts > '2026-01-03')")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk1\nk2\n");
            assertQuery("SELECT k FROM mv WHERE NOT (ts >= '2026-01-03')")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk1\nk2\n");
            assertQuery("SELECT k FROM mv WHERE NOT ('2026-01-03' < ts)")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk1\nk2\n");
            assertQuery("SELECT k FROM mv WHERE ts >= '2026-01-05' AND NOT (ts >= '2026-01-02')")
                    .withPlanContaining("Empty table")
                    .returns("k\n");
            assertQuery("SELECT k FROM mv WHERE NOT (ts < now())")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\n");
            assertQuery("SELECT k FROM mv WHERE NOT (ts > now())")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk1\nk2\nk3\n");
            assertQuery("SELECT k FROM mv WHERE NOT (date_trunc('" + identityUnit + "', ts) < " + sameTypeNow + ")")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\n");
            assertQuery("SELECT k FROM mv WHERE NOT (date_trunc('" + identityUnit + "', ts) < " + crossTypeNow + ")")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("k\n");
            if (timestampType == TestTimestampType.MICRO) {
                bindVariableService.clear();
                bindVariableService.setLong("lo_long", MicrosTimestampDriver.floor("2026-01-05T00:00:00.000000Z"));
                assertQuery("SELECT k FROM mv WHERE NOT (date_trunc('microsecond', ts) < :lo_long)")
                        .withPlanContaining("Interval backward scan on: mv")
                        .returns("k\nk3\n");
            }
            bindVariableService.clear();
            assertQuery("SELECT k FROM mv WHERE NOT (dateadd('h', 1, ts) < now())")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("k\nk3\n");
            assertQuery("SELECT k FROM mv WHERE NOT (now() > dateadd('h', 1, ts))")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("k\nk3\n");
            assertQuery("SELECT k FROM mv WHERE NOT (dateadd('h', 1, ts) > now())")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk1\nk2\n");
            // SqlUtil.optimiseBooleanNot rewrites NOT (ts = ...) to ts != ... before binding.
            assertQuery("SELECT k FROM mv WHERE NOT (ts = '2026-01-02T10:00:00.000000Z')")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk1\nk3\n");
            assertQuery("SELECT ts, k FROM mv WHERE NOT (k LIKE 'k2%')")
                    .timestamp("ts")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("ts\tk\n"
                            + "2026-01-01T10:00:00" + tsSuffix + "\tk1\n"
                            + "2026-01-05T14:30:00" + tsSuffix + "\tk3\n");
            assertQuery("SELECT ts, k FROM mv WHERE NOT flag")
                    .timestamp("ts")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("ts\tk\n2026-01-02T10:00:00" + tsSuffix + "\tk2\n");

            // 5. Monotonic and projected-offset edge cases: negative-shift static upper bound stays full scan,
            //    monotonic functions over non-designated columns/runtime calls/binds stay full scan, order-identity
            //    date_trunc and zero-stride dateadd push down, reversed monotonic pushes down, two-sided comparison
            //    stays full scan, and projected timestamp-offset OR unions and self-inequalities retain pushdown.
            assertQuery("SELECT k FROM mv WHERE dateadd('h', -1, ts) < '2026-01-05'")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk1\nk2\n");
            assertQuery("SELECT ts, k FROM mv WHERE dateadd('h', 1, other_ts) >= '2026-01-05'")
                    .timestamp("ts")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("ts\tk\n"
                            + "2026-01-01T10:00:00" + tsSuffix + "\tk1\n"
                            + "2026-01-05T14:30:00" + tsSuffix + "\tk3\n");
            assertQuery("SELECT ts, k FROM mv WHERE dateadd('h', 1, now()) >= '2026-01-05'")
                    .expectSize()
                    .timestamp("ts")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("ts\tk\n"
                            + "2026-01-01T10:00:00" + tsSuffix + "\tk1\n"
                            + "2026-01-02T10:00:00" + tsSuffix + "\tk2\n"
                            + "2026-01-05T14:30:00" + tsSuffix + "\tk3\n");
            bindVariableService.clear();
            bindVariableService.setTimestamp("lo", MicrosTimestampDriver.floor("2026-01-05T00:00:00.000000Z"));
            assertQuery("SELECT ts, k FROM mv WHERE dateadd('h', 1, :lo) >= other_ts")
                    .timestamp("ts")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("ts\tk\n2026-01-02T10:00:00" + tsSuffix + "\tk2\n");
            assertQuery("SELECT k FROM mv WHERE date_trunc('" + identityUnit + "', ts) >= '2026-01-05'")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("k\nk3\n");
            assertQuery("SELECT k FROM mv WHERE dateadd('h', 0, ts) >= '2026-01-05'")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("k\nk3\n");
            assertQuery("SELECT k FROM mv WHERE now() <= dateadd('h', 1, ts)")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("k\nk3\n");
            assertQuery("SELECT k FROM mv WHERE now() > dateadd('h', 1, ts)")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk1\nk2\n");
            assertQuery("SELECT k FROM mv WHERE dateadd('h', 1, ts) >= ts")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk1\nk2\nk3\n");
            assertQuery("SELECT k FROM (SELECT dateadd('h', 1, ts) AS shifted, k FROM mv) "
                    + "WHERE shifted = '2026-01-02T11:00:00.000000Z' OR shifted = '2026-01-05T15:30:00.000000Z'")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("k\nk2\nk3\n");
            assertQuery("SELECT k FROM (SELECT dateadd('h', 1, ts) AS shifted, k FROM mv) "
                    + "WHERE shifted IN ('2026-01-02T11:00:00.000000Z') OR shifted = '2026-01-05T15:30:00.000000Z'")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("k\nk2\nk3\n");
            assertQuery("SELECT k FROM (SELECT dateadd('h', 1, ts) AS shifted, k FROM mv) WHERE shifted != shifted")
                    .withPlanContaining("Empty table")
                    .returns("k\n");
            assertQuery("SELECT k FROM (SELECT dateadd('M', 2147483647, ts) AS shifted, k FROM mv) WHERE shifted != shifted")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\n");
            assertQuery("SELECT k FROM (SELECT dateadd('h', 1, ts) AS shifted, k FROM mv) WHERE shifted < shifted")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\n");
            assertQuery("SELECT k FROM (SELECT dateadd('h', 1, ts) AS shifted, t_alias, k FROM (SELECT ts, ts AS t_alias, k FROM mv)) WHERE t_alias < shifted")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk1\nk2\nk3\n");
            assertQuery("SELECT k FROM (SELECT dateadd('h', 1, ts) AS shifted, t_alias, k FROM (SELECT ts, ts AS t_alias, k FROM mv)) WHERE shifted < t_alias")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\n");
            assertQuery("SELECT k FROM (SELECT dateadd('h', 1, ts) AS shifted, k FROM mv) WHERE shifted > 1.5")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk1\nk2\nk3\n");
            assertQuery("SELECT k FROM (SELECT dateadd('h', 1, ts) AS shifted, k FROM mv) WHERE 1.5 < shifted")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk1\nk2\nk3\n");
            assertQuery("SELECT k FROM (SELECT dateadd('h', 1, ts) AS shifted, k FROM mv) WHERE shifted >= '2026-01-05' AND shifted < 1.5")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("k\n");
            assertQuery("SELECT k FROM mv WHERE dateadd('h', 1, ts) IN '2026-01-05'")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("k\nk3\n");
            assertQuery("SELECT k FROM (SELECT dateadd('h', 1, ts) AS shifted, k FROM mv) WHERE shifted IN '2026-01-05'")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("k\nk3\n");
            assertQuery("SELECT k FROM mv WHERE date_trunc('" + identityUnit + "', ts) IN '2026-01-05'")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("k\nk3\n");

            // 6. Self-comparisons, boolean constants/columns, casts, OR unions, NULL IN elements, and safety guards.
            assertQuery("SELECT k FROM mv WHERE ts != ts")
                    .withPlanContaining("Empty table")
                    .returns("k\n");
            assertQuery("SELECT k FROM mv WHERE ts <> ts")
                    .withPlanContaining("Empty table")
                    .returns("k\n");
            assertQuery("SELECT k FROM mv WHERE ts <= ts")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk1\nk2\nk3\n");
            assertQuery("SELECT k FROM mv WHERE other_ts < ts")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk2\n");
            assertQuery("SELECT k FROM mv WHERE v < ts")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk1\nk2\nk3\n");
            assertQuery("SELECT ts, k FROM mv WHERE false")
                    .timestamp("ts")
                    .withPlanContaining("Empty table")
                    .returns("ts\tk\n");
            // Folded subquery inside a view keeps ConstantExpression(true) past SqlBinder.bindWhere.
            execute("CREATE VIEW v_true_const AS (SELECT * FROM mv WHERE true OR (SELECT count() FROM t) > 0)");
            drainViewQueue();
            assertQuery("SELECT k FROM v_true_const")
                    // Outer assertMemoryLeak() still checks leaks; inner leak check resets ViewGraph needed for CREATE VIEW.
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk1\nk2\nk3\n");
            // Decorrelation rewrites the correlated LATERAL predicate before AccessPathPlanning, so mv stays a full scan.
            assertQuery("""
                    SELECT o.k, l.mk FROM t o
                    CROSS JOIN LATERAL (
                        SELECT k AS mk FROM mv WHERE ts >= o.ts ORDER BY k LIMIT 1
                    ) l
                    ORDER BY o.k
                    """)
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("""
                            k\tmk
                            k1\tk1
                            k2\tk2
                            k3\tk3
                            """);
            assertQuery("SELECT ts, k FROM mv WHERE flag")
                    .timestamp("ts")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("ts\tk\n"
                            + "2026-01-01T10:00:00" + tsSuffix + "\tk1\n"
                            + "2026-01-05T14:30:00" + tsSuffix + "\tk3\n");
            assertQuery("SELECT k FROM mv WHERE ts::" + tsType + " >= '2026-01-05'")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk3\n");
            assertQuery("SELECT k FROM (SELECT ts::" + tsType + " AS t_cast, k FROM mv) WHERE t_cast >= '2026-01-05'")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk3\n");
            assertQuery("SELECT k FROM mv WHERE ts >= systimestamp()")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\n");
            assertQuery("SELECT k FROM mv WHERE ts >= '2026-01-05' AND ts < 1.5")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("k\n");
            assertQuery("SELECT k FROM mv WHERE ts IN (NULL, '2026-01-05T14:30:00.000000Z')")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk3\n");
            assertQuery("SELECT k FROM mv WHERE ts < '2026-01-02' OR ts >= '2026-01-05'")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk1\nk3\n");
            assertQuery("SELECT k FROM mv WHERE ts NOT IN ('2026-01-02T10:00:00.000000Z') OR ts = '2026-01-05T14:30:00.000000Z'")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk1\nk3\n");
            assertQuery("SELECT k FROM mv WHERE flag OR ts = '2026-01-05T14:30:00.000000Z'")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk1\nk3\n");
            assertQuery("SELECT k FROM mv WHERE ts = '2026-01-05T14:30:00.000000Z' OR flag")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk1\nk3\n");
            assertQuery("SELECT k FROM mv WHERE ts = '2026-01-05T14:30:00.000000Z' OR other_ts = '2026-01-01T10:00:00.000000Z'")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk2\nk3\n");
            assertQuery("SELECT k FROM mv WHERE ts = '2026-01-05T14:30:00.000000Z' OR '2026-01-01T10:00:00.000000Z' = other_ts")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk2\nk3\n");
            assertQuery("SELECT k FROM mv WHERE ts IN ('2026-01-02T10:00:00.000000Z') OR ts = '2026-01-05T14:30:00.000000Z'")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("k\nk2\nk3\n");
            assertQuery("SELECT k FROM mv WHERE other_ts IN ('2026-01-01T10:00:00.000000Z') OR ts = '2026-01-05T14:30:00.000000Z'")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk2\nk3\n");
            assertQuery("SELECT k FROM mv WHERE dateadd('h', 1, ts) IN ('2026-01-02T11:00:00.000000Z') OR ts = '2026-01-05T14:30:00.000000Z'")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk2\nk3\n");
            assertQuery("SELECT k FROM mv WHERE '2026-01-02T10:00:00.000000Z' = ts OR '2026-01-05T14:30:00.000000Z' = ts")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("k\nk2\nk3\n");
            bindVariableService.clear();
            bindVariableService.setChar("c", '1');
            assertQuery("SELECT k FROM mv WHERE v > 100 AND (ts = :c::" + tsType + " OR ts = '2026-01-05T14:30:00.000000Z')")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\n");
            assertQuery("SELECT ts, k FROM mv WHERE v BETWEEN 1 AND 2")
                    .timestamp("ts")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("ts\tk\n"
                            + "2026-01-01T10:00:00" + tsSuffix + "\tk1\n"
                            + "2026-01-02T10:00:00" + tsSuffix + "\tk2\n");
            bindVariableService.clear();
            bindVariableService.setStr("s", "2026-01-05T14:30:00.000000Z");
            assertQuery("SELECT k FROM mv WHERE ts = :s")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("k\nk3\n");

            // 7. Stacked unmerged filters and non-pushable column projections: AccessPathPlanning resolves
            //    timestamp aliases across ProjectPlan and FilterPlan, combines unmerged filters into Empty table,
            //    and skips filters that do not sit over a LatestByPlan.
            assertQuery("SELECT k FROM ("
                    + "SELECT ts::" + tsType + " AS t_cast, ts AS t_alias, k FROM ("
                    + "SELECT * FROM mv WHERE ts >= '2026-01-05' AND systimestamp() >= 0"
                    + ")"
                    + ") WHERE t_alias < '2026-01-02' AND t_cast < '2026-01-06' AND systimestamp() >= 0")
                    .withPlanContaining("Empty table")
                    .returns("k\n");
            assertQuery("""
                    SELECT k FROM (
                        SELECT * FROM mv WHERE ts >= '2026-01-05' AND systimestamp() >= 0
                    ) WHERE ts < '2026-01-02' AND systimestamp() >= 0
                    """)
                    .withPlanContaining("Empty table")
                    .returns("k\n");
            assertQuery("""
                    SELECT k FROM (
                        SELECT * FROM mv WHERE ts < '2026-01-02' AND systimestamp() >= 0
                    ) WHERE ts >= '2026-01-05' AND systimestamp() >= 0
                    """)
                    .withPlanContaining("Empty table")
                    .returns("k\n");
            assertQuery("SELECT k FROM ("
                    + "SELECT ts::" + tsType + " AS t_cast, ts AS t1, ts AS t2, k FROM t LATEST ON ts PARTITION BY k"
                    + ") WHERE t1 < t2 AND t_cast < '2026-01-06' AND systimestamp() >= 0")
                    .withPlanContaining("Empty table")
                    .returns("k\n");
            assertQuery("SELECT k FROM ("
                    + "SELECT ts::" + tsType + " AS t_cast, k FROM (SELECT * FROM t LIMIT 2)"
                    + ") WHERE t_cast >= '2026-01-02'")
                    .returns("k\nk2\n");
            assertQuery("""
                    SELECT k FROM (
                        SELECT * FROM (SELECT v + 1 AS v1, k FROM t) WHERE v1 > 1 AND systimestamp() >= 0
                    ) WHERE v1 < 4 AND systimestamp() >= 0
                    """)
                    .returns("k\nk1\nk2\n");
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

            // SELECT * still skips older partitions and preserves designated timestamp metadata
            final String tsSuffix = timestampType == TestTimestampType.NANO ? ".000000000Z" : ".000000Z";
            assertQuery("SELECT * FROM mv WHERE TransactTime >= dateadd('h', -1, now()) AND OrdStatus = 'FILLED'")
                    .timestamp("TransactTime")
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("TransactTime\tBTCSOrderID\tBTCSInstrumentID\tExDestination\tOrdStatus\tClientID\tAccountId\n"
                            + "2026-01-05T14:15:00" + tsSuffix + "\to1\tBTC-USD\tEX1\tFILLED\tc1\ta1\n");
        });
    }

    @Test
    public void testOutOfRangeMicroBindAndStaticConstOnTimestampNano() throws Exception {
        Assume.assumeTrue(timestampType == TestTimestampType.NANO);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_ns (ts TIMESTAMP_NS, k VARCHAR, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_ns VALUES
                    ('2026-01-01T10:00:00.000000000Z', 'k1', 1),
                    ('2026-01-05T10:00:00.000000000Z', 'k2', 2),
                    ('2026-01-07T10:00:00.000000000Z', 'k3', 3)
                    """);
            execute("CREATE TABLE empty_ns (ts TIMESTAMP_NS, k VARCHAR, v INT) TIMESTAMP(ts) PARTITION BY DAY");

            final long outOfRangeHigh = MicrosTimestampDriver.floor("9999-01-01T00:00:00.000000Z");
            final long outOfRangeLow = MicrosTimestampDriver.floor("1600-01-01T00:00:00.000000Z");
            final long inRange = MicrosTimestampDriver.floor("2026-01-03T00:00:00.000000Z");
            final long outOfRangeDate = DateFormatUtils.parseUTCDate("9999-01-01T00:00:00.000Z");

            // Guarded false conjunct + out-of-range microsecond bind must fall back and short-circuit (and EXPLAIN cleanly)
            bindVariableService.setInt("min_v", 100);
            bindVariableService.setTimestamp("micro_ts", outOfRangeHigh);
            String guardedSql = """
                    SELECT k, v FROM (
                        SELECT * FROM t_ns LATEST ON ts PARTITION BY k
                    ) WHERE v > :min_v AND ts >= :micro_ts
                    """;
            assertQuery(guardedSql)
                    .withPlanContaining("Interval backward scan on: t_ns")
                    .returns("k\tv\n");

            // Empty table with out-of-range microsecond bind
            assertQuery("""
                    SELECT k, v FROM (
                        SELECT * FROM empty_ns LATEST ON ts PARTITION BY k
                    ) WHERE ts >= :micro_ts
                    """)
                    .withPlanContaining("Interval backward scan on: empty_ns")
                    .returns("k\tv\n");

            // Reused compiled factory without baseModel: toggles out-of-range fallback -> non-empty in-range recovery
            try (RecordCursorFactory factory = select(guardedSql)) {
                bindVariableService.setInt("min_v", 100);
                bindVariableService.setTimestamp("micro_ts", outOfRangeLow);
                assertFactory(factory).withContext(sqlExecutionContext).returns("k\tv\n");

                bindVariableService.setInt("min_v", 0);
                bindVariableService.setTimestamp("micro_ts", inRange);
                assertFactory(factory).withContext(sqlExecutionContext).returns("k\tv\nk2\t2\nk3\t3\n");
            }

            // Reused compiled factory with inner baseModel (ts < Jan 6 excludes k3 with v=3):
            // - outOfRangeHigh with min_v=2 returns empty ONLY if fallback applies baseModel (otherwise k3 triggers throw)
            // - outOfRangeHigh with min_v=1 reaches k2 (v=2) and throws ImplicitCastException (proves fallback did NOT return empty)
            // - inRange with min_v=0 recovers and returns k2 (excluding k1 by lower bound and k3 by baseModel)
            String guardedWithInnerSql = """
                    SELECT k, v FROM (
                        SELECT * FROM t_ns WHERE ts < '2026-01-06T00:00:00.000000000Z' LATEST ON ts PARTITION BY k
                    ) WHERE v > :min_v AND ts >= :micro_ts
                    """;
            try (RecordCursorFactory factory = select(guardedWithInnerSql)) {
                bindVariableService.setInt("min_v", 2);
                bindVariableService.setTimestamp("micro_ts", outOfRangeHigh);
                assertFactory(factory).withContext(sqlExecutionContext).returns("k\tv\n");

                bindVariableService.setInt("min_v", 1);
                bindVariableService.setTimestamp("micro_ts", outOfRangeHigh);
                try {
                    assertFactory(factory).withContext(sqlExecutionContext).returns("k\tv\n");
                    Assert.fail("Expected ImplicitCastException");
                } catch (ImplicitCastException expected) {
                    // expected: baseModel fallback still delivered k2 (v=2 > 1) to the outer filter
                }

                bindVariableService.setInt("min_v", 0);
                bindVariableService.setTimestamp("micro_ts", inRange);
                assertFactory(factory).withContext(sqlExecutionContext).returns("k\tv\nk2\t2\n");
            }

            // Verify exact EXPLAIN intervals for guardedWithInnerSql: fallback preserves baseModel, in-range intersects minLo
            bindVariableService.setInt("min_v", 2);
            bindVariableService.setTimestamp("micro_ts", outOfRangeHigh);
            assertQuery(guardedWithInnerSql)
                    .withPlanContaining(
                            "Interval backward scan on: t_ns",
                            "intervals: [(\"MIN\",\"2026-01-05T23:59:59.999999999Z\")]"
                    )
                    .returns("k\tv\n");

            bindVariableService.setInt("min_v", 0);
            bindVariableService.setTimestamp("micro_ts", inRange);
            assertQuery(guardedWithInnerSql)
                    .withPlanContaining(
                            "Interval backward scan on: t_ns",
                            "intervals: [(\"2026-01-03T00:00:00.000000000Z\",\"2026-01-05T23:59:59.999999999Z\")]"
                    )
                    .returns("k\tv\nk2\t2\n");

            // Monotonic function with out-of-range TIMESTAMP_MICRO bind on TIMESTAMP_NS:
            // false guard falls back cleanly; true guard throws; in-range pushes down.
            String monotonicMicroSql = """
                    SELECT k, v FROM (
                        SELECT * FROM t_ns LATEST ON ts PARTITION BY k
                    ) WHERE v > :min_v AND date_trunc('day', ts) >= :micro_ts
                    """;
            bindVariableService.setInt("min_v", 100);
            bindVariableService.setTimestamp("micro_ts", outOfRangeHigh);
            assertQuery(monotonicMicroSql)
                    .withPlanContaining(
                            "Interval backward scan on: t_ns",
                            "intervals: [(\"MIN\",\"MAX\")]"
                    )
                    .returns("k\tv\n");

            bindVariableService.setInt("min_v", 0);
            try {
                assertQuery(monotonicMicroSql).returns("k\tv\n");
                Assert.fail("Expected ImplicitCastException");
            } catch (ImplicitCastException expected) {
                // expected
            }

            bindVariableService.setTimestamp("micro_ts", inRange);
            assertQuery(monotonicMicroSql)
                    .withPlanContaining(
                            "Interval backward scan on: t_ns",
                            "intervals: [(\"2026-01-03T00:00:00.000000000Z\",\"MAX\")]"
                    )
                    .returns("k\tv\nk2\t2\nk3\t3\n");

            // Out-of-range DATE bind on TIMESTAMP_NS: false guard falls back and short-circuits; true guard throws
            bindVariableService.setInt("min_v", 100);
            bindVariableService.setDate("d", outOfRangeDate);
            assertQuery("""
                    SELECT k, v FROM (
                        SELECT * FROM t_ns LATEST ON ts PARTITION BY k
                    ) WHERE v > :min_v AND ts >= :d
                    """)
                    .withPlanContaining("Interval backward scan on: t_ns")
                    .returns("k\tv\n");

            bindVariableService.setInt("min_v", 0);
            try {
                assertQuery("""
                        SELECT k, v FROM (
                            SELECT * FROM t_ns LATEST ON ts PARTITION BY k
                        ) WHERE v > :min_v AND ts >= :d
                        """).returns("k\tv\n");
                Assert.fail("Expected ImplicitCastException");
            } catch (ImplicitCastException expected) {
                // expected
            }

            // True guard still throws ImplicitCastException when outer filter evaluates on a row
            bindVariableService.setTimestamp("micro_ts", outOfRangeHigh);
            try {
                assertQuery("""
                        SELECT k, v FROM (
                            SELECT * FROM t_ns LATEST ON ts PARTITION BY k
                        ) WHERE v > 0 AND ts >= :micro_ts
                        """).returns("k\tv\n");
                Assert.fail("Expected ImplicitCastException");
            } catch (ImplicitCastException expected) {
                // expected
            }

            // Static overflowing cast fails at bind time in the new planner with inconvertible value
            String overflowingCastSql = """
                    SELECT k, v FROM (
                        SELECT * FROM t_ns LATEST ON ts PARTITION BY k
                    ) WHERE v > 100 AND ts >= cast('1600-01-01T00:00:00.000000Z' AS TIMESTAMP)
                    """;
            assertQuery(overflowingCastSql)
                    .fails(overflowingCastSql.indexOf("cast("), "inconvertible value: -11676096000000000 [TIMESTAMP -> TIMESTAMP_NS]");

            // Invalid date literal in outer WHERE: advisory extract skips cleanly, outer filter reports exact error
            String invalidDateSql = """
                    SELECT k, v FROM (
                        SELECT * FROM t_ns LATEST ON ts PARTITION BY k
                    ) WHERE v > 100 AND ts >= 'not-a-date'
                    """;
            assertQuery(invalidDateSql)
                    .fails(invalidDateSql.indexOf("'not-a-date'"), "Invalid date [str='not-a-date']");
        });
    }

    @Test
    public void testOuterDynamicBoundCleanupOnEarlyReturnAndError() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor("2026-01-05T15:00:00.000000Z"));
            execute("CREATE TABLE t (ts " + timestampType.getTypeName()
                    + ", k VARCHAR, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2026-01-01T10:00:00.000000Z', 'k1', 1),
                    ('2026-01-05T14:30:00.000000Z', 'k2', 2)
                    """);

            // trim(:v) allocates native DirectUtf8Sink buffers at compile time while staying whitelisted
            // non-throwing, so every discarded/early-return/error path below leaks native memory if Misc.free() is omitted.
            bindVariableService.setVarchar("v", new Utf8String(" 2026-01-02 "));

            // Positive check: confirms to_timestamp(trim(:v), 'yyyy-MM-dd') actually extracts a dynamic lower bound
            assertQuery("""
                    SELECT k, v FROM (
                        SELECT * FROM t LATEST ON ts PARTITION BY k
                    ) WHERE ts >= to_timestamp(trim(:v), 'yyyy-MM-dd')
                    """)
                    .withPlanContaining("Interval backward scan on: t")
                    .returns("k\tv\nk2\t2\n");

            // Upper-bound-only dynamic predicate: hasLowerBoundConstraint() is false, so outerIntrinsic must free trim(:v)
            assertQuery("""
                    SELECT k, v FROM (
                        SELECT * FROM t LATEST ON ts PARTITION BY k
                    ) WHERE ts < to_timestamp(trim(:v), 'yyyy-MM-dd')
                    """)
                    .withPlanContaining("Frame backward scan on: t")
                    .returns("k\tv\nk1\t1\n");

            // Outer intrinsic FALSE: clears dynamic bound compiled into outerIntrinsic
            assertQuery("""
                    SELECT k, v FROM (
                        SELECT * FROM t LATEST ON ts PARTITION BY k
                    ) WHERE ts > ts AND ts >= to_timestamp(trim(:v), 'yyyy-MM-dd')
                    """)
                    .withPlanContaining("Empty table")
                    .returns("k\tv\n");

            // Inner intrinsic FALSE: frees outerLatestByLowerBoundDynamic
            assertQuery("""
                    SELECT k, v FROM (
                        SELECT * FROM t WHERE ts > ts LATEST ON ts PARTITION BY k
                    ) WHERE ts >= to_timestamp(trim(:v), 'yyyy-MM-dd')
                    """)
                    .withPlanContaining("Empty table")
                    .returns("k\tv\n");

            // Inner constant-false residual filter: frees outerLatestByLowerBoundDynamic
            assertQuery("""
                    SELECT k, v FROM (
                        SELECT * FROM t WHERE 1 = 2 LATEST ON ts PARTITION BY k
                    ) WHERE ts >= to_timestamp(trim(:v), 'yyyy-MM-dd')
                    """)
                    .withPlanContaining("Empty table")
                    .returns("k\tv\n");

            // Inner compile error inside try block: catch frees outerLatestByLowerBoundDynamic
            String invalidInnerSql = """
                    SELECT k, v FROM (
                        SELECT * FROM t WHERE ts >= 'not-a-date' LATEST ON ts PARTITION BY k
                    ) WHERE ts >= to_timestamp(trim(:v), 'yyyy-MM-dd')
                    """;
            assertQuery(invalidInnerSql)
                    .fails(invalidInnerSql.indexOf("'not-a-date'"), "Invalid date [str='not-a-date']");

            // Allocating non-fallible runtime-constant function (alloc_ts) pushes down and frees its 1 KiB buffer cleanly
            assertQuery("""
                    SELECT k, v FROM (
                        SELECT * FROM t LATEST ON ts PARTITION BY k
                    ) WHERE ts >= alloc_ts('2026-01-02T00:00:00.000000Z'::timestamp)
                    """)
                    .withPlanContaining("Interval backward scan on: t")
                    .returns("k\tv\nk2\t2\n");

            // Upper-bound-only and empty paths with alloc_ts also free cleanly with zero native leaks
            assertQuery("""
                    SELECT k, v FROM (
                        SELECT * FROM t LATEST ON ts PARTITION BY k
                    ) WHERE ts < alloc_ts('2026-01-02T00:00:00.000000Z'::timestamp)
                    """)
                    .withPlanContaining("Frame backward scan on: t")
                    .returns("k\tv\nk1\t1\n");

            assertQuery("""
                    SELECT k, v FROM (
                        SELECT * FROM t LATEST ON ts PARTITION BY k
                    ) WHERE ts > ts AND ts >= alloc_ts('2026-01-02T00:00:00.000000Z'::timestamp)
                    """)
                    .withPlanContaining("Empty table")
                    .returns("k\tv\n");
        });
    }

    @Test
    public void testOuterWhereOnJoinedTableTimestampNotPushedIntoLatestOn() throws Exception {
        assertMemoryLeak(() -> {
            final String tsType = timestampType.getTypeName();
            final String tsSuffix = timestampType == TestTimestampType.NANO ? ".000000000Z" : ".000000Z";

            execute("CREATE TABLE t (ts " + tsType + ", sym SYMBOL, k INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2026-01-01T10:00:00.000000Z', 's1', 1),
                    ('2026-01-06T10:00:00.000000Z', 's2', 2),
                    ('2026-01-01T11:00:00.000000Z', 's3', 3)
                    """);

            execute("CREATE TABLE u (ts " + tsType + ", k INT, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO u VALUES
                    ('2026-01-01T12:00:00.000000Z', 2, 20),
                    ('2026-01-05T12:00:00.000000Z', 1, 10),
                    ('2026-01-05T13:00:00.000000Z', 4, 40)
                    """);

            // 1. Subquery with aliased u.ts AS u_ts
            assertQuery("""
                    SELECT sym, u_ts, v FROM (
                        SELECT t.sym, u.ts AS u_ts, u.v
                        FROM t LATEST ON ts PARTITION BY sym
                        JOIN u ON t.k = u.k
                    ) WHERE u_ts >= '2026-01-05T00:00:00.000000Z'
                    """)
                    .noRandomAccess()
                    .withPlanContaining("Frame backward scan on: t")
                    .returns("sym\tu_ts\tv\ns1\t2026-01-05T12:00:00" + tsSuffix + "\t10\n");

            // 2. Unaliased u.ts
            assertQuery("""
                    SELECT sym, ts, v FROM (
                        SELECT t.sym, u.ts, u.v
                        FROM t LATEST ON ts PARTITION BY sym
                        JOIN u ON t.k = u.k
                    ) WHERE ts >= '2026-01-05T00:00:00.000000Z'
                    """)
                    .noRandomAccess()
                    .withPlanContaining("Frame backward scan on: t")
                    .returns("sym\tts\tv\ns1\t2026-01-05T12:00:00" + tsSuffix + "\t10\n");

            // 3. SELECT * (u.ts becomes ts1)
            assertQuery("""
                    SELECT sym, ts1, v FROM (
                        SELECT *
                        FROM t LATEST ON ts PARTITION BY sym
                        JOIN u ON t.k = u.k
                    ) WHERE ts1 >= '2026-01-05T00:00:00.000000Z'
                    """)
                    .noRandomAccess()
                    .withPlanContaining("Frame backward scan on: t")
                    .returns("sym\tts1\tv\ns1\t2026-01-05T12:00:00" + tsSuffix + "\t10\n");

            // 4. LEFT JOIN
            assertQuery("""
                    SELECT sym, u_ts, v FROM (
                        SELECT t.sym, u.ts AS u_ts, u.v
                        FROM t LATEST ON ts PARTITION BY sym
                        LEFT JOIN u ON t.k = u.k
                    ) WHERE u_ts >= '2026-01-05T00:00:00.000000Z'
                    """)
                    .noRandomAccess()
                    .withPlanContaining("Frame backward scan on: t")
                    .returns("sym\tu_ts\tv\ns1\t2026-01-05T12:00:00" + tsSuffix + "\t10\n");

            // 5a. RIGHT JOIN filtered on u.ts
            assertQuery("""
                    SELECT sym, u_ts, v FROM (
                        SELECT t.sym, u.ts AS u_ts, u.v
                        FROM t LATEST ON ts PARTITION BY sym
                        RIGHT JOIN u ON t.k = u.k
                    ) WHERE u_ts >= '2026-01-05T00:00:00.000000Z'
                    ORDER BY v
                    """)
                    .withPlanContaining("Frame backward scan on: t")
                    .returns("sym\tu_ts\tv\n"
                            + "s1\t2026-01-05T12:00:00" + tsSuffix + "\t10\n"
                            + "\t2026-01-05T13:00:00" + tsSuffix + "\t40\n");

            // 5b. RIGHT JOIN filtered on t.ts IS NULL
            assertQuery("""
                    SELECT v FROM (
                        SELECT t.ts AS t_ts, u.v
                        FROM t LATEST ON ts PARTITION BY sym
                        RIGHT JOIN u ON t.k = u.k
                    ) WHERE t_ts IS NULL
                    ORDER BY v
                    """)
                    .withPlanContaining("Frame backward scan on: t")
                    .returns("v\n40\n");

            // 6. ASOF JOIN
            execute("CREATE TABLE u_asof (ts2 " + tsType + ", k INT, ts " + tsType + ", v INT) TIMESTAMP(ts2) PARTITION BY DAY");
            execute("""
                    INSERT INTO u_asof VALUES
                    ('2026-01-01T09:00:00.000000Z', 1, '2026-01-05T12:00:00.000000Z', 10),
                    ('2026-01-06T09:00:00.000000Z', 2, '2026-01-01T12:00:00.000000Z', 20)
                    """);
            assertQuery("""
                    SELECT sym, u_ts, v FROM (
                        SELECT t.sym, u_asof.ts AS u_ts, u_asof.v
                        FROM t LATEST ON ts PARTITION BY sym
                        ASOF JOIN u_asof ON (k)
                    ) WHERE u_ts >= '2026-01-05T00:00:00.000000Z'
                    """)
                    .noRandomAccess()
                    .withPlanContaining("Frame backward scan on: t")
                    .returns("sym\tu_ts\tv\ns1\t2026-01-05T12:00:00" + tsSuffix + "\t10\n");

            // 7. Trailing LATEST ON after JOIN
            assertQuery("""
                    SELECT sym, u_ts, v FROM (
                        SELECT t.sym, u.ts AS u_ts, u.v
                        FROM t JOIN u ON t.k = u.k
                        LATEST ON ts PARTITION BY sym
                    ) WHERE u_ts >= '2026-01-05T00:00:00.000000Z'
                    """)
                    .noRandomAccess()
                    .withPlanContaining("Frame backward scan on: t")
                    .returns("sym\tu_ts\tv\ns1\t2026-01-05T12:00:00" + tsSuffix + "\t10\n");

            // 8. Deprecated LATEST BY syntax with JOIN
            assertQuery("""
                    SELECT sym, u_ts, v FROM (
                        SELECT t.sym, u.ts AS u_ts, u.v
                        FROM t LATEST BY sym
                        JOIN u ON t.k = u.k
                    ) WHERE u_ts >= '2026-01-05T00:00:00.000000Z'
                    """)
                    .noRandomAccess()
                    .withPlanContaining("Frame backward scan on: t")
                    .returns("sym\tu_ts\tv\ns1\t2026-01-05T12:00:00" + tsSuffix + "\t10\n");

            // 9. Joined table ts column is LONG
            execute("CREATE TABLE u_long (ts LONG, k INT, v INT)");
            execute("INSERT INTO u_long VALUES (2_000_000_000_000_000_000L, 1, 10), (100L, 2, 20)");
            assertQuery("""
                    SELECT sym, u_ts, v FROM (
                        SELECT t.sym, u_long.ts AS u_ts, u_long.v
                        FROM t LATEST ON ts PARTITION BY sym
                        JOIN u_long ON t.k = u_long.k
                    ) WHERE u_ts >= 1_900_000_000_000_000_000L
                    """)
                    .noRandomAccess()
                    .withPlanContaining("Frame backward scan on: t")
                    .returns("sym\tu_ts\tv\ns1\t2000000000000000000\t10\n");

            // 10. Joined table ts column is VARCHAR
            execute("CREATE TABLE u_varchar (ts VARCHAR, k INT, v INT)");
            execute("INSERT INTO u_varchar VALUES ('foo', 1, 10), ('bar', 2, 20)");
            assertQuery("""
                    SELECT sym, u_ts, v FROM (
                        SELECT t.sym, u_varchar.ts AS u_ts, u_varchar.v
                        FROM t LATEST ON ts PARTITION BY sym
                        JOIN u_varchar ON t.k = u_varchar.k
                    ) WHERE u_ts = 'foo'
                    """)
                    .noRandomAccess()
                    .withPlanContaining("Frame backward scan on: t")
                    .returns("sym\tu_ts\tv\ns1\tfoo\t10\n");

            // 11. CTE wrapping LATEST ON ... JOIN
            assertQuery("""
                    WITH joined AS (
                        SELECT t.sym, u.ts AS u_ts, u.v
                        FROM t LATEST ON ts PARTITION BY sym
                        JOIN u ON t.k = u.k
                    )
                    SELECT sym, u_ts, v FROM joined WHERE u_ts >= '2026-01-05T00:00:00.000000Z'
                    """)
                    .noRandomAccess()
                    .withPlanContaining("Frame backward scan on: t")
                    .returns("sym\tu_ts\tv\ns1\t2026-01-05T12:00:00" + tsSuffix + "\t10\n");

            // 12. CREATE VIEW wrapping LATEST ON ... JOIN
            execute("""
                    CREATE VIEW v_joined AS (
                        SELECT t.sym, u.ts AS u_ts, u.v
                        FROM t LATEST ON ts PARTITION BY sym
                        JOIN u ON t.k = u.k
                    )
                    """);
            drainViewQueue();
            assertQuery("SELECT sym, u_ts, v FROM v_joined WHERE u_ts >= '2026-01-05T00:00:00.000000Z'")
                    // Outer assertMemoryLeak() still checks leaks; inner leak check resets ViewGraph needed for CREATE VIEW.
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Frame backward scan on: t")
                    .returns("sym\tu_ts\tv\ns1\t2026-01-05T12:00:00" + tsSuffix + "\t10\n");

            // 13. UNION ALL with LATEST ON in branch 1: optimiser pushes outer WHERE into each branch cleanly
            execute("CREATE TABLE t_union (ts " + tsType + ", sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t_union VALUES ('2026-01-01T10:00:00.000000Z', 's1')");
            execute("CREATE TABLE u_union (ts " + tsType + ", sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO u_union VALUES ('2026-01-05T10:00:00.000000Z', 's2')");
            assertQuery("""
                    SELECT ts, sym FROM (
                        SELECT * FROM t_union LATEST ON ts PARTITION BY sym
                        UNION ALL
                        SELECT * FROM u_union
                    ) WHERE ts >= '2026-01-05T00:00:00.000000Z'
                    """)
                    .noRandomAccess()
                    .withPlanContaining("Interval backward scan on: t_union")
                    .returns("ts\tsym\n2026-01-05T10:00:00" + tsSuffix + "\ts2\n");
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
    public void testQualifiedTableTimestampViewsOnViewsAndRightSideKeepLatestStillPush() throws Exception {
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
            drainWalAndMatViewQueues();

            // Qualified single-table timestamp alias (o.TransactTime) still pushes after column-prefix erasure
            assertQuery("""
                    SELECT BTCSOrderID, OrdStatus FROM (
                        SELECT o.TransactTime AS t_alias, o.BTCSOrderID, o.OrdStatus
                        FROM orders o LATEST ON TransactTime PARTITION BY BTCSOrderID
                    ) WHERE t_alias >= dateadd('h', -1, now())
                    """)
                    .withPlanContaining("Interval backward scan on: orders")
                    .returns("""
                            BTCSOrderID\tOrdStatus
                            o1\tNEW
                            o2\tFILLED
                            """);

            // Views-on-views over KEEP LATEST MV still push
            execute("CREATE VIEW v1 AS (SELECT TransactTime AS t1, BTCSOrderID, OrdStatus FROM mv)");
            drainViewQueue();
            execute("CREATE VIEW v2 AS (SELECT t1 AS t2, BTCSOrderID, OrdStatus FROM v1)");
            drainViewQueue();
            assertQuery("SELECT BTCSOrderID, OrdStatus FROM v2 WHERE t2 >= dateadd('h', -1, now())")
                    // Outer assertMemoryLeak() still checks leaks; inner leak check resets ViewGraph needed for CREATE VIEW.
                    .noLeakCheck()
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("""
                            BTCSOrderID\tOrdStatus
                            o1\tNEW
                            o2\tFILLED
                            """);

            // KEEP LATEST MV on the RIGHT side of INNER JOIN still pushes
            assertQuery("""
                    SELECT clients.tier, mv.BTCSOrderID
                    FROM clients
                    JOIN mv ON clients.ClientID = mv.ClientID
                    WHERE mv.TransactTime >= dateadd('h', -1, now())
                    ORDER BY mv.BTCSOrderID
                    """)
                    .withPlanContaining("Interval backward scan on: mv")
                    .returns("""
                            tier\tBTCSOrderID
                            GOLD\to1
                            SILVER\to2
                            """);
        });
    }

    @Test
    public void testRuntimeInnerIntervalWithStaticOuterLowerBound() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor("2026-01-05T15:00:00.000000Z"));
            execute("CREATE TABLE t (ts " + timestampType.getTypeName()
                    + ", k VARCHAR, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2026-01-01T10:00:00.000000Z', 'k0', 1),
                    ('2026-01-01T11:00:00.000000Z', 'k1', 10),
                    ('2026-01-02T10:00:00.000000Z', 'k1', 2),
                    ('2026-01-02T12:00:00.000000Z', 'k2', 3),
                    ('2026-01-03T10:00:00.000000Z', 'k3', 4),
                    ('2026-01-04T10:00:00.000000Z', 'k1', 5),
                    ('2026-01-05T14:30:00.000000Z', 'k4', 6)
                    """);

            final String tsSuffix = timestampType == TestTimestampType.NANO ? ".000000000Z" : ".000000Z";
            final String tsHiSuffix = timestampType == TestTimestampType.NANO ? ".999999999Z" : ".999999Z";
            engine.releaseAllReaders();
            ff = failOpenForPartitions("2026-01-01", "2026-01-05");

            final boolean isSavedParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
            try {
                for (boolean isParanoia : new boolean[]{false, true}) {
                    ParanoiaState.PLAN_PARANOIA_MODE = isParanoia;

                    // 1. Runtime inner upper bound + static outer lower bound:
                    //    exercises outerStaticLo intersection on IntervalScan.RUNTIME.
                    final String runtimeInnerSql = """
                            SELECT k, v FROM (
                                SELECT * FROM t WHERE ts < dateadd('d', -1, now()) LATEST ON ts PARTITION BY k
                            ) WHERE ts >= '2026-01-02T00:00:00.000000Z'
                            """;
                    assertQuery(runtimeInnerSql)
                            .noLeakCheck()
                            .withPlanContaining(
                                    "Interval backward scan on: t",
                                    "intervals: [(\"2026-01-02T00:00:00" + tsSuffix + "\",\"2026-01-04T14:59:59" + tsHiSuffix + "\")]"
                            )
                            .returns("""
                                    k\tv
                                    k2\t3
                                    k3\t4
                                    k1\t5
                                    """);

                    // 2. Runtime inner upper bound + static outer closed range:
                    //    scan keeps the runtime inner upper bound so k1's Jan 4 update still suppresses its Jan 2 row.
                    final String runtimeInnerClosedOuterSql = """
                            SELECT k, v FROM (
                                SELECT * FROM t WHERE ts < dateadd('d', -1, now()) LATEST ON ts PARTITION BY k
                            ) WHERE ts >= '2026-01-02T00:00:00.000000Z' AND ts < '2026-01-03T00:00:00.000000Z'
                            """;
                    assertQuery(runtimeInnerClosedOuterSql)
                            .noLeakCheck()
                            .withPlanContaining(
                                    "Interval backward scan on: t",
                                    "intervals: [(\"2026-01-02T00:00:00" + tsSuffix + "\",\"2026-01-04T14:59:59" + tsHiSuffix + "\")]"
                            )
                            .returns("""
                                    k\tv
                                    k2\t3
                                    """);

                    // 3. Runtime inner upper bound + static outer disjoint OR:
                    //    scan starts at outer minLo (Jan 2 10:00) and still sees k1's Jan 4 gap update.
                    final String runtimeInnerDisjointOuterSql = """
                            SELECT k, v FROM (
                                SELECT * FROM t WHERE ts < dateadd('d', -1, now()) LATEST ON ts PARTITION BY k
                            ) WHERE ts = '2026-01-02T10:00:00.000000Z' OR ts = '2026-01-03T10:00:00.000000Z'
                            """;
                    assertQuery(runtimeInnerDisjointOuterSql)
                            .noLeakCheck()
                            .withPlanContaining(
                                    "Interval backward scan on: t",
                                    "intervals: [(\"2026-01-02T10:00:00" + tsSuffix + "\",\"2026-01-04T14:59:59" + tsHiSuffix + "\")]"
                            )
                            .returns("""
                                    k\tv
                                    k3\t4
                                    """);

                    // 4. Static inner upper bound + static outer lower bound under both paranoia modes.
                    final String staticInnerSql = """
                            SELECT k, v FROM (
                                SELECT * FROM t WHERE ts < '2026-01-05T00:00:00.000000Z' LATEST ON ts PARTITION BY k
                            ) WHERE ts >= '2026-01-02T00:00:00.000000Z'
                            """;
                    assertQuery(staticInnerSql)
                            .noLeakCheck()
                            .withPlanContaining(
                                    "Interval backward scan on: t",
                                    "intervals: [(\"2026-01-02T00:00:00" + tsSuffix + "\",\"2026-01-04T23:59:59" + tsHiSuffix + "\")]"
                            )
                            .returns("""
                                    k\tv
                                    k2\t3
                                    k3\t4
                                    k1\t5
                                    """);

                    // 5. Reused factory with bind-variable inner bound + static outer lower bound.
                    final String bindSql = """
                            SELECT k, v FROM (
                                SELECT * FROM t WHERE ts < :hi LATEST ON ts PARTITION BY k
                            ) WHERE ts >= '2026-01-02T00:00:00.000000Z'
                            """;
                    bindVariableService.setTimestamp("hi", MicrosTimestampDriver.floor("2026-01-04T00:00:00.000000Z"));
                    assertQuery(bindSql)
                            .noLeakCheck()
                            .assertsPlanContaining(
                                    "Interval backward scan on: t",
                                    "intervals: [(\"2026-01-02T00:00:00" + tsSuffix + "\",\"2026-01-03T23:59:59" + tsHiSuffix + "\")]"
                            );
                    try (RecordCursorFactory factory = select(bindSql)) {
                        assertFactory(factory).withContext(sqlExecutionContext).returns("""
                                k\tv
                                k1\t2
                                k2\t3
                                k3\t4
                                """);

                        // Inner bound below outerStaticLo -> empty intersection, never opens 2026-01-01.
                        bindVariableService.setTimestamp("hi", MicrosTimestampDriver.floor("2026-01-01T12:00:00.000000Z"));
                        assertFactory(factory).withContext(sqlExecutionContext).returns("k\tv\n");

                        // NULL inner bound -> empty intersection.
                        bindVariableService.setTimestamp("hi", Long.MIN_VALUE);
                        assertFactory(factory).withContext(sqlExecutionContext).returns("k\tv\n");

                        // Wider inner bound sees Jan 4 update for k1 while still skipping 2026-01-01 and 2026-01-05.
                        bindVariableService.setTimestamp("hi", MicrosTimestampDriver.floor("2026-01-05T00:00:00.000000Z"));
                        assertFactory(factory).withContext(sqlExecutionContext).returns("""
                                k\tv
                                k2\t3
                                k3\t4
                                k1\t5
                                """);
                    }
                }
            } finally {
                ParanoiaState.PLAN_PARANOIA_MODE = isSavedParanoia;
            }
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
                    ('2026-01-01T11:00:00.000000Z', 'o_old', 'BTC-USD', 'EX1', 'OLD', 'c1', 'a1'),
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

            // Multi-use CTE: QuestDB re-parses each reference independently, so branch 1 pushes down while
            // branch 2 stays on full backward scan and still returns pre-2026-01-05 rows (o_old).
            assertQuery("""
                    WITH all_latest AS (SELECT * FROM mv)
                    SELECT BTCSOrderID FROM all_latest WHERE TransactTime >= dateadd('h', -1, now())
                    UNION ALL
                    SELECT BTCSOrderID FROM all_latest WHERE TransactTime < '2026-01-05'
                    """)
                    .noRandomAccess()
                    .withPlanContaining("Interval backward scan on: mv", "Frame backward scan on: mv")
                    .returns("""
                            BTCSOrderID
                            o1
                            o2
                            o_old
                            """);

            // Correlated non-equi LATERAL join over a KEEP LATEST subquery: the new planner decorrelates and pushes
            // both outer and inner WHERE lower bounds into Interval backward scan on mv.
            assertQuery("""
                    SELECT s.BTCSOrderID, l.c
                    FROM (SELECT * FROM mv) s
                    CROSS JOIN LATERAL (
                        SELECT count() c FROM clients WHERE clients.ClientID != s.ClientID
                    ) l
                    WHERE s.TransactTime >= dateadd('h', -1, now())
                    ORDER BY s.BTCSOrderID
                    """)
                    .withPlanContaining("Cross Join", "Interval backward scan on: mv")
                    .returns("""
                            BTCSOrderID\tc
                            o1\t1
                            o2\t1
                            """);

            assertQuery("""
                    SELECT s.BTCSOrderID, l.c
                    FROM (SELECT * FROM mv WHERE TransactTime >= dateadd('h', -1, now())) s
                    CROSS JOIN LATERAL (
                        SELECT count() c FROM clients WHERE clients.ClientID != s.ClientID
                    ) l
                    ORDER BY s.BTCSOrderID
                    """)
                    .withPlanContaining("Cross Join", "Interval backward scan on: mv")
                    .returns("""
                            BTCSOrderID\tc
                            o1\t1
                            o2\t1
                            """);
        });
    }

    @Test
    public void testStringRuntimeBoundPreservesImplicitCastAndErrors() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosTimestampDriver.floor("2026-01-05T15:00:00.000000Z"));
            execute("CREATE TABLE orders ("
                    + "TransactTime " + timestampType.getTypeName() + ", "
                    + "BTCSOrderID VARCHAR, "
                    + "v INT"
                    + ") TIMESTAMP(TransactTime) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM orders) EXPIRE ROWS KEEP LATEST PARTITION BY BTCSOrderID");
            execute("""
                    INSERT INTO orders VALUES
                    ('2026-01-01T10:00:00.000000Z', 'o1', 1),
                    ('2026-01-05T14:30:00.000000Z', 'o2', 200)
                    """);
            drainWalAndMatViewQueues();

            // Valid ISO STRING bind: stays on Frame backward scan and returns matching rows
            bindVariableService.clear();
            bindVariableService.setStr("s", "2026-01-05");
            assertQuery("SELECT BTCSOrderID, v FROM mv WHERE TransactTime >= :s")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("BTCSOrderID\tv\no2\t200\n");
            assertQuery("SELECT BTCSOrderID, v FROM mv WHERE TransactTime > :s")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("BTCSOrderID\tv\no2\t200\n");
            assertQuery("SELECT BTCSOrderID, v FROM mv WHERE TransactTime BETWEEN :s AND now()")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("BTCSOrderID\tv\no2\t200\n");

            // Valid PG-date format accepted by ComparedInstant.ofText()
            bindVariableService.setStr("s", "2026-01-05 UTC");
            assertQuery("SELECT BTCSOrderID, v FROM mv WHERE TransactTime >= :s")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("BTCSOrderID\tv\no2\t200\n");
            assertQuery("SELECT BTCSOrderID, v FROM mv WHERE TransactTime >= lower(:s)")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("BTCSOrderID\tv\no2\t200\n");

            // NULL STRING bind yields 0 rows without error
            bindVariableService.setStr("s", null);
            assertQuery("SELECT BTCSOrderID, v FROM mv WHERE TransactTime >= :s")
                    .returns("BTCSOrderID\tv\n");

            // Invalid and empty STRING binds throw ImplicitCastException (matching base and VARCHAR)
            for (String invalid : new String[]{"not-a-date", ""}) {
                bindVariableService.setStr("s", invalid);
                for (String sql : new String[]{
                        "SELECT BTCSOrderID, v FROM mv WHERE TransactTime >= :s",
                        "SELECT BTCSOrderID, v FROM mv WHERE TransactTime > :s",
                        "SELECT BTCSOrderID, v FROM mv WHERE TransactTime BETWEEN :s AND now()",
                        "SELECT BTCSOrderID, v FROM mv WHERE TransactTime >= lower(:s)"
                }) {
                    try (RecordCursorFactory factory = select(sql)) {
                        try {
                            assertFactory(factory).withContext(sqlExecutionContext).returns("");
                            Assert.fail("Expected ImplicitCastException for " + sql + " with :s=" + invalid);
                        } catch (ImplicitCastException expected) {
                            Assert.assertTrue(expected.getMessage().contains("inconvertible value"));
                        }
                    }
                }
            }

            // Runtime-constant STRING bound throws in TemporalTextFunctionFactory.init() on the new planner,
            // matching plain-table behavior regardless of the preceding v > ... conjunct.
            bindVariableService.setStr("s", "not-a-date");
            try (RecordCursorFactory factory = select("SELECT BTCSOrderID, v FROM mv WHERE v > 100 AND TransactTime >= :s")) {
                try {
                    assertFactory(factory).withContext(sqlExecutionContext).returns("");
                    Assert.fail("Expected ImplicitCastException for invalid runtime string bind");
                } catch (ImplicitCastException expected) {
                    Assert.assertTrue(expected.getMessage().contains("inconvertible value"));
                }
            }
        });
    }

    @Test
    public void testUntypedBindSubquerySlotsAndSharedLateralDag() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t ("
                    + "ts " + timestampType.getTypeName() + ", "
                    + "k SYMBOL, "
                    + "s STRING"
                    + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM t) EXPIRE ROWS KEEP LATEST PARTITION BY k");
            execute("""
                    INSERT INTO t VALUES
                    ('2026-01-01T10:00:00.000000Z', 'k1', '2026-01-01-alpha'),
                    ('2026-01-05T14:30:00.000000Z', 'k2', '2026-01-05-beta')
                    """);
            drainWalAndMatViewQueues();

            execute("CREATE TABLE u ("
                    + "ts " + timestampType.getTypeName() + ", "
                    + "k SYMBOL, "
                    + "s STRING, "
                    + "v INT"
                    + ") TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO u VALUES
                    ('2026-01-01T10:00:00.000000Z', 'k1', '2026-01-01-alpha', 1),
                    ('2026-01-05T14:30:00.000000Z', 'k2', '2026-01-05-beta', 2)
                    """);

            // 1. Subquery outerJoinExpressionClause (LEFT JOIN ON ... AND starts_with(u1.s, $1))
            bindVariableService.clear();
            try (RecordCursorFactory factory = select("""
                    SELECT k, s FROM mv
                    WHERE k IN (SELECT u2.k FROM u u1 LEFT JOIN u u2 ON u1.k = u2.k AND starts_with(u1.s, $1))
                      AND ts >= $1
                    """)) {
                Assert.assertEquals(ColumnType.STRING, bindVariableService.getFunction(0).getType());
                bindVariableService.setStr(0, "2026-01-05");
                assertFactory(factory)
                        .withContext(sqlExecutionContext)
                        .returns("k\ts\nk2\t2026-01-05-beta\n");
            }

            // 2. Subquery joinModel constWhereClause (INNER JOIN ON ... AND $1 ~ ... RIGHT JOIN ...)
            bindVariableService.clear();
            try (RecordCursorFactory factory = select("""
                    SELECT k, s FROM mv
                    WHERE k IN (
                          SELECT u2.k FROM u u1
                          INNER JOIN u u2 ON u1.k = u2.k AND $1 ~ '^2026-01-05$'
                          RIGHT JOIN u u3 ON u2.k = u3.k
                      )
                      AND ts >= $1
                    """)) {
                Assert.assertEquals(ColumnType.STRING, bindVariableService.getFunction(0).getType());
                bindVariableService.setStr(0, "2026-01-05");
                assertFactory(factory)
                        .withContext(sqlExecutionContext)
                        .returns("k\ts\nk2\t2026-01-05-beta\n");
            }

            // 3. Subquery WindowExpression (PARTITION BY)
            bindVariableService.clear();
            try (RecordCursorFactory factory = select("""
                    SELECT k, s FROM mv
                    WHERE k IN (
                          SELECT k FROM (
                              SELECT k, row_number() OVER (PARTITION BY starts_with(s, $1) ORDER BY ts DESC) rn FROM u
                          ) WHERE rn = 1
                      )
                      AND ts >= $1
                    """)) {
                Assert.assertEquals(ColumnType.STRING, bindVariableService.getFunction(0).getType());
                bindVariableService.setStr(0, "2026-01-05");
                assertFactory(factory)
                        .withContext(sqlExecutionContext)
                        .returns("k\ts\nk2\t2026-01-05-beta\n");
            }

            // 4. Subquery UNNEST expression
            bindVariableService.clear();
            try (RecordCursorFactory factory = select("""
                    SELECT k, s FROM mv
                    WHERE k IN (
                          SELECT CASE WHEN value = 2.0 THEN 'k2' ELSE 'k1' END
                          FROM UNNEST(
                              CASE WHEN starts_with('2026-01-05-beta', $1) THEN ARRAY[2.0] ELSE ARRAY[1.0] END
                          )
                      )
                      AND ts >= $1
                    """)) {
                Assert.assertEquals(ColumnType.STRING, bindVariableService.getFunction(0).getType());
                bindVariableService.setStr(0, "2026-01-05");
                assertFactory(factory)
                        .withContext(sqlExecutionContext)
                        .returns("k\ts\nk2\t2026-01-05-beta\n");
            }

            // 5. Subquery SAMPLE BY ... FILL(LINEAR) ALIGN TO CALENDAR TIME ZONE $1 / WITH OFFSET $1
            bindVariableService.clear();
            try (RecordCursorFactory ignored = select("""
                    SELECT k, s FROM mv
                    WHERE k IN (
                          SELECT k FROM (
                              SELECT ts, k, sum(v) sv FROM u SAMPLE BY 1d FILL(LINEAR) ALIGN TO CALENDAR TIME ZONE $1
                          )
                      )
                      AND ts >= $1
                    """)) {
                Assert.assertEquals(ColumnType.STRING, bindVariableService.getFunction(0).getType());
            }

            bindVariableService.clear();
            try (RecordCursorFactory ignored = select("""
                    SELECT k, s FROM mv
                    WHERE k IN (
                          SELECT k FROM (
                              SELECT ts, k, sum(v) sv FROM u SAMPLE BY 1d FILL(LINEAR) ALIGN TO CALENDAR WITH OFFSET $1
                          )
                      )
                      AND ts >= $1
                    """)) {
                Assert.assertEquals(ColumnType.STRING, bindVariableService.getFunction(0).getType());
            }

            // 6. Nested GROUP BY + CROSS JOIN LATERAL diamond DAG (depth 20)
            final StringBuilder unsharedDag = new StringBuilder("SELECT k, count() c FROM u GROUP BY k");
            final StringBuilder sharedDag = new StringBuilder("SELECT k, count() c FROM u WHERE starts_with(s, $1) GROUP BY k");
            for (int depth = 0; depth < 20; depth++) {
                final String innerUnshared = unsharedDag.toString();
                unsharedDag.setLength(0);
                unsharedDag.append("SELECT a.k, b.c FROM (").append(innerUnshared)
                        .append(") a CROSS JOIN LATERAL (SELECT count() c FROM u x WHERE x.k = a.k AND x.v >= a.c) b GROUP BY a.k, b.c");

                final String innerShared = sharedDag.toString();
                sharedDag.setLength(0);
                sharedDag.append("SELECT a.k, b.c FROM (").append(innerShared)
                        .append(") a CROSS JOIN LATERAL (SELECT count() c FROM u x WHERE x.k = a.k AND x.v >= a.c) b GROUP BY a.k, b.c");
            }

            // Unshared $1 in outer WHERE with depth-20 LATERAL DAG infers TIMESTAMP
            bindVariableService.clear();
            try (RecordCursorFactory factory = select(
                    "SELECT k, s FROM mv WHERE ts >= $1 AND k IN (SELECT k FROM (" + unsharedDag + "))"
            )) {
                Assert.assertTrue(ColumnType.isTimestamp(bindVariableService.getFunction(0).getType()));
                bindVariableService.setStr(0, "2026-01-05");
                assertFactory(factory)
                        .withContext(sqlExecutionContext)
                        .returns("k\ts\nk2\t2026-01-05-beta\n");
            }

            // Shared $1 at the base of the depth-20 DAG is inferred as STRING
            bindVariableService.clear();
            try (RecordCursorFactory factory = select(
                    "SELECT k, s FROM mv WHERE k IN (SELECT k FROM (" + sharedDag + ")) AND ts >= $1"
            )) {
                Assert.assertEquals(ColumnType.STRING, bindVariableService.getFunction(0).getType());
                bindVariableService.setStr(0, "2026-01-05");
                assertFactory(factory)
                        .withContext(sqlExecutionContext)
                        .returns("k\ts\nk2\t2026-01-05-beta\n");
            }

            // 7. Many distinct untyped binds (> 256) and many subquery models
            final StringBuilder manyBindsSql = new StringBuilder("SELECT k, s FROM mv WHERE ");
            for (int i = 1; i <= 270; i++) {
                if (i > 1) {
                    manyBindsSql.append(" AND ");
                }
                manyBindsSql.append("starts_with(s, $").append(i).append(") AND ts >= $").append(i);
            }
            bindVariableService.clear();
            try (RecordCursorFactory factory = select(manyBindsSql.toString())) {
                Assert.assertEquals(ColumnType.STRING, bindVariableService.getFunction(0).getType());
                Assert.assertEquals(ColumnType.STRING, bindVariableService.getFunction(269).getType());
                for (int i = 0; i < 270; i++) {
                    bindVariableService.setStr(i, "2026-01-05");
                }
                assertFactory(factory)
                        .withContext(sqlExecutionContext)
                        .returns("k\ts\nk2\t2026-01-05-beta\n");
            }

            final StringBuilder manyModelsSql = new StringBuilder("SELECT k, s FROM mv WHERE ts >= $1");
            for (int i = 0; i < 140; i++) {
                manyModelsSql.append(" AND k IN (SELECT k FROM u)");
            }
            bindVariableService.clear();
            try (RecordCursorFactory factory = select(manyModelsSql.toString())) {
                Assert.assertTrue(ColumnType.isTimestamp(bindVariableService.getFunction(0).getType()));
                bindVariableService.setStr(0, "2026-01-05");
                assertFactory(factory)
                        .withContext(sqlExecutionContext)
                        .returns("k\ts\nk2\t2026-01-05-beta\n");
            }

            // 8. Column-less non-ts conjunct (rnd_double() >= 0.0) and named binds (:lo / :tag) mixed with untyped $1
            bindVariableService.clear();
            try (RecordCursorFactory factory = select(
                    "SELECT * FROM (t LATEST ON ts PARTITION BY k) WHERE ts >= $1 AND rnd_double() >= 0.0"
            )) {
                Assert.assertTrue(ColumnType.isTimestamp(bindVariableService.getFunction(0).getType()));
                bindVariableService.setStr(0, "2026-01-05");
                planSink.of(factory, sqlExecutionContext);
                Assert.assertTrue(planSink.getSink().toString(), planSink.getSink().toString().contains("Interval backward scan on: t"));
                assertFactory(factory)
                        .withContext(sqlExecutionContext)
                        .returns("ts\tk\ts\n2026-01-05T14:30:00.000000" + (timestampType == TestTimestampType.NANO ? "000" : "") + "Z\tk2\t2026-01-05-beta\n");
            }

            bindVariableService.clear();
            bindVariableService.setStr("tag", "2026-01-05-beta");
            try (RecordCursorFactory factory = select("SELECT k, s FROM mv WHERE ts >= $1 AND s = :tag")) {
                Assert.assertTrue(ColumnType.isTimestamp(bindVariableService.getFunction(0).getType()));
                bindVariableService.setStr(0, "2026-01-01");
                planSink.of(factory, sqlExecutionContext);
                Assert.assertTrue(planSink.getSink().toString(), planSink.getSink().toString().contains("Interval backward scan on: mv"));
                assertFactory(factory)
                        .withContext(sqlExecutionContext)
                        .returns("k\ts\nk2\t2026-01-05-beta\n");
            }

            bindVariableService.clear();
            bindVariableService.setTimestamp("lo", MicrosTimestampDriver.floor("2026-01-01"));
            try (RecordCursorFactory factory = select("SELECT k, s FROM mv WHERE ts >= :lo AND NOT starts_with(s, $1) AND ts < $1")) {
                Assert.assertEquals(ColumnType.STRING, bindVariableService.getFunction(0).getType());
                bindVariableService.setStr(0, "2026-01-05");
                planSink.of(factory, sqlExecutionContext);
                Assert.assertTrue(planSink.getSink().toString(), planSink.getSink().toString().contains("Interval backward scan on: mv"));
                assertFactory(factory)
                        .withContext(sqlExecutionContext)
                        .returns("k\ts\nk1\t2026-01-01-alpha\n");
            }
        });
    }

    @Test
    public void testUntypedIndexedBindInferenceAndRollback() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t ("
                    + "ts " + timestampType.getTypeName() + ", "
                    + "k SYMBOL, "
                    + "s STRING"
                    + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM t) EXPIRE ROWS KEEP LATEST PARTITION BY k");
            execute("CREATE TABLE u (k SYMBOL, s STRING)");
            execute("""
                    INSERT INTO t VALUES
                    ('2026-01-01T10:00:00.000000Z', 'k1', '2026-01-01-alpha'),
                    ('2026-01-05T14:30:00.000000Z', 'k2', '2026-01-05-beta')
                    """);
            execute("INSERT INTO u VALUES ('k1', '2026-01-01'), ('k2', '2026-01-05')");
            drainWalAndMatViewQueues();

            // 1. Common PGWire case: untyped $1 used ONLY in outer timestamp lower bound keeps pushdown
            bindVariableService.clear();
            try (RecordCursorFactory factory = select("SELECT k, s FROM mv WHERE ts >= $1")) {
                Assert.assertTrue(ColumnType.isTimestamp(bindVariableService.getFunction(0).getType()));
                bindVariableService.setStr(0, "2026-01-05");
                planSink.of(factory, sqlExecutionContext);
                Assert.assertTrue(planSink.getSink().toString(), planSink.getSink().toString().contains("Interval backward scan on: mv"));
                assertFactory(factory)
                        .withContext(sqlExecutionContext)
                        .returns("k\ts\nk2\t2026-01-05-beta\n");
            }

            // 2. Range query with two independent untyped binds keeps pushdown
            bindVariableService.clear();
            try (RecordCursorFactory factory = select("SELECT k, s FROM mv WHERE ts >= $1 AND ts < $2")) {
                Assert.assertTrue(ColumnType.isTimestamp(bindVariableService.getFunction(0).getType()));
                Assert.assertTrue(ColumnType.isTimestamp(bindVariableService.getFunction(1).getType()));
                bindVariableService.setStr(0, "2026-01-05");
                bindVariableService.setStr(1, "2026-01-06");
                planSink.of(factory, sqlExecutionContext);
                Assert.assertTrue(planSink.getSink().toString(), planSink.getSink().toString().contains("Interval backward scan on: mv"));
                assertFactory(factory)
                        .withContext(sqlExecutionContext)
                        .returns("k\ts\nk2\t2026-01-05-beta\n");
            }

            // 3. Shared untyped $1 with starts_with(s, $1) first (left-to-right binding) infers STRING for both >= and <
            for (String op : new String[]{">=", "<"}) {
                bindVariableService.clear();
                try (RecordCursorFactory factory = select("SELECT k, s FROM mv WHERE starts_with(s, $1) AND ts " + op + " $1")) {
                    Assert.assertEquals(ColumnType.STRING, bindVariableService.getFunction(0).getType());
                    bindVariableService.setStr(0, "2026-01-05");
                    String expected = ">=".equals(op) ? "k\ts\nk2\t2026-01-05-beta\n" : "k\ts\n";
                    assertFactory(factory).withContext(sqlExecutionContext).returns(expected);
                }
            }

            // 4. Shared untyped $1 with s = $1 first infers STRING and returns 0 rows without ImplicitCastException
            bindVariableService.clear();
            try (RecordCursorFactory factory = select("SELECT k, s FROM mv WHERE s = $1 AND ts >= $1")) {
                Assert.assertEquals(ColumnType.STRING, bindVariableService.getFunction(0).getType());
                bindVariableService.setStr(0, "2026-01-05");
                assertFactory(factory).withContext(sqlExecutionContext).returns("k\ts\n");
            }

            // 5. Shared untyped $1 in virtual projection ($1 AS tag and starts_with(s, $1)) infers STRING
            for (String op : new String[]{">=", "<"}) {
                bindVariableService.clear();
                try (RecordCursorFactory factory = select(
                        "SELECT ts, k, tag FROM (SELECT ts, k, $1 AS tag FROM t LATEST ON ts PARTITION BY k) WHERE ts " + op + " $1"
                )) {
                    Assert.assertEquals(ColumnType.STRING, bindVariableService.getFunction(0).getType());
                    Assert.assertEquals(ColumnType.STRING, factory.getMetadata().getColumnType(2));
                    bindVariableService.setStr(0, "2026-01-05");
                    final String suffix = timestampType == TestTimestampType.NANO ? "000Z" : "Z";
                    String expected = ">=".equals(op)
                            ? "ts\tk\ttag\n2026-01-05T14:30:00.000000" + suffix + "\tk2\t2026-01-05\n"
                            : "ts\tk\ttag\n2026-01-01T10:00:00.000000" + suffix + "\tk1\t2026-01-05\n";
                    assertFactory(factory).withContext(sqlExecutionContext).returns(expected);
                }

                bindVariableService.clear();
                try (RecordCursorFactory factory = select(
                        "SELECT k, matched FROM (SELECT ts, k, starts_with(s, $1) AS matched FROM t LATEST ON ts PARTITION BY k) WHERE ts " + op + " $1"
                )) {
                    Assert.assertEquals(ColumnType.STRING, bindVariableService.getFunction(0).getType());
                    bindVariableService.setStr(0, "2026-01-05");
                    String expected = ">=".equals(op)
                            ? "k\tmatched\nk2\ttrue\n"
                            : "k\tmatched\nk1\tfalse\n";
                    assertFactory(factory).withContext(sqlExecutionContext).returns(expected);
                }
            }

            // 6. Shared untyped $1 in inner WHERE infers STRING
            bindVariableService.clear();
            try (RecordCursorFactory factory = select(
                    "SELECT k, s FROM (SELECT * FROM t WHERE starts_with(s, $1) LATEST ON ts PARTITION BY k) WHERE ts >= $1"
            )) {
                Assert.assertEquals(ColumnType.STRING, bindVariableService.getFunction(0).getType());
                bindVariableService.setStr(0, "2026-01-05");
                assertFactory(factory).withContext(sqlExecutionContext).returns("k\ts\nk2\t2026-01-05-beta\n");
            }

            // 7. Shared untyped $1 inside a non-timestamp subquery conjunct (including LEFT JOIN post-join WHERE,
            //    UNION, LIMIT, and 3+ arg function) infers STRING/LONG; a subquery without $1 still pushes $1 down
            bindVariableService.clear();
            try (RecordCursorFactory factory = select(
                    "SELECT k, s FROM mv WHERE k IN (SELECT u1.k FROM u u1 LEFT JOIN u u2 ON u1.k = u2.k WHERE replace(u2.s, 'zzz', $1) = $1 UNION SELECT k FROM u WHERE s = $1) AND ts >= $1"
            )) {
                Assert.assertEquals(ColumnType.STRING, bindVariableService.getFunction(0).getType());
                bindVariableService.setStr(0, "2026-01-05");
                assertFactory(factory).withContext(sqlExecutionContext).returns("k\ts\nk2\t2026-01-05-beta\n");
            }

            bindVariableService.clear();
            try (RecordCursorFactory factory = select(
                    "SELECT k, s FROM mv WHERE k IN (SELECT k FROM u LIMIT $1, $2) AND ts >= $1"
            )) {
                Assert.assertEquals(ColumnType.LONG, bindVariableService.getFunction(0).getType());
                Assert.assertEquals(ColumnType.LONG, bindVariableService.getFunction(1).getType());
                bindVariableService.setLong(0, 0);
                bindVariableService.setLong(1, 2);
                assertFactory(factory).withContext(sqlExecutionContext).returns("""
                        k\ts
                        k1\t2026-01-01-alpha
                        k2\t2026-01-05-beta
                        """);
            }

            bindVariableService.clear();
            try (RecordCursorFactory factory = select(
                    "SELECT k, s FROM mv WHERE ts >= $1 AND k IN (SELECT k FROM u WHERE s = '2026-01-05')"
            )) {
                Assert.assertTrue(ColumnType.isTimestamp(bindVariableService.getFunction(0).getType()));
                bindVariableService.setStr(0, "2026-01-05");
                planSink.of(factory, sqlExecutionContext);
                Assert.assertTrue(planSink.getSink().toString(), planSink.getSink().toString().contains("Interval backward scan on: mv"));
                assertFactory(factory)
                        .withContext(sqlExecutionContext)
                        .returns("k\ts\nk2\t2026-01-05-beta\n");
            }

            // 8. Untyped $1 bound as INT first in another timestamp conjunct infers INT
            bindVariableService.clear();
            try (RecordCursorFactory factory = select(
                    "SELECT k FROM mv WHERE ts < dateadd('d', $1, '2026-01-10'::timestamp) AND ts >= $1"
            )) {
                Assert.assertEquals(ColumnType.INT, bindVariableService.getFunction(0).getType());
                bindVariableService.setInt(0, 1);
                assertFactory(factory).withContext(sqlExecutionContext).returns("k\nk1\nk2\n");
            }

            // 9. Static lower bound still pushes down when another conjunct's untyped $1 is STRING
            bindVariableService.clear();
            try (RecordCursorFactory factory = select(
                    "SELECT k, s FROM mv WHERE ts >= '2026-01-05' AND starts_with(s, $1) AND ts < $1"
            )) {
                Assert.assertEquals(ColumnType.STRING, bindVariableService.getFunction(0).getType());
                bindVariableService.setStr(0, "2026-01-06");
                planSink.of(factory, sqlExecutionContext);
                Assert.assertTrue(planSink.getSink().toString(), planSink.getSink().toString().contains("Interval backward scan on: mv"));
                assertFactory(factory)
                        .withContext(sqlExecutionContext)
                        .returns("k\ts\n");
            }

            // 10. Malformed bind indices ($0 and int-overflow $999999999999999999) still produce clean SqlException
            bindVariableService.clear();
            assertQuery("SELECT k FROM mv WHERE ts >= $0")
                    .fails("SELECT k FROM mv WHERE ts >= $0".indexOf("$0"), "invalid bind variable index [value=0]");
            final String overflowBindSql = "SELECT k FROM mv WHERE ts >= $999999999999999999";
            assertQuery(overflowBindSql)
                    .fails(overflowBindSql.indexOf("$999999999999999999"), "invalid bind variable index [value=$999999999999999999]");

            // 11. Valid upper-bound-only query stays Frame backward scan and types $1 as timestamp
            bindVariableService.clear();
            try (RecordCursorFactory factory = select("SELECT k, s FROM mv WHERE ts < $1")) {
                Assert.assertTrue(ColumnType.isTimestamp(bindVariableService.getFunction(0).getType()));
                bindVariableService.setStr(0, "2026-01-05");
                planSink.of(factory, sqlExecutionContext);
                Assert.assertTrue(planSink.getSink().toString(), planSink.getSink().toString().contains("Frame backward scan on: mv"));
                assertFactory(factory)
                        .withContext(sqlExecutionContext)
                        .returns("k\ts\nk1\t2026-01-01-alpha\n");
            }

            // Static empty outer filter combined with untyped $1 produces empty intervals and types $1 as timestamp
            bindVariableService.clear();
            try (RecordCursorFactory factory = select(
                    "SELECT k FROM mv WHERE ts >= '2026-01-05' AND ts < '2026-01-02' AND ts >= $1"
            )) {
                Assert.assertTrue(ColumnType.isTimestamp(bindVariableService.getFunction(0).getType()));
                bindVariableService.setStr(0, "2026-01-03");
                planSink.of(factory, sqlExecutionContext);
                Assert.assertTrue(planSink.getSink().toString(), planSink.getSink().toString().contains("intervals: []"));
                assertFactory(factory)
                        .withContext(sqlExecutionContext)
                        .returns("k\n");
            }

            // Null BindVariableService in execution context fails cleanly with SqlException
            try (SqlExecutionContextImpl noBindCtx = new SqlExecutionContextImpl(engine, 1)
                    .with(AllowAllSecurityContext.INSTANCE, null, null, -1, null)) {
                try (RecordCursorFactory ignored = engine.select("SELECT k FROM mv WHERE ts >= $1", noBindCtx)) {
                    Assert.fail("Expected SqlException when BindVariableService is null");
                } catch (SqlException expected) {
                    Assert.assertTrue(expected.getMessage(), expected.getMessage().contains("bind variable service is not provided"));
                }
            }

            // Mixed $1 (timestamp) + $2 (STRING) keeps pushdown for $1 while typing $2 as STRING
            bindVariableService.clear();
            try (RecordCursorFactory factory = select(
                    "SELECT k, s FROM mv WHERE ts >= $1 AND NOT starts_with(s, $2) AND ts < $2"
            )) {
                Assert.assertTrue(ColumnType.isTimestamp(bindVariableService.getFunction(0).getType()));
                Assert.assertEquals(ColumnType.STRING, bindVariableService.getFunction(1).getType());
                bindVariableService.setStr(0, "2026-01-01");
                bindVariableService.setStr(1, "2026-01-05");
                planSink.of(factory, sqlExecutionContext);
                Assert.assertTrue(planSink.getSink().toString(), planSink.getSink().toString().contains("Interval backward scan on: mv"));
                assertFactory(factory)
                        .withContext(sqlExecutionContext)
                        .returns("k\ts\nk1\t2026-01-01-alpha\n");
            }

            // Scalar subquery timestamp bound on plain table continues to work
            assertQuery("""
                    SELECT k, s FROM t
                    WHERE ts >= (SELECT max(ts) FROM t WHERE ts >= '2026-01-01')
                    """)
                    .returns("k\ts\nk2\t2026-01-05-beta\n");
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

            // Dynamic upper + static NOT IN in both conjunct orders (static prefix vs INTERSECT_INTERVALS):
            // inverted range starts at LONG_NULL, so both must stay full scan
            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime < now() AND TransactTime NOT IN '2026-01-02'")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("BTCSOrderID\no1\no3\n");

            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime NOT IN '2026-01-02' AND TransactTime < now()")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("BTCSOrderID\no1\no3\n");

            // Dynamic upper + static != in both conjunct orders
            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime < now() AND TransactTime != '2026-01-02T10:00:00.000000Z'")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("BTCSOrderID\no1\no3\n");

            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime != '2026-01-02T10:00:00.000000Z' AND TransactTime < now()")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("BTCSOrderID\no1\no3\n");

            // 3 conjuncts: verifies INTERSECT_INTERVALS skips its NONE continuation slot cleanly
            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime < '2026-01-05' AND TransactTime NOT IN '2026-01-02' AND TransactTime < now()")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("BTCSOrderID\no1\n");

            // IS_LO_SEPARATE_DYNAMIC (SUBTRACT_BETWEEN) followed by static upper bound (< '2026-01-05')
            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime < '2026-01-05' AND TransactTime NOT BETWEEN dateadd('h', -2, now()) AND now()")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("BTCSOrderID\no1\no2\n");

            // Dynamic OR with NULL disjunct in both orders: UNION widens minLo to LONG_NULL -> stays full scan
            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime = dateadd('m', -30, now()) OR TransactTime IN NULL")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("BTCSOrderID\no3\n");

            assertQuery("SELECT BTCSOrderID FROM mv WHERE TransactTime IN NULL OR TransactTime = dateadd('m', -30, now())")
                    .withPlanContaining("Frame backward scan on: mv")
                    .returns("BTCSOrderID\no3\n");
        });
    }

    @Test
    public void testWindowJoinKeepLatestMasterReorderedOrShiftedTimestampDoesNotMisPruneSlave() throws Exception {
        assertMemoryLeak(() -> {
            final String tsType = timestampType.getTypeName();
            final String tsSuffix = timestampType == TestTimestampType.NANO ? ".000000000Z" : ".000000Z";
            execute("CREATE TABLE base ("
                    + "ts " + tsType + ", "
                    + "event_ts " + tsType + ", "
                    + "k SYMBOL, "
                    + "v INT"
                    + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS KEEP LATEST PARTITION BY k");
            execute("CREATE TABLE slave ("
                    + "ts " + tsType + ", "
                    + "k SYMBOL, "
                    + "sv INT"
                    + ") TIMESTAMP(ts) PARTITION BY DAY");

            execute("""
                    INSERT INTO base VALUES
                    ('2026-01-20T12:00:00.000000Z', '2026-01-10T12:00:00.000000Z', 'k1', 1)
                    """);
            drainWalAndMatViewQueues();
            execute("""
                    INSERT INTO slave VALUES
                    ('2026-01-10T12:00:00.000000Z', 'k1', 100),
                    ('2026-01-12T12:00:00.000000Z', 'k1', 200),
                    ('2026-01-20T12:00:00.000000Z', 'k1', 300)
                    """);

            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                for (boolean isKeyed : new boolean[]{false, true}) {
                    final String onClause = isKeyed ? " ON m.k = s.k" : "";

                    // 1. KEEP LATEST MV with static outer lower bound, re-ordered by another timestamp column
                    assertQuery("SELECT m.k, m.event_ts, sum(s.sv) AS total "
                            + "FROM (SELECT ts, event_ts, k FROM mv WHERE ts >= '2026-01-18' ORDER BY event_ts) m "
                            + "WINDOW JOIN slave s" + onClause + " "
                            + "RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING")
                            .noLeakCheck()
                            .noRandomAccess()
                            .timestamp("event_ts")
                            .withPlanContaining("Interval backward scan on: mv", "Frame forward scan on: slave")
                            .returns("k\tevent_ts\ttotal\nk1\t2026-01-10T12:00:00" + tsSuffix + "\t100\n");

                    // 2. LATEST ON subquery with static outer lower bound, re-ordered by another timestamp column
                    assertQuery("SELECT m.k, m.event_ts, sum(s.sv) AS total "
                            + "FROM (SELECT ts, event_ts, k FROM (SELECT * FROM base LATEST ON ts PARTITION BY k) "
                            + "WHERE ts >= '2026-01-18' ORDER BY event_ts) m "
                            + "WINDOW JOIN slave s" + onClause + " "
                            + "RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING")
                            .noLeakCheck()
                            .noRandomAccess()
                            .timestamp("event_ts")
                            .withPlanContaining("Interval backward scan on: base", "Frame forward scan on: slave")
                            .returns("k\tevent_ts\ttotal\nk1\t2026-01-10T12:00:00" + tsSuffix + "\t100\n");

                    // 3. Post-join WHERE m.ts >= '2026-01-18' with master re-ordered by event_ts
                    assertQuery("SELECT m.k, m.event_ts, sum(s.sv) AS total "
                            + "FROM (SELECT ts, event_ts, k FROM mv ORDER BY event_ts) m "
                            + "WINDOW JOIN slave s" + onClause + " "
                            + "RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING "
                            + "WHERE m.ts >= '2026-01-18'")
                            .noLeakCheck()
                            .noRandomAccess()
                            .timestamp("event_ts")
                            .withPlanContaining("Interval backward scan on: mv", "Frame forward scan on: slave")
                            .returns("k\tevent_ts\ttotal\nk1\t2026-01-10T12:00:00" + tsSuffix + "\t100\n");

                    // 4. Shifted virtual timestamp via dateadd without ORDER BY
                    assertQuery("SELECT m.k, m.ts_shifted, sum(s.sv) AS total "
                            + "FROM (SELECT dateadd('d', -8, ts) AS ts_shifted, k FROM mv WHERE ts >= '2026-01-18') m "
                            + "WINDOW JOIN slave s" + onClause + " "
                            + "RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING")
                            .noLeakCheck()
                            .noRandomAccess()
                            .timestamp("ts_shifted")
                            .withPlanContaining("Interval backward scan on: mv", "Frame forward scan on: slave")
                            .returns("k\tts_shifted\ttotal\nk1\t2026-01-12T12:00:00" + tsSuffix + "\t200\n");

                    // 5. Shifted virtual timestamp via dateadd with ORDER BY ts_shifted
                    assertQuery("SELECT m.k, m.ts_shifted, sum(s.sv) AS total "
                            + "FROM (SELECT dateadd('d', -8, ts) AS ts_shifted, k FROM mv WHERE ts >= '2026-01-18' ORDER BY ts_shifted) m "
                            + "WINDOW JOIN slave s" + onClause + " "
                            + "RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING")
                            .noLeakCheck()
                            .noRandomAccess()
                            .timestamp("ts_shifted")
                            .withPlanContaining("Interval backward scan on: mv", "Frame forward scan on: slave")
                            .returns("k\tts_shifted\ttotal\nk1\t2026-01-12T12:00:00" + tsSuffix + "\t200\n");

                    // 6. Shifted virtual timestamp as ordering timestamp with post-join WHERE m.ts >= '2026-01-18'
                    assertQuery("SELECT m.k, m.ts_shifted, sum(s.sv) AS total "
                            + "FROM (SELECT dateadd('d', -8, ts) AS ts_shifted, ts, k FROM mv ORDER BY ts_shifted) m "
                            + "WINDOW JOIN slave s" + onClause + " "
                            + "RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING "
                            + "WHERE m.ts >= '2026-01-18'")
                            .noLeakCheck()
                            .noRandomAccess()
                            .timestamp("ts_shifted")
                            .withPlanContaining("Interval backward scan on: mv", "Frame forward scan on: slave")
                            .returns("k\tts_shifted\ttotal\nk1\t2026-01-12T12:00:00" + tsSuffix + "\t200\n");

                    // 6b. Shifted virtual timestamp with TIMESTAMP(ts_shifted) and post-join WHERE m.ts >= '2026-01-18'
                    assertQuery("SELECT m.k, m.ts_shifted, sum(s.sv) AS total "
                            + "FROM ((SELECT dateadd('d', -8, ts) AS ts_shifted, ts, k FROM mv) TIMESTAMP(ts_shifted)) m "
                            + "WINDOW JOIN slave s" + onClause + " "
                            + "RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING "
                            + "WHERE m.ts >= '2026-01-18'")
                            .noLeakCheck()
                            .noRandomAccess()
                            .timestamp("ts_shifted")
                            .withPlanContaining("Interval backward scan on: mv", "Frame forward scan on: slave")
                            .returns("k\tts_shifted\ttotal\nk1\t2026-01-12T12:00:00" + tsSuffix + "\t200\n");

                    // 7. Explicit TIMESTAMP(event_ts) designation on KEEP LATEST MV
                    assertQuery("SELECT m.k, m.event_ts, sum(s.sv) AS total "
                            + "FROM ((SELECT ts, event_ts, k FROM mv WHERE ts >= '2026-01-18') TIMESTAMP(event_ts)) m "
                            + "WINDOW JOIN slave s" + onClause + " "
                            + "RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING")
                            .noLeakCheck()
                            .noRandomAccess()
                            .timestamp("event_ts")
                            .withPlanContaining("Interval backward scan on: mv", "Frame forward scan on: slave")
                            .returns("k\tevent_ts\ttotal\nk1\t2026-01-10T12:00:00" + tsSuffix + "\t100\n");

                    // 8. Positive control: unmodified designated ts (with virtual non-ts column and ORDER BY ts)
                    //    preserves valid static Interval forward scan on slave.
                    assertQuery("SELECT m.k, m.ts, sum(s.sv) AS total "
                            + "FROM (SELECT ts, k, v + 1 AS v2 FROM mv WHERE ts >= '2026-01-18' ORDER BY ts) m "
                            + "WINDOW JOIN slave s" + onClause + " "
                            + "RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING")
                            .noLeakCheck()
                            .noRandomAccess()
                            .timestamp("ts")
                            .withPlanContaining("Interval backward scan on: mv", "Interval forward scan on: slave")
                            .returns("k\tts\ttotal\nk1\t2026-01-20T12:00:00" + tsSuffix + "\t300\n");
                }
            }
        });
    }

    @Test
    public void testWindowJoinMasterJoinAndNestedWindowJoinPruning() throws Exception {
        assertMemoryLeak(() -> {
            final String tsType = timestampType.getTypeName();
            final String tsSuffix = timestampType == TestTimestampType.NANO ? ".000000000Z" : ".000000Z";
            execute("CREATE TABLE master (ts " + tsType + ", k SYMBOL INDEX, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE dim (k SYMBOL, tag INT)");
            execute("CREATE TABLE slave1 (ts " + tsType + ", k SYMBOL, sv INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO master VALUES
                    ('2026-01-10T12:00:00.000000Z', 'k1', 1),
                    ('2026-01-20T12:00:00.000000Z', 'k1', 2),
                    ('2026-01-20T12:00:00.000000Z', 'k2', 3)
                    """);
            execute("INSERT INTO dim VALUES ('k1', 10)");
            execute("""
                    INSERT INTO slave1 VALUES
                    ('2026-01-10T12:00:00.000000Z', 'k1', 100),
                    ('2026-01-20T12:00:00.000000Z', 'k1', 200)
                    """);

            // 1. INNER JOIN master preserves static interval capture from its driving scan.
            assertQuery("""
                    SELECT m.k, m.ts, sum(s1.sv) AS total
                    FROM (
                        SELECT a.ts, a.k FROM master a JOIN dim d ON a.k = d.k
                        WHERE a.ts IN '2026-01-20'
                    ) m
                    WINDOW JOIN slave1 s1 ON (m.k = s1.k)
                    RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING
                    """)
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: master", "Interval forward scan on: slave1")
                    .returns("k\tts\ttotal\nk1\t2026-01-20T12:00:00" + tsSuffix + "\t200\n");

            // 2. Indexed symbol + interval on master scan still captures intervals for slave pruning.
            assertQuery("""
                    SELECT m.k, m.ts, sum(s1.sv) AS total
                    FROM (SELECT ts, k FROM master WHERE k = 'k1' AND ts IN '2026-01-20') m
                    WINDOW JOIN slave1 s1 ON (m.k = s1.k)
                    RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING
                    """)
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: slave1")
                    .returns("k\tts\ttotal\nk1\t2026-01-20T12:00:00" + tsSuffix + "\t200\n");

            // 3. RIGHT JOIN master null-extends the driving side and must not prune the WINDOW JOIN slave.
            assertQuery("""
                    SELECT m.k, m.ts, sum(s1.sv) AS total
                    FROM (
                        (
                            SELECT a.ts, d.k
                            FROM (SELECT ts, k FROM master WHERE ts IN '2026-01-20') a
                            RIGHT JOIN dim d ON a.k = d.k
                            ORDER BY a.ts
                        ) TIMESTAMP(ts)
                    ) m
                    WINDOW JOIN slave1 s1 ON (m.k = s1.k)
                    RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING
                    """)
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Frame forward scan on: slave1")
                    .returns("k\tts\ttotal\nk1\t2026-01-20T12:00:00" + tsSuffix + "\t200\n");
        });
    }

    @Test
    public void testWindowJoinMasterSubqueryOverKeepLatestDoesNotMisPruneSlave() throws Exception {
        assertMemoryLeak(() -> {
            final String tsType = timestampType.getTypeName();
            final String tsSuffix = timestampType == TestTimestampType.NANO ? ".000000000Z" : ".000000Z";
            execute("CREATE TABLE base ("
                    + "ts " + tsType + ", "
                    + "k SYMBOL, "
                    + "v INT"
                    + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS KEEP LATEST PARTITION BY k");
            execute("CREATE TABLE trades ("
                    + "ts " + tsType + ", "
                    + "k SYMBOL, "
                    + "k_idx SYMBOL INDEX, "
                    + "v INT"
                    + ") TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE quotes ("
                    + "ts " + tsType + ", "
                    + "k SYMBOL, "
                    + "sv INT"
                    + ") TIMESTAMP(ts) PARTITION BY DAY");

            execute("INSERT INTO base VALUES ('2026-01-20T12:00:00.000000Z', 'k1', 1)");
            drainWalAndMatViewQueues();
            execute("INSERT INTO trades VALUES ('2026-01-10T12:00:00.000000Z', 'k1', 'k1', 1)");
            execute("""
                    INSERT INTO quotes VALUES
                    ('2026-01-10T12:00:00.000000Z', 'k1', 100),
                    ('2026-01-20T12:00:00.000000Z', 'k1', 200)
                    """);

            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);

                // 1. Non-indexed IN (SELECT ... FROM mv WHERE ts >= ...)
                assertQuery("""
                        SELECT m.k, m.ts, sum(s.sv) AS total
                        FROM trades m
                        WINDOW JOIN quotes s ON m.k = s.k
                        RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING
                        WHERE m.k IN (SELECT k FROM mv WHERE ts >= '2026-01-18')
                        """)
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("ts")
                        .withPlanContaining("Interval backward scan on: mv", "Frame forward scan on: quotes")
                        .returns("k\tts\ttotal\nk1\t2026-01-10T12:00:00" + tsSuffix + "\t100\n");

                // 2. Indexed IN (SELECT ... FROM mv WHERE ts >= ...) (goes through generateKeySubQuery)
                assertQuery("""
                        SELECT m.k, m.ts, sum(s.sv) AS total
                        FROM trades m
                        WINDOW JOIN quotes s ON m.k = s.k
                        RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING
                        WHERE m.k_idx IN (SELECT k FROM mv WHERE ts >= '2026-01-18')
                        """)
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("ts")
                        .withPlanContaining("Interval backward scan on: mv", "Frame forward scan on: quotes")
                        .returns("k\tts\ttotal\nk1\t2026-01-10T12:00:00" + tsSuffix + "\t100\n");

                // 3. Scalar subquery over KEEP LATEST MV
                assertQuery("""
                        SELECT m.k, m.ts, sum(s.sv) AS total
                        FROM trades m
                        WINDOW JOIN quotes s ON m.k = s.k
                        RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING
                        WHERE m.v = (SELECT max(v) FROM mv WHERE ts >= '2026-01-18')
                        """)
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("ts")
                        .withPlanContaining("Interval backward scan on: mv", "Frame forward scan on: quotes")
                        .returns("k\tts\ttotal\nk1\t2026-01-10T12:00:00" + tsSuffix + "\t100\n");

                // 4. IN (SELECT ... FROM LATEST ON subquery WHERE ts >= ...)
                assertQuery("""
                        SELECT m.k, m.ts, sum(s.sv) AS total
                        FROM trades m
                        WINDOW JOIN quotes s ON m.k = s.k
                        RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING
                        WHERE m.k IN (SELECT k FROM (SELECT * FROM base LATEST ON ts PARTITION BY k) WHERE ts >= '2026-01-18')
                        """)
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("ts")
                        .withPlanContaining("Interval backward scan on: base", "Frame forward scan on: quotes")
                        .returns("k\tts\ttotal\nk1\t2026-01-10T12:00:00" + tsSuffix + "\t100\n");

                // 5. Master ALSO has its own timestamp filter: slave keeps master's interval, NOT mv's stricter cutoff
                assertQuery("""
                        SELECT m.k, m.ts, sum(s.sv) AS total
                        FROM trades m
                        WINDOW JOIN quotes s ON m.k = s.k
                        RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING
                        WHERE m.ts >= '2026-01-09' AND m.k_idx IN (SELECT k FROM mv WHERE ts >= '2026-01-18')
                        """)
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("ts")
                        .withPlanContaining("Interval backward scan on: mv", "Interval forward scan on: quotes")
                        .returns("k\tts\ttotal\nk1\t2026-01-10T12:00:00" + tsSuffix + "\t100\n");
            }
        });
    }

    @Test
    public void testWindowJoinMasterUnionAllWithKeepLatestDoesNotMisPruneSlave() throws Exception {
        assertMemoryLeak(() -> {
            final String tsType = timestampType.getTypeName();
            final String tsSuffix = timestampType == TestTimestampType.NANO ? ".000000000Z" : ".000000Z";
            execute("CREATE TABLE base ("
                    + "ts " + tsType + ", "
                    + "k SYMBOL, "
                    + "v INT"
                    + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS KEEP LATEST PARTITION BY k");
            execute("CREATE TABLE other ("
                    + "ts " + tsType + ", "
                    + "k SYMBOL, "
                    + "v INT"
                    + ") TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave ("
                    + "ts " + tsType + ", "
                    + "k SYMBOL, "
                    + "sv INT"
                    + ") TIMESTAMP(ts) PARTITION BY DAY");

            execute("""
                    INSERT INTO base VALUES
                    ('2026-01-10T12:00:00.000000Z', 'k1', 1),
                    ('2026-01-20T12:00:00.000000Z', 'k1', 2)
                    """);
            drainWalAndMatViewQueues();
            execute("INSERT INTO other VALUES ('2026-01-10T12:00:00.000000Z', 'k1', 10)");
            execute("""
                    INSERT INTO slave VALUES
                    ('2026-01-10T12:00:00.000000Z', 'k1', 100),
                    ('2026-01-20T12:00:00.000000Z', 'k1', 200)
                    """);

            final String expected = "k\tts\ttotal\n"
                    + "k1\t2026-01-10T12:00:00" + tsSuffix + "\t100\n"
                    + "k1\t2026-01-20T12:00:00" + tsSuffix + "\t200\n";

            final boolean isSavedParallel = sqlExecutionContext.isParallelWindowJoinEnabled();
            try {
                for (boolean isParallel : new boolean[]{false, true}) {
                    sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);

                    // 1. UNION ALL master with static-filtered KEEP LATEST MV in branch 1 and unfiltered table in branch 2:
                    //    findMasterIntervalScan must return null on SetOperationPlan so slave is not pruned to Jan 20+.
                    assertQuery("""
                            SELECT m.k, m.ts, sum(s.sv) AS total
                            FROM (
                                (
                                    SELECT ts, k FROM mv WHERE ts >= '2026-01-20'
                                    UNION ALL
                                    SELECT ts, k FROM other
                                    ORDER BY ts
                                ) TIMESTAMP(ts)
                            ) m
                            WINDOW JOIN slave s ON (m.k = s.k)
                            RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING
                            """)
                            .noLeakCheck()
                            .noRandomAccess()
                            .timestamp("ts")
                            .withPlanContaining("Interval backward scan on: mv", "Frame forward scan on: slave")
                            .returns(expected);

                    // 2. Reversed branch order: unfiltered table first, static-filtered KEEP LATEST MV second.
                    assertQuery("""
                            SELECT m.k, m.ts, sum(s.sv) AS total
                            FROM (
                                (
                                    SELECT ts, k FROM other
                                    UNION ALL
                                    SELECT ts, k FROM mv WHERE ts >= '2026-01-20'
                                    ORDER BY ts
                                ) TIMESTAMP(ts)
                            ) m
                            WINDOW JOIN slave s ON (m.k = s.k)
                            RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING
                            """)
                            .noLeakCheck()
                            .noRandomAccess()
                            .timestamp("ts")
                            .withPlanContaining("Interval backward scan on: mv", "Frame forward scan on: slave")
                            .returns(expected);

                    // 3. Both UNION ALL branches static-filtered on disjoint days: neither branch may prune the slave.
                    assertQuery("""
                            SELECT m.k, m.ts, sum(s.sv) AS total
                            FROM (
                                (
                                    SELECT ts, k FROM mv WHERE ts >= '2026-01-20'
                                    UNION ALL
                                    SELECT ts, k FROM (SELECT ts, k FROM other LATEST ON ts PARTITION BY k)
                                    WHERE ts >= '2026-01-10' AND ts < '2026-01-15'
                                    ORDER BY ts
                                ) TIMESTAMP(ts)
                            ) m
                            WINDOW JOIN slave s ON (m.k = s.k)
                            RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING
                            """)
                            .noLeakCheck()
                            .noRandomAccess()
                            .timestamp("ts")
                            .withPlanContaining(
                                    "Interval backward scan on: mv",
                                    "Interval backward scan on: other",
                                    "Frame forward scan on: slave"
                            )
                            .returns(expected);

                    // 4. Deduplicating UNION master with static-filtered KEEP LATEST MV branch.
                    assertQuery("""
                            SELECT m.k, m.ts, sum(s.sv) AS total
                            FROM (
                                (
                                    SELECT ts, k FROM mv WHERE ts >= '2026-01-20'
                                    UNION
                                    SELECT ts, k FROM other
                                    ORDER BY ts
                                ) TIMESTAMP(ts)
                            ) m
                            WINDOW JOIN slave s ON (m.k = s.k)
                            RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING
                            """)
                            .noLeakCheck()
                            .noRandomAccess()
                            .timestamp("ts")
                            .withPlanContaining("Interval backward scan on: mv", "Frame forward scan on: slave")
                            .returns(expected);
                }
            } finally {
                sqlExecutionContext.setParallelWindowJoinEnabled(isSavedParallel);
            }
        });
    }

    @Test
    public void testWindowJoinParquetSlaveKeepsStaticPruningWithOuterDynamicLowerBound() throws Exception {
        final String[] forbiddenPartitions = new String[16];
        for (int day = 1; day <= 16; day++) {
            forbiddenPartitions[day - 1] = String.format("2026-01-%02d", day);
        }
        final AtomicBoolean isPartitionGuardEnabled = new AtomicBoolean(false);
        final TestFilesFacadeImpl guardedFf = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (isPartitionGuardEnabled.get()) {
                    for (String p : forbiddenPartitions) {
                        if (Utf8s.containsAscii(name, p)) {
                            return -1;
                        }
                    }
                }
                return TestFilesFacadeImpl.INSTANCE.openRO(name);
            }
        };
        assertMemoryLeak(guardedFf, () -> {
            setCurrentMicros(MicrosTimestampDriver.floor("2026-01-20T15:00:00.000000Z"));
            execute("CREATE TABLE master ("
                    + "ts " + timestampType.getTypeName() + ", "
                    + "k SYMBOL, "
                    + "mv_val INT"
                    + ") TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave ("
                    + "ts " + timestampType.getTypeName() + ", "
                    + "k SYMBOL, "
                    + "sv_val INT"
                    + ") TIMESTAMP(ts) PARTITION BY DAY");

            for (int day = 1; day <= 20; day++) {
                String d = String.format("2026-01-%02d", day);
                execute("INSERT INTO master VALUES ('" + d + "T14:30:00.000000Z', 'k1', " + day + ")");
                execute("INSERT INTO slave VALUES ('" + d + "T14:30:00.000000Z', 'k1', " + (day * 10) + ")");
            }
            execute("ALTER TABLE slave CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            isPartitionGuardEnabled.set(true);
            try {
                // 1. Direct WINDOW JOIN with outer dynamic lower bound on LATEST ON master that has a static inner interval:
                //    slave keeps static Interval forward scan and never opens 2026-01-01..2026-01-16 Parquet partitions.
                final String directSql = """
                        SELECT m.k, sum(s.sv_val) total
                        FROM (
                            SELECT * FROM master WHERE ts >= '2026-01-18' LATEST ON ts PARTITION BY k
                        ) m
                        WINDOW JOIN slave s ON m.k = s.k
                        RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING
                        WHERE m.ts >= dateadd('h', -1, now())
                        """;
                assertQuery(directSql)
                        .noRandomAccess()
                        .withPlanContaining("Interval backward scan on: master", "Interval forward scan on: slave")
                        .returns("k\ttotal\nk1\t200\n");

                // 2. Wrapped subquery form
                final String wrappedSql = """
                        SELECT m.k, sum(s.sv_val) total
                        FROM (
                            SELECT * FROM (
                                SELECT * FROM master WHERE ts >= '2026-01-18' LATEST ON ts PARTITION BY k
                            ) WHERE ts >= dateadd('h', -1, now())
                        ) m
                        WINDOW JOIN slave s ON m.k = s.k
                        RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING
                        """;
                assertQuery(wrappedSql)
                        .noRandomAccess()
                        .withPlanContaining("Interval backward scan on: master", "Interval forward scan on: slave")
                        .returns("k\ttotal\nk1\t200\n");

                // 3. CTE form
                final String cteSql = """
                        WITH latest_m AS (
                            SELECT * FROM master WHERE ts >= '2026-01-18' LATEST ON ts PARTITION BY k
                        )
                        SELECT m.k, sum(s.sv_val) total
                        FROM latest_m m
                        WINDOW JOIN slave s ON m.k = s.k
                        RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING
                        WHERE m.ts >= dateadd('h', -1, now())
                        """;
                assertQuery(cteSql)
                        .noRandomAccess()
                        .withPlanContaining("Interval backward scan on: master", "Interval forward scan on: slave")
                        .returns("k\ttotal\nk1\t200\n");

                // 4. Static outer lower bound (outerLowerBound == null, merged into static master interval):
                //    slave still receives pushedModel and prunes 2026-01-01..2026-01-16 Parquet partitions.
                final String staticOuterDirectSql = """
                        SELECT m.k, sum(s.sv_val) total
                        FROM (
                            SELECT * FROM master LATEST ON ts PARTITION BY k
                        ) m
                        WINDOW JOIN slave s ON m.k = s.k
                        RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING
                        WHERE m.ts >= '2026-01-18'
                        """;
                assertQuery(staticOuterDirectSql)
                        .noRandomAccess()
                        .withPlanContaining("Interval backward scan on: master", "Interval forward scan on: slave")
                        .returns("k\ttotal\nk1\t200\n");

                final String staticOuterWrappedSql = """
                        SELECT m.k, sum(s.sv_val) total
                        FROM (
                            SELECT * FROM (
                                SELECT * FROM master LATEST ON ts PARTITION BY k
                            ) WHERE ts >= '2026-01-18'
                        ) m
                        WINDOW JOIN slave s ON m.k = s.k
                        RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING
                        """;
                assertQuery(staticOuterWrappedSql)
                        .noRandomAccess()
                        .withPlanContaining("Interval backward scan on: master", "Interval forward scan on: slave")
                        .returns("k\ttotal\nk1\t200\n");

                // 5. Static inner interval on LATEST ON master without dynamic outer bound (outerLowerBound == null):
                //    slave keeps static Interval forward scan and never opens 2026-01-01..2026-01-16 Parquet partitions.
                final String staticInnerOnlySql = """
                        SELECT m.k, sum(s.sv_val) total
                        FROM (
                            SELECT * FROM master WHERE ts >= '2026-01-18' LATEST ON ts PARTITION BY k
                        ) m
                        WINDOW JOIN slave s ON m.k = s.k
                        RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING
                        """;
                assertQuery(staticInnerOnlySql)
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("Interval backward scan on: master", "Interval forward scan on: slave")
                        .returns("k\ttotal\nk1\t200\n");
            } finally {
                isPartitionGuardEnabled.set(false);
            }
            // Dynamic inner interval + dynamic outer lower bound and no inner interval + dynamic outer lower bound
            // both keep exact results (Frame forward scan on slave, since no static master interval exists).
            assertQuery("""
                    SELECT m.k, sum(s.sv_val) total
                    FROM (
                        SELECT * FROM master WHERE ts >= dateadd('d', -3, now()) LATEST ON ts PARTITION BY k
                    ) m
                    WINDOW JOIN slave s ON m.k = s.k
                    RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING
                    WHERE m.ts >= dateadd('h', -1, now())
                    """)
                    .noRandomAccess()
                    .withPlanContaining("Interval backward scan on: master", "Frame forward scan on: slave")
                    .returns("k\ttotal\nk1\t200\n");

            assertQuery("""
                    SELECT m.k, sum(s.sv_val) total
                    FROM (
                        SELECT * FROM master LATEST ON ts PARTITION BY k
                    ) m
                    WINDOW JOIN slave s ON m.k = s.k
                    RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING
                    WHERE m.ts >= dateadd('h', -1, now())
                    """)
                    .noRandomAccess()
                    .withPlanContaining("Interval backward scan on: master", "Frame forward scan on: slave")
                    .returns("k\ttotal\nk1\t200\n");
        });
    }

    private static boolean containsLiveViewFactory(RecordCursorFactory factory) {
        for (RecordCursorFactory f = factory; f != null; f = f.getBaseFactory()) {
            if (f instanceof LiveViewRecordCursorFactory) {
                return true;
            }
        }
        return false;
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

    private static boolean isPublishedSlotReaderPinned(LiveViewInMemoryTier tier) {
        final int idx = tier.getPublishedIdx();
        if (tier.tryAcquireWrite(idx) == null) {
            return true;
        }
        tier.releaseWriteWithoutPublish(idx);
        return false;
    }

    private static String lateralDerivedFilterSql(
            String source,
            String innerSelect,
            String outerWhere,
            boolean includeTs,
            boolean ordered
    ) {
        final String outerCols = includeTs ? "o.k, l.mk, l.ts" : "o.k, l.mk";
        final String lateralCols = includeTs ? "k AS mk, ts" : "k AS mk";
        final String orderBy = ordered ? "\nORDER BY " + outerCols : "";
        return """
                SELECT %s
                FROM t o
                CROSS JOIN LATERAL (
                    SELECT %s
                    FROM (
                        SELECT %s
                        FROM (
                            SELECT m.ts, m.v, m.k
                            FROM %s m
                            JOIN t t2 ON m.k = t2.k
                        ) j
                        WHERE j.v > o.v
                    )
                    WHERE %s
                ) l%s
                """.formatted(outerCols, lateralCols, innerSelect, source, outerWhere, orderBy);
    }

    private static String lateralSingleTableFilterSql(
            String source,
            String innerSelect,
            String outerWhere,
            boolean includeTs
    ) {
        final String outerCols = includeTs ? "o.k, l.mk, l.ts" : "o.k, l.mk";
        final String lateralCols = includeTs ? "k AS mk, ts" : "k AS mk";
        return """
                SELECT %s
                FROM t o
                CROSS JOIN LATERAL (
                    SELECT %s
                    FROM (
                        SELECT %s
                        FROM %s m
                        WHERE m.v > o.v
                    )
                    WHERE %s
                ) l
                ORDER BY %s
                """.formatted(outerCols, lateralCols, innerSelect, source, outerWhere, outerCols);
    }

    private void createOrdersAndKeepLatestView(String partitionBy, boolean isClientIdIndexed) throws Exception {
        execute("CREATE TABLE orders ("
                + "TransactTime " + timestampType.getTypeName() + ", "
                + "BTCSOrderID VARCHAR, "
                + "BTCSInstrumentID SYMBOL, "
                + "ExDestination SYMBOL, "
                + "OrdStatus SYMBOL, "
                + "ClientID SYMBOL" + (isClientIdIndexed ? " INDEX" : "") + ", "
                + "AccountId SYMBOL"
                + ") TIMESTAMP(TransactTime) PARTITION BY DAY WAL");
        execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM orders) EXPIRE ROWS KEEP LATEST PARTITION BY " + partitionBy);
    }
}
