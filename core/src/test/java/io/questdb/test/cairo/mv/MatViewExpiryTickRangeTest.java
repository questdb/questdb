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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Numbers;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.QueryAssertion;
import io.questdb.test.TestTimestampType;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;

/**
 * A read of a materialized view evaluates its EXPIRE ROWS policy as the keep-filter of the view, and
 * the reader can change neither the policy nor the rows of the view. A TICK range of the policy that
 * starts after it ends at the time of the read holds no instant: IN expires no row and NOT IN every
 * row. A row value of the policy that does not parse acts as null, as does a value that the policy
 * computes as the read runs. The ranges and values that the reader writes still fail the read.
 * <p>
 * The expected rows come from a model of the policies in plain Java, see {@link Expiry}.
 */
@RunWith(Parameterized.class)
public class MatViewExpiryTickRangeTest extends AbstractCairoTest {
    // the times of the reads: before, at and after the start of each range of the policies
    private static final String[] CLOCKS = {
            "2024-01-02T00:00:00.000000Z",
            "2024-01-02T03:00:00.000000Z",
            "2024-01-02T05:59:59.999999Z",
            "2024-01-02T06:00:00.000000Z",
            "2024-01-02T09:29:59.999999Z",
            "2024-01-02T09:30:00.000000Z",
            "2024-01-02T12:00:00.000000Z",
            "2024-01-03T03:00:00.000000Z"
    };
    private static final long DAY = Micros.DAY_MICROS;
    private static final long HOUR = Micros.HOUR_MICROS;
    private static final Log LOG = LogFactory.getLog(MatViewExpiryTickRangeTest.class);
    private static final long MINUTE = Micros.MINUTE_MICROS;
    // 2024-01-02, before '$today..$now - 6h' and '$today + 570m..$now' start, and after both do
    private static final long NOW_0300 = MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z");
    private static final long NOW_1200 = MicrosFormatUtils.parseTimestamp("2024-01-02T12:00:00.000000Z");
    // the policy of view mv<i>, and whether it expires a row at a "now"
    private static final Policy[] POLICIES = {
            // the interval scan subtracts the range, a day clipped to a point in time
            new Policy("ts IN '$today..$now - 6h'", (r, now) -> inA(r.ts, now)),
            // the row filter of NOT IN, and a range between two points in time
            new Policy("ts NOT IN '$today + 570m..$now'", (r, now) -> !inB(r.ts, now)),
            new Policy("ts IN '$today..$now - 6h' OR ts IN '$yesterday'", (r, now) -> inA(r.ts, now) || inYesterday(r.ts, now)),
            new Policy("NOT (ts IN '$today..$now - 6h' OR ts IN '$yesterday')", (r, now) -> !inA(r.ts, now) && !inYesterday(r.ts, now)),
            new Policy("ts IN '$today..$now - 6h' AND v > 3", (r, now) -> inA(r.ts, now) && r.v > 3),
            // a timestamp that is not the designated one, which the JIT compiles, NULL included
            new Policy("ts2 IN '$today..$now - 6h'", (r, now) -> inA(r.ts2, now)),
            new Policy("ts2 NOT IN '$today + 570m..$now'", (r, now) -> !inB(r.ts2, now)),
            new Policy("d IN '$today..$now - 6h'", (r, now) -> inA(r.d, now)),
            // a window policy, which a projection evaluates
            new Policy("v < max(v) OVER (PARTITION BY k) AND ts IN '$today..$now - 6h'", (r, now) -> r.v < maxV(r.k) && inA(r.ts, now)),
            // a constant that the compiler folds into a literal
            new Policy("ts IN concat('$today', '..', '$now - 6h')", (r, now) -> inA(r.ts, now)),
            // the values of the rows, which all hold '$today..$now - 6h'
            new Policy("ts IN s", (r, now) -> inA(r.ts, now)),
            // a monotonic function of the designated timestamp
            new Policy("to_timezone(ts, 'UTC') IN '$today..$now - 6h'", (r, now) -> inA(r.ts, now))
    };
    private static final String RANGE_ORDER_ERROR = "Invalid date range: start is after end";
    // the rows of base, in the order of ts and v; the row with v = 5 has no ts2
    private static final Row[] ROWS = {
            row("2024-01-01T12:00:00.000000Z", "a", 1),
            row("2024-01-01T23:59:59.999999Z", "b", 2),
            row("2024-01-02T00:00:00.000000Z", "a", 3),
            row("2024-01-02T01:00:00.000000Z", "b", 4),
            row("2024-01-02T03:00:00.000000Z", "a", 5),
            row("2024-01-02T05:59:59.999999Z", "b", 6),
            row("2024-01-02T06:00:00.000000Z", "a", 7),
            row("2024-01-02T09:30:00.000000Z", "b", 8),
            row("2024-01-02T11:00:00.000000Z", "a", 9),
            row("2024-01-02T12:00:00.000000Z", "b", 10),
            row("2024-01-03T00:00:00.000000Z", "a", 11)
    };
    private final TestTimestampType timestampType;

    public MatViewExpiryTickRangeTest(TestTimestampType timestampType) {
        this.timestampType = timestampType;
    }

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> data() {
        return Arrays.asList(new Object[][]{
                {TestTimestampType.MICRO},
                {TestTimestampType.NANO}
        });
    }

    @After
    public void resetClock() {
        setCurrentMicros(-1);
    }

    @Test
    public void testCachedReadAcrossRangeStart() throws Exception {
        // a read that compiles at 12:00 and runs at 03:00, and the other way round
        assertMemoryLeak(() -> {
            setCurrentMicros(NOW_1200);
            createViews();
            for (int i = 0; i < POLICIES.length; i++) {
                final String sql = "SELECT v FROM mv" + i;
                for (long[] clocks : new long[][]{{NOW_1200, NOW_0300}, {NOW_0300, NOW_1200}}) {
                    setCurrentMicros(clocks[0]);
                    try (RecordCursorFactory factory = select(sql)) {
                        final QueryAssertion assertion = new QueryAssertion(engine, factory).withContext(sqlExecutionContext);
                        setCurrentMicros(clocks[1]);
                        assertion.returns(expected(POLICIES[i], clocks[1]));
                        setCurrentMicros(clocks[0]);
                        assertion.returns(expected(POLICIES[i], clocks[0]));
                    }
                }
            }
        });
    }

    @Test
    public void testPolicyAfterRestart() throws Exception {
        // the policies that the views stored before a restart evaluate the same way after it
        assertMemoryLeak(() -> {
            setCurrentMicros(NOW_1200);
            createViews();
            engine.releaseInactive();
            engine.releaseAllWriters();
            try (
                    CairoEngine restarted = new CairoEngine(configuration);
                    SqlExecutionContext restartedContext = TestUtils.createSqlExecutionCtx(restarted)
            ) {
                restarted.load();
                restarted.buildViewGraphs();
                drainWalAndMatViewQueues(restarted);
                for (long now : new long[]{NOW_0300, NOW_1200}) {
                    setCurrentMicros(now);
                    restartedContext.initNow();
                    for (int i = 0; i < POLICIES.length; i++) {
                        assertQuery("SELECT v FROM mv" + i)
                                .withEngine(restarted)
                                .withContext(restartedContext)
                                .noLeakCheck()
                                .inferRandomAccess()
                                .inferTimestamp()
                                .sizeMayVary()
                                .returns(expected(POLICIES[i], now));
                    }
                }
                restarted.releaseInactive();
            }
        });
    }

    @Test
    public void testPolicyComputedValues() throws Exception {
        // A policy can compute its TICK value as the read runs, from now(). A computed value that does
        // not parse acts as null, as a row value does: IN expires no row, in the interval scan that
        // subtracts it, in a row filter and in the window of a window policy, and NOT IN expires every
        // row. A computed interval subtracts in the interval scan: at 03:00 the three hours before "now"
        // hold the row at 01:00. A value that the reader computes still fails the read, at the function.
        // CREATE VIEW opens the query of a view to check it, without running it for anyone, so it creates
        // views with such a value, whose reads then fail.
        final boolean isParallelFilterEnabled = sqlExecutionContext.isParallelFilterEnabled();
        assertMemoryLeak(() -> {
            setCurrentMicros(NOW_0300);
            execute("CREATE TABLE cbase (ts " + timestampType.getTypeName() + ", v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO cbase VALUES
                    ('2024-01-01T12:00:00.000000Z', 1),
                    ('2024-01-02T01:00:00.000000Z', 2),
                    ('2024-01-02T10:00:00.000000Z', 3)
                    """);
            final String value = "concat('not a tick ', to_str(now(), 'yyyy'))";
            final String error = "Invalid date: not a tick 2024";
            // a policy and the values of v that it keeps
            final String[][] policies = {
                    {"ts IN " + value, "v\n1\n2\n3\n"},
                    {"v < 0 OR ts IN " + value, "v\n1\n2\n3\n"},
                    {"ts IN " + value + " OR v > max(v) OVER ()", "v\n1\n2\n3\n"},
                    {"ts NOT IN " + value, "v\n"},
                    {"ts IN interval(dateadd('h', -3, now()), now())", "v\n1\n3\n"}
            };
            for (int i = 0; i < policies.length; i++) {
                execute("CREATE MATERIALIZED VIEW cmv" + i + " AS (SELECT * FROM cbase) EXPIRE ROWS WHEN " + policies[i][0]);
            }
            drainWalAndMatViewQueues();
            try {
                for (boolean isParallel : new boolean[]{true, false}) {
                    sqlExecutionContext.setParallelFilterEnabled(isParallel);
                    for (int i = 0; i < policies.length; i++) {
                        assertQuery("SELECT v FROM cmv" + i)
                                .noLeakCheck()
                                .inferRandomAccess()
                                .inferTimestamp()
                                .sizeMayVary()
                                .returns(policies[i][1]);
                    }
                }
            } finally {
                sqlExecutionContext.setParallelFilterEnabled(isParallelFilterEnabled);
            }
            // the interval scan subtracts the value and the interval, and the window of the read
            // evaluates the value
            assertQuery("SELECT v FROM cmv0").noLeakCheck().assertsPlanContaining("Interval forward scan on: cmv0");
            assertQuery("SELECT v FROM cmv2").noLeakCheck().assertsPlanContaining("case([(ts in concat(");
            assertQuery("SELECT v FROM cmv4").noLeakCheck().assertsPlanContaining("Interval forward scan on: cmv4");

            for (String sql : new String[]{
                    "SELECT v FROM cmv0 WHERE ts IN " + value,
                    "SELECT v FROM cbase WHERE ts NOT IN " + value,
                    "SELECT v FROM cbase WHERE v < 0 OR ts IN " + value
            }) {
                assertReadFails(sql, error, sql.indexOf("concat"));
            }
            execute("CREATE VIEW cv0 AS (SELECT v FROM cbase WHERE ts IN " + value + ")");
            execute("CREATE VIEW cv1 AS (SELECT v FROM cbase WHERE v < 0 OR ts IN " + value + ")");
            drainViewQueue();
            for (String view : new String[]{"cv0", "cv1"}) {
                // the position points into the query of the view, which the read does not hold
                try (RecordCursorFactory factory = select("SELECT v FROM " + view); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    TestUtils.drainCursor(cursor);
                    Assert.fail("the read should fail: " + view);
                } catch (CairoException | SqlException e) {
                    TestUtils.assertEquals(view, error, e.getFlyweightMessage());
                }
            }
        });
    }

    @Test
    public void testPolicyInEveryWorkerOfParallelRead() throws Exception {
        // Each worker of a parallel read compiles the filter of the read anew, the policy included, and
        // evaluates the policy as the read does: a row value that does not parse acts as null, and at
        // 03:00 the range from 09:30 to "now", which starts after it ends, holds no instant. Small page
        // frames spread the rows over many frames, and every frame holds values that do not parse.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 20);
        assertMemoryLeak(() -> {
            setCurrentMicros(NOW_0300);
            execute("CREATE TABLE wbase (ts " + timestampType.getTypeName() + ", v INT, s STRING) TIMESTAMP(ts) PARTITION BY DAY WAL");
            // a row every 10 minutes from 2024-01-01T00:10, for x from 1 to 1,000: a row with x % 4 = 1
            // holds its own day, which ts IN s expires, a row with x % 4 = 0 a value that does not parse,
            // and the others a day before the rows
            execute("""
                    INSERT INTO wbase SELECT
                        (1_704_067_200_000_000 + x * 600_000_000)::timestamp,
                        x::int,
                        CASE x % 4
                            WHEN 1 THEN to_str((1_704_067_200_000_000 + x * 600_000_000)::timestamp, 'yyyy-MM-dd')
                            WHEN 0 THEN 'not a tick'
                            ELSE '1970-01-01'
                        END
                    FROM long_sequence(1_000)
                    """);
            execute("CREATE MATERIALIZED VIEW wmv0 AS (SELECT * FROM wbase) EXPIRE ROWS WHEN ts IN s");
            execute("CREATE MATERIALIZED VIEW wmv1 AS (SELECT * FROM wbase) EXPIRE ROWS WHEN ts NOT IN '$today + 570m..$now'");
            drainWalAndMatViewQueues();

            final TestWorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            TestUtils.setupWorkerPool(pool, engine);
            pool.start();
            try (SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(engine, new BindVariableServiceImpl(configuration), 4)) {
                for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    context.setJitMode(mode);
                    setCurrentMicros(NOW_0300);
                    context.initNow();
                    // the 750 rows with x % 4 != 1, whose x sum to 500,500 - 124,750
                    assertQuery("SELECT count(), sum(v) FROM wmv0")
                            .withContext(context)
                            .noLeakCheck()
                            .inferRandomAccess()
                            .sizeMayVary()
                            .returns("""
                                    count\tsum
                                    750\t375750
                                    """);
                    assertQuery("SELECT v FROM wmv0 WHERE v > 990")
                            .withContext(context)
                            .noLeakCheck()
                            .inferRandomAccess()
                            .sizeMayVary()
                            .returns("""
                                    v
                                    991
                                    992
                                    994
                                    995
                                    996
                                    998
                                    999
                                    1000
                                    """);
                    // NOT IN a range that holds no instant holds for every row
                    assertQuery("SELECT count() FROM wmv1")
                            .withContext(context)
                            .noLeakCheck()
                            .inferRandomAccess()
                            .sizeMayVary()
                            .returns("""
                                    count
                                    0
                                    """);
                    setCurrentMicros(NOW_1200);
                    context.initNow();
                    // the rows from 09:30 to 12:00 on 2024-01-02, x from 201 to 216
                    assertQuery("SELECT count(), sum(v) FROM wmv1")
                            .withContext(context)
                            .noLeakCheck()
                            .inferRandomAccess()
                            .sizeMayVary()
                            .returns("""
                                    count\tsum
                                    16\t3336
                                    """);
                }
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testPolicyMatchesModelAtRandomTimes() throws Exception {
        // Random date variable ranges, which start after they end at some times of the day, against
        // random rows, read at random times, with and without the JIT. The model of the range is the
        // one of the parser: a day endpoint covers its day and a shift below a day is a point in time.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final int policyCount = Integer.getInteger("questdb.fuzz.expiryTickPolicies", 25);
        final int jitMode = sqlExecutionContext.getJitMode();
        assertMemoryLeak(() -> {
            setCurrentMicros(NOW_1200);
            final Row[] rows = new Row[60];
            final StringSink insert = new StringSink();
            insert.put("INSERT INTO rbase VALUES ");
            // micros between 2024-01-01T00:00 and 2024-01-03T23:59:59.999999, ascending
            final long[] times = new long[rows.length];
            final long start = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
            for (int i = 0; i < times.length; i++) {
                times[i] = start + rnd.nextPositiveLong() % (3 * DAY);
            }
            Arrays.sort(times);
            for (int i = 0; i < rows.length; i++) {
                final long ts2 = rnd.nextInt(10) == 0 ? Numbers.LONG_NULL : times[i];
                rows[i] = new Row(times[i], ts2, times[i] - times[i] % 1000, rnd.nextBoolean() ? "a" : "b", i + 1, null);
                if (i > 0) {
                    insert.put(',');
                }
                insert.put("('").put(iso(times[i])).put("',");
                if (ts2 == Numbers.LONG_NULL) {
                    insert.put("NULL");
                } else {
                    insert.put('\'').put(iso(ts2)).put('\'');
                }
                insert.put(",'").put(rows[i].k).put("',").put(rows[i].v).put(')');
            }
            execute("CREATE TABLE rbase (ts " + timestampType.getTypeName() + ", ts2 " + timestampType.getTypeName()
                    + ", k SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute(insert.toString());
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW rmv AS (SELECT * FROM rbase)");
            drainWalAndMatViewQueues();
            try {
                for (int p = 0; p < policyCount; p++) {
                    final Endpoint lo = randomStart(rnd);
                    final Endpoint hi = randomEnd(rnd);
                    final boolean isTs2 = rnd.nextBoolean();
                    final boolean isNotIn = rnd.nextBoolean();
                    final int extra = rnd.nextInt(3);
                    final int bound = rnd.nextInt(rows.length);
                    final String policy = (isTs2 ? "ts2" : "ts") + (isNotIn ? " NOT IN '" : " IN '") + lo.text + ".." + hi.text + "'"
                            + (extra == 1 ? " AND v > " + bound : extra == 2 ? " OR v < " + bound : "");
                    final Expiry expiry = (r, now) -> {
                        final long t = isTs2 ? r.ts2 : r.ts;
                        final long rangeLo = lo.rangeLo(now);
                        final long rangeHi = hi.rangeHi(now);
                        final boolean isIn = t != Numbers.LONG_NULL && rangeLo <= rangeHi && t >= rangeLo && t <= rangeHi;
                        final boolean isExpired = isNotIn != isIn;
                        return extra == 1 ? isExpired && r.v > bound : extra == 2 ? isExpired || r.v < bound : isExpired;
                    };
                    setCurrentMicros(NOW_1200);
                    execute("ALTER MATERIALIZED VIEW rmv SET EXPIRE ROWS WHEN " + policy);
                    drainWalAndMatViewQueues();
                    for (int c = 0; c < 6; c++) {
                        final long now = MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z") + rnd.nextPositiveLong() % DAY;
                        sqlExecutionContext.setJitMode(rnd.nextBoolean() ? SqlJitMode.JIT_MODE_ENABLED : SqlJitMode.JIT_MODE_DISABLED);
                        setCurrentMicros(now);
                        final StringSink expected = new StringSink();
                        expected.put("v\n");
                        for (Row r : rows) {
                            if (!expiry.isExpired(r, now)) {
                                expected.put(r.v).put('\n');
                            }
                        }
                        try {
                            assertQuery("SELECT v FROM rmv")
                                    .noLeakCheck()
                                    .inferRandomAccess()
                                    .inferTimestamp()
                                    .sizeMayVary()
                                    .returns(expected.toString());
                        } catch (AssertionError e) {
                            throw new AssertionError("policy: " + policy + ", now: " + iso(now), e);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testPolicyRangeBeforeItStarts() throws Exception {
        final int jitMode = sqlExecutionContext.getJitMode();
        final boolean isParallelFilterEnabled = sqlExecutionContext.isParallelFilterEnabled();
        assertMemoryLeak(() -> {
            setCurrentMicros(NOW_0300);
            createViews();
            try {
                for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    sqlExecutionContext.setJitMode(mode);
                    for (boolean isParallel : new boolean[]{true, false}) {
                        sqlExecutionContext.setParallelFilterEnabled(isParallel);
                        for (String clock : CLOCKS) {
                            final long now = MicrosFormatUtils.parseTimestamp(clock);
                            setCurrentMicros(now);
                            for (int i = 0; i < POLICIES.length; i++) {
                                try {
                                    assertQuery("SELECT v FROM mv" + i)
                                            .noLeakCheck()
                                            .inferRandomAccess()
                                            .inferTimestamp()
                                            .sizeMayVary()
                                            .returns(expected(POLICIES[i], now));
                                } catch (AssertionError e) {
                                    throw new AssertionError(POLICIES[i].sql + " at " + clock + ", jit " + mode + ", parallel " + isParallel, e);
                                }
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
                sqlExecutionContext.setParallelFilterEnabled(isParallelFilterEnabled);
            }
        });
    }

    @Test
    public void testPolicyRowValuesThatDoNotParse() throws Exception {
        // The values of the rows hold the ranges of a policy over a STRING and a VARCHAR column. A value
        // that does not parse, or has more intervals than the limit, acts as null, as a NULL value does:
        // IN expires no row for it and NOT IN every row. A range that starts after it ends holds no
        // instant. The reader's own condition over the same values still fails on them.
        setProperty(PropertyKey.CAIRO_SQL_INTERVAL_MAX_INTERVALS_AFTER_MERGE, 1_024);
        final int jitMode = sqlExecutionContext.getJitMode();
        assertMemoryLeak(() -> {
            setCurrentMicros(NOW_1200);
            final Row[] rows = {
                    valueRow("2024-01-01T12:00:00.000000Z", 1, "'$yesterday'"),
                    valueRow("2024-01-02T01:00:00.000000Z", 2, "'$today + 570m..$now'"),
                    valueRow("2024-01-02T02:00:00.000000Z", 3, "'garbage'"),
                    valueRow("2024-01-02T03:00:00.000000Z", 4, "'$today;1x'"),
                    valueRow("2024-01-02T04:00:00.000000Z", 5, "''"),
                    valueRow("2024-01-02T05:00:00.000000Z", 6, "NULL"),
                    valueRow("2024-01-02T06:00:00.000000Z", 7, "'$nope'"),
                    // 1,025 intervals at 09:00 from 1,024 days ago to today, one more than the limit
                    valueRow("2024-01-02T09:00:00.000000Z", 8, "'[$today - 1024d..$today]T09:00'"),
                    valueRow("2024-01-02T10:00:00.000000Z", 9, "'$today + 570m..$now'"),
                    valueRow("2024-01-02T11:00:00.000000Z", 10, "'$today\uD83D\uDE00'"),
                    valueRow("2024-01-02T11:30:00.000000Z", 11, "'$now - 1H'")
            };
            final StringSink insert = new StringSink();
            insert.put("INSERT INTO vbase VALUES ");
            for (int i = 0; i < rows.length; i++) {
                if (i > 0) {
                    insert.put(',');
                }
                insert.put("('").put(iso(rows[i].ts)).put("','a',").put(rows[i].v).put(',')
                        .put(rows[i].s).put(',').put(rows[i].s).put(')');
            }
            execute("CREATE TABLE vbase (ts " + timestampType.getTypeName() + ", k SYMBOL, v INT, s STRING, vc VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute(insert.toString());
            drainWalQueue();
            final String[] policies = {
                    "ts IN s",
                    "ts NOT IN s",
                    "ts IN vc",
                    "ts NOT IN vc",
                    "ts IN s AND v > 0",
                    "v <= max(v) OVER (PARTITION BY k) AND ts IN s"
            };
            for (int i = 0; i < policies.length; i++) {
                execute("CREATE MATERIALIZED VIEW vmv" + i + " AS (SELECT * FROM vbase) EXPIRE ROWS WHEN " + policies[i]);
            }
            drainWalAndMatViewQueues();
            try {
                for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    sqlExecutionContext.setJitMode(mode);
                    for (long now : new long[]{NOW_0300, NOW_1200}) {
                        setCurrentMicros(now);
                        for (int i = 0; i < policies.length; i++) {
                            final boolean isNotIn = policies[i].contains("NOT IN");
                            final StringSink expected = new StringSink();
                            expected.put("v\n");
                            for (Row r : rows) {
                                final Boolean isIn = valueContains(r.s, r.ts, now);
                                final boolean isExpired = isNotIn ? isIn == null || !isIn : isIn != null && isIn;
                                if (!isExpired) {
                                    expected.put(r.v).put('\n');
                                }
                            }
                            try {
                                assertQuery("SELECT v FROM vmv" + i)
                                        .noLeakCheck()
                                        .inferRandomAccess()
                                        .inferTimestamp()
                                        .sizeMayVary()
                                        .returns(expected.toString());
                            } catch (AssertionError e) {
                                throw new AssertionError(policies[i] + " at " + iso(now) + ", jit " + mode, e);
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }

            // The reader's condition over the values fails at the first one that does not parse, at the
            // name of the column: the range of row 2 at 03:00, which the policy of vmv0 keeps, and
            // 'garbage' of row 3 at 12:00. The views read on after that.
            for (String sql : new String[]{"SELECT v FROM vbase WHERE ts IN vc", "SELECT v FROM vmv0 WHERE ts IN vc"}) {
                setCurrentMicros(NOW_0300);
                assertReadFails(sql, RANGE_ORDER_ERROR, sql.lastIndexOf("vc"));
                setCurrentMicros(NOW_1200);
                assertReadFails(sql, "Invalid date: garbage", sql.lastIndexOf("vc"));
            }
            assertQuery("SELECT v FROM vmv0")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .inferTimestamp()
                    .sizeMayVary()
                    .returns("v\n2\n3\n4\n5\n6\n7\n8\n10\n11\n");
        });
    }

    @Test
    public void testReadShapesBeforeRangeStart() throws Exception {
        // At 03:00, mv0 expires no row, as its range starts after it ends, and mv1 every row
        assertMemoryLeak(() -> {
            setCurrentMicros(NOW_0300);
            createViews();
            execute("CREATE MATERIALIZED VIEW mvi AS (SELECT * FROM base), INDEX (k) EXPIRE ROWS WHEN " + POLICIES[0].sql);
            execute("CREATE VIEW vw AS (SELECT * FROM mv0)");
            drainWalAndMatViewQueues();
            drainViewQueue();
            final String all = "v\n1\n2\n3\n4\n5\n6\n7\n8\n9\n10\n11\n";
            final String[][] reads = {
                    {"WITH x AS (SELECT * FROM mv0) SELECT v FROM x", all},
                    {"SELECT v FROM (SELECT * FROM mv0 WHERE v > 8)", "v\n9\n10\n11\n"},
                    {"SELECT a.v FROM mv0 a JOIN mv0 b ON (v) ORDER BY a.v", all},
                    {"SELECT a.v FROM mv0 a LEFT JOIN mv1 b ON (v) WHERE b.v IS NULL ORDER BY a.v", all},
                    {"SELECT b.v FROM base a LEFT JOIN mv0 b ON (v) ORDER BY a.v", all},
                    {"SELECT b.v FROM base a ASOF JOIN mv0 b", all},
                    {"SELECT v FROM mv0 UNION ALL SELECT v FROM mv1", all},
                    {"SELECT v FROM (SELECT v FROM mv0 EXCEPT SELECT v FROM mv1) ORDER BY v", all},
                    {"SELECT v FROM (SELECT v FROM base INTERSECT SELECT v FROM mv0) ORDER BY v", all},
                    {"SELECT v FROM vw", all},
                    {"SELECT v FROM (SELECT * FROM mv0 LATEST ON ts PARTITION BY k) ORDER BY v", "v\n10\n11\n"},
                    {"SELECT c FROM (SELECT ts, count()::INT c FROM mv0 SAMPLE BY 1d)", "c\n2\n8\n1\n"},
                    {"SELECT c FROM (SELECT k, count()::INT c FROM mv0 GROUP BY k ORDER BY k)", "c\n6\n5\n"},
                    {"SELECT v FROM (SELECT v, row_number() OVER (PARTITION BY k ORDER BY ts DESC) rn FROM mv0) WHERE rn = 1 ORDER BY v", "v\n10\n11\n"},
                    {"SELECT v FROM mv0 ORDER BY ts DESC LIMIT 2", "v\n11\n10\n"},
                    {"SELECT v FROM mv0 LIMIT -2", "v\n10\n11\n"},
                    {"SELECT v FROM mv0 WHERE v = (SELECT min(v) FROM mv0)", "v\n1\n"},
                    {"SELECT max(v) FROM mv0", "max\n11\n"},
                    {"SELECT count()::INT c FROM mv1", "c\n0\n"},
                    {"SELECT v FROM mvi WHERE k = 'b'", "v\n2\n4\n6\n8\n10\n"},
                    {"SELECT v FROM mv0 WHERE k = 'b'", "v\n2\n4\n6\n8\n10\n"}
            };
            for (String[] read : reads) {
                try {
                    assertQuery(read[0])
                            .noLeakCheck()
                            .inferRandomAccess()
                            .inferTimestamp()
                            .sizeMayVary()
                            .returns(read[1]);
                } catch (AssertionError e) {
                    throw new AssertionError(read[0], e);
                }
            }
            bindVariableService.clear();
            bindVariableService.setInt(0, 9);
            assertQuery("SELECT v FROM mv0 WHERE v > $1")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .inferTimestamp()
                    .sizeMayVary()
                    .returns("v\n10\n11\n");
            bindVariableService.clear();

            // the plans keep their shapes: an interval scan for the designated timestamp, and a filter
            // that the JIT compiles for another one
            assertQuery("SELECT v FROM mv0").noLeakCheck().assertsPlanContaining("Interval forward scan on: mv0");
            assertQuery("SELECT v FROM mv5").noLeakCheck().assertsPlanContaining("Async JIT Filter");
        });
    }

    @Test
    public void testReaderRangeStillFails() throws Exception {
        // The range that the reader writes fails the read of a view, as it fails the read of the base
        // table, at the literal of the reader, also where its text is the one of the policy. The views
        // read on after that.
        assertMemoryLeak(() -> {
            setCurrentMicros(NOW_0300);
            createViews();
            for (String sql : new String[]{
                    "SELECT v FROM base WHERE ts IN '$today + 570m..$now'",
                    "SELECT v FROM mv0 WHERE ts IN '$today + 570m..$now'",
                    "SELECT v FROM mv0 WHERE ts IN '$today..$now - 6h'",
                    "SELECT v FROM mv1 WHERE ts NOT IN '$today + 570m..$now'",
                    "SELECT v FROM mv4 WHERE ts IN '$today + 570m..$now' AND v > 0",
                    "SELECT v FROM mv5 WHERE ts2 IN '$today + 570m..$now'",
                    "SELECT v FROM mv8 WHERE ts IN '$today + 570m..$now'",
                    "SELECT v FROM mv10 WHERE ts IN s AND ts IN '$today + 570m..$now'"
            }) {
                assertReadFails(sql, RANGE_ORDER_ERROR, sql.lastIndexOf('\'', sql.lastIndexOf('\'') - 1));
            }
            for (int i = 0; i < POLICIES.length; i++) {
                assertQuery("SELECT v FROM mv" + i)
                        .noLeakCheck()
                        .inferRandomAccess()
                        .inferTimestamp()
                        .sizeMayVary()
                        .returns(expected(POLICIES[i], NOW_0300));
            }
            // a range of the reader that holds the time of the read leaves the policy to decide
            assertQuery("SELECT v FROM mv0 WHERE ts IN '$today..$now'")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .inferTimestamp()
                    .sizeMayVary()
                    .returns("v\n3\n4\n5\n");
        });
    }

    @Test
    public void testRowValuePolicyReadShapes() throws Exception {
        // A read applies a policy over row values wherever the read sits in the query, so a value that
        // does not parse acts as null in each of these queries too. Table rref holds the rows that
        // ts IN s keeps, which the test marks in column expired: a day or an hour that holds the
        // timestamp of the row, $today included, expires the row, and another day, '', NULL and a value
        // that does not parse keep it.
        assertMemoryLeak(() -> {
            setCurrentMicros(NOW_0300);
            execute("CREATE TABLE rbase (ts " + timestampType.getTypeName() + ", v INT, s STRING, expired BOOLEAN) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO rbase VALUES
                    ('2024-01-01T08:00:00.000000Z', 1, '2024-01-01', true),
                    ('2024-01-01T09:00:00.000000Z', 2, 'not a tick', false),
                    ('2024-01-01T10:00:00.000000Z', 3, '', false),
                    ('2024-01-01T11:00:00.000000Z', 4, NULL, false),
                    ('2024-01-02T01:00:00.000000Z', 5, '2024-01-01', false),
                    ('2024-01-02T02:00:00.000000Z', 6, '$today', true),
                    ('2024-01-02T03:00:00.000000Z', 7, 'garbage', false),
                    ('2024-01-02T04:00:00.000000Z', 8, '2024-01-02T04', true)
                    """);
            drainWalQueue();
            execute("CREATE TABLE rref AS (SELECT * FROM rbase WHERE NOT expired) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE MATERIALIZED VIEW rmv AS (SELECT * FROM rbase) EXPIRE ROWS WHEN ts IN s");
            drainWalAndMatViewQueues();
            bindVariableService.clear();
            bindVariableService.setInt(0, 2);
            // %1$s stands for the view and for the table that holds the rows it keeps
            final String[] queries = {
                    "SELECT * FROM %1$s",
                    "SELECT count() FROM %1$s",
                    "SELECT * FROM %1$s WHERE v > $1",
                    "WITH c AS (SELECT * FROM %1$s) SELECT ts, v FROM c WHERE v > 1",
                    "SELECT ts, v FROM (SELECT * FROM %1$s ORDER BY ts DESC LIMIT 3)",
                    "SELECT a.v, b.v FROM %1$s a JOIN rbase b ON a.v = b.v",
                    "SELECT a.v, b.v FROM rbase a JOIN %1$s b ON a.v = b.v",
                    "SELECT a.v, b.v FROM %1$s a LEFT JOIN %1$s b ON a.v = b.v + 1",
                    "SELECT a.v, b.v FROM %1$s a ASOF JOIN rbase b",
                    "SELECT a.v, b.v FROM rbase a ASOF JOIN %1$s b",
                    "SELECT v FROM %1$s UNION ALL SELECT v FROM %1$s",
                    "SELECT v FROM %1$s EXCEPT SELECT v FROM rbase WHERE v = 2",
                    "SELECT v FROM %1$s INTERSECT SELECT v FROM rbase",
                    "SELECT s, count() FROM %1$s GROUP BY s ORDER BY s",
                    "SELECT ts, count() FROM %1$s SAMPLE BY 1d",
                    "SELECT ts, v FROM %1$s LATEST ON ts PARTITION BY expired",
                    "SELECT * FROM %1$s ORDER BY v DESC LIMIT 2",
                    "SELECT * FROM %1$s LIMIT -2",
                    "SELECT ts, v, sum(v) OVER (ORDER BY ts) FROM %1$s"
            };
            for (String query : queries) {
                assertSqlCursors(String.format(query, "rref"), String.format(query, "rmv"));
            }
            bindVariableService.clear();
        });
    }

    @Test
    public void testWindowPolicySelfSubqueryComputedValues() throws Exception {
        // A window EXPIRE ROWS policy may contain a self-subquery with a positive runtime-constant
        // string `ts IN <expr>`. Unlike scalar policies (rewritten as NOT (...), which subtract),
        // that subquery intersects runtime intervals and must still preserve isExpiryPolicy so
        // reversed ranges, unparseable values and over-cap expansions act as empty/null on every
        // read and EXPLAIN while the reader's own predicates still fail.
        setProperty(PropertyKey.CAIRO_SQL_INTERVAL_MAX_INTERVALS_AFTER_MERGE, 1_024);
        final int jitMode = sqlExecutionContext.getJitMode();
        final boolean isParallelFilterEnabled = sqlExecutionContext.isParallelFilterEnabled();
        final long now0800 = MicrosFormatUtils.parseTimestamp("2024-01-02T08:00:00.000000Z");
        final String allRows = "v\n1\n2\n3\n4\n5\n";
        final String activeRows = "v\n3\n4\n5\n";
        assertMemoryLeak(() -> {
            setCurrentMicros(now0800);
            execute("CREATE TABLE wsub_base (k SYMBOL, v INT, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO wsub_base VALUES
                    ('a', 1, '2024-01-01T12:00:00.000000Z'),
                    ('a', 2, '2024-01-02T10:00:00.000000Z'),
                    ('a', 3, '2024-01-02T13:00:00.000000Z'),
                    ('b', 4, '2024-01-01T12:00:00.000000Z'),
                    ('b', 5, '2024-01-02T01:00:00.000000Z')
                    """);
            execute("CREATE MATERIALIZED VIEW wsub_mv AS (SELECT * FROM wsub_base)");
            drainWalAndMatViewQueues();

            final String reversedConcat = "concat('$today + 570m..$now', left(to_str(now(), 'yyyy'), 0))";
            final String reversedCase = "CASE WHEN day_of_week(now()) < 6 THEN '$today + 570m..$now' ELSE '$today + 600m..$now' END";
            final String unparseableConcat = "concat('not a tick ', to_str(now(), 'yyyy'))";
            final String overCapConcat = "concat('[$today - 1024d..$today]T09:00', left(to_str(now(), 'yyyy'), 0))";

            // Policies whose self-subquery range is reversed at 08:00 (keeps all 5 rows) and
            // matches ('a', 2) at 12:00 (expires 'a' rows below max 3, leaving 3, 4, 5).
            final String[] timeDependentPolicies = {
                    "v < max(v) OVER (PARTITION BY k) AND k IN (SELECT k FROM wsub_mv WHERE ts IN " + reversedCase + ")",
                    "v < max(v) OVER (PARTITION BY k) AND k IN (SELECT k FROM wsub_mv WHERE ts IN " + reversedConcat + ")",
                    "v < max(v) OVER (PARTITION BY k) AND k IN (SELECT k FROM wsub_mv WHERE ts IN " + reversedConcat + "::VARCHAR)",
                    "v < max(v) OVER (PARTITION BY k) AND k IN (SELECT k FROM wsub_mv WHERE ts::" + timestampType.getTypeName() + " IN " + reversedConcat + ")",
                    "v < max(v) OVER (PARTITION BY k) AND k IN (SELECT k FROM wsub_mv WHERE ts IN interval(dateadd('h', -3, now()), now()))",
                    "v < max(v) OVER (PARTITION BY k) AND k IN (SELECT k FROM wsub_mv WHERE NOT (ts NOT IN " + reversedConcat + "))",
                    "v < max(v) OVER (PARTITION BY k) AND k IN (SELECT k FROM wsub_mv WHERE ts IN " + reversedConcat + " AND ts IN '2024-01-02')",
                    "v < max(v) OVER (PARTITION BY k) AND k IN (SELECT k FROM wsub_mv WHERE ts IN '2024-01-02' AND ts IN " + reversedConcat + ")",
                    "v < max(v) OVER (PARTITION BY k) AND k IN (SELECT k FROM (WITH c AS (SELECT k FROM wsub_mv WHERE ts IN " + reversedConcat + ") SELECT k FROM c))"
            };

            try {
                for (String policy : timeDependentPolicies) {
                    setCurrentMicros(now0800);
                    execute("ALTER MATERIALIZED VIEW wsub_mv SET EXPIRE ROWS WHEN " + policy);
                    drainWalAndMatViewQueues();

                    for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        sqlExecutionContext.setJitMode(mode);
                        for (boolean isParallel : new boolean[]{true, false}) {
                            sqlExecutionContext.setParallelFilterEnabled(isParallel);

                            setCurrentMicros(now0800);
                            assertQuery("SELECT v FROM wsub_mv ORDER BY v")
                                    .noLeakCheck()
                                    .inferRandomAccess()
                                    .sizeMayVary()
                                    .returns(allRows);
                            assertQuery("SELECT count() FROM wsub_mv")
                                    .noLeakCheck()
                                    .inferRandomAccess()
                                    .sizeMayVary()
                                    .returns("count\n5\n");
                            assertQuery("SELECT v FROM wsub_mv").noLeakCheck().assertsPlanContaining("Interval forward scan on: wsub_mv");

                            setCurrentMicros(NOW_1200);
                            assertQuery("SELECT v FROM wsub_mv ORDER BY v")
                                    .noLeakCheck()
                                    .inferRandomAccess()
                                    .sizeMayVary()
                                    .returns(activeRows);
                            assertQuery("SELECT count() FROM wsub_mv")
                                    .noLeakCheck()
                                    .inferRandomAccess()
                                    .sizeMayVary()
                                    .returns("count\n3\n");
                            assertQuery("SELECT v FROM wsub_mv").noLeakCheck().assertsPlanContaining("Interval forward scan on: wsub_mv");
                        }
                    }
                }

                // Cached factory re-executed across the range start in both directions.
                setCurrentMicros(now0800);
                execute("ALTER MATERIALIZED VIEW wsub_mv SET EXPIRE ROWS WHEN " + timeDependentPolicies[0]);
                drainWalAndMatViewQueues();
                for (long[] clocks : new long[][]{{NOW_1200, now0800}, {now0800, NOW_1200}}) {
                    setCurrentMicros(clocks[0]);
                    try (RecordCursorFactory factory = select("SELECT v FROM wsub_mv ORDER BY v")) {
                        final QueryAssertion assertion = new QueryAssertion(engine, factory).withContext(sqlExecutionContext);
                        setCurrentMicros(clocks[1]);
                        assertion.returns(clocks[1] == now0800 ? allRows : activeRows);
                        setCurrentMicros(clocks[0]);
                        assertion.returns(clocks[0] == now0800 ? allRows : activeRows);
                    }
                }

                // Scalar self-subquery: at 08:00 max(v) is NULL -> coalesce 0 -> keeps all 5 rows;
                // at 12:00 max(v) in 09:30..12:00 is 2 -> expires only v = 1 (leaving 2, 3, 4, 5).
                setCurrentMicros(now0800);
                execute("ALTER MATERIALIZED VIEW wsub_mv SET EXPIRE ROWS WHEN v < max(v) OVER (PARTITION BY k)"
                        + " AND v < (SELECT coalesce(max(v), 0) FROM wsub_mv WHERE ts IN " + reversedConcat + ")");
                drainWalAndMatViewQueues();
                assertQuery("SELECT v FROM wsub_mv ORDER BY v")
                        .noLeakCheck()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns(allRows);
                assertQuery("SELECT v FROM wsub_mv").noLeakCheck().assertsPlanContaining("Interval forward scan on: wsub_mv");
                setCurrentMicros(NOW_1200);
                assertQuery("SELECT v FROM wsub_mv ORDER BY v")
                        .noLeakCheck()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns("v\n2\n3\n4\n5\n");

                // Unparseable and over-cap computed values act as null/empty on every read and EXPLAIN.
                final String[] alwaysEmptyPolicies = {
                        "v < max(v) OVER (PARTITION BY k) AND k IN (SELECT k FROM wsub_mv WHERE ts IN " + unparseableConcat + ")",
                        "v < max(v) OVER (PARTITION BY k) AND k IN (SELECT k FROM wsub_mv WHERE ts IN " + overCapConcat + ")"
                };
                for (String policy : alwaysEmptyPolicies) {
                    setCurrentMicros(NOW_1200);
                    execute("ALTER MATERIALIZED VIEW wsub_mv SET EXPIRE ROWS WHEN " + policy);
                    drainWalAndMatViewQueues();
                    assertQuery("SELECT v FROM wsub_mv ORDER BY v")
                            .noLeakCheck()
                            .inferRandomAccess()
                            .sizeMayVary()
                            .returns(allRows);
                    assertQuery("SELECT count() FROM wsub_mv")
                            .noLeakCheck()
                            .inferRandomAccess()
                            .sizeMayVary()
                            .returns("count\n5\n");
                    assertQuery("SELECT v FROM wsub_mv").noLeakCheck().assertsPlanContaining("Interval forward scan on: wsub_mv");
                }

                // The reader's own computed TICK predicates over the same policied view still fail.
                setCurrentMicros(now0800);
                final String readerReversed = "SELECT v FROM wsub_mv WHERE ts IN " + reversedConcat;
                assertReadFails(readerReversed, RANGE_ORDER_ERROR, readerReversed.indexOf("concat"));

                setCurrentMicros(NOW_1200);
                final String readerUnparseable = "SELECT v FROM wsub_mv WHERE ts IN " + unparseableConcat;
                assertReadFails(readerUnparseable, "Invalid date: not a tick 2024", readerUnparseable.indexOf("concat"));

                final String readerOverCap = "SELECT v FROM wsub_mv WHERE ts IN " + overCapConcat;
                assertReadFails(readerOverCap, "Date range expansion produces too many intervals (max 1024)", readerOverCap.indexOf("concat"));

                // The view keeps reading cleanly after failed reader queries.
                assertQuery("SELECT v FROM wsub_mv ORDER BY v")
                        .noLeakCheck()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns(allRows);
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
                sqlExecutionContext.setParallelFilterEnabled(isParallelFilterEnabled);
            }
        });
    }

    @Test
    public void testWindowPolicyMonotonicTickCachedAcrossOverflow() throws Exception {
        // A cached plain SELECT over a window EXPIRE ROWS MV whose self-subquery filters on
        // g(ts) IN '<date-var>' must keep working after the clock crosses into an uninvertible
        // boundary (neither throwing with a synthetic windowSql position nor dropping matching
        // rows under lenient evaluation), while a reader's own query still fails closed.
        final int jitMode = sqlExecutionContext.getJitMode();
        final boolean isParallelFilterEnabled = sqlExecutionContext.isParallelFilterEnabled();
        final long t1 = MicrosFormatUtils.parseTimestamp("2026-04-09T12:00:00.000000Z");
        final long t2 = MicrosFormatUtils.parseTimestamp("2026-04-10T12:00:00.000000Z");
        final long t3 = MicrosFormatUtils.parseTimestamp("2030-01-01T12:00:00.000000Z");
        final long r03 = MicrosFormatUtils.parseTimestamp("2026-04-09T03:00:00.000000Z");
        final long r12 = MicrosFormatUtils.parseTimestamp("2026-04-09T12:00:00.000000Z");
        final boolean isNano = timestampType == TestTimestampType.NANO;
        final String tsExpr = isNano ? "ts" : "ts::timestamp_ns";
        final String allRows = "v\n1\n2\n3\n";
        final String activeRows = "v\n2\n3\n";
        assertMemoryLeak(() -> {
            setCurrentMicros(t1);
            execute("CREATE TABLE msub_base (k SYMBOL, v INT, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO msub_base VALUES
                    ('a', 1, '2026-04-01T00:00:00.000000Z'),
                    ('a', 2, '2026-04-02T00:00:00.000000Z'),
                    ('b', 3, '2026-04-03T00:00:00.000000Z')
                    """);
            execute("CREATE MATERIALIZED VIEW msub_mv AS (SELECT * FROM msub_base)");
            drainWalAndMatViewQueues();

            final String[] boundaryPolicies = isNano
                    ? new String[]{
                            "v < max(v) OVER (PARTITION BY k) AND k IN (SELECT k FROM msub_mv WHERE to_timezone(ts, 'Europe/London') IN '$today + 236y')",
                            "v < max(v) OVER (PARTITION BY k) AND k IN (SELECT k FROM msub_mv WHERE dateadd('d', -86198, ts) IN '$today')",
                            "v < max(v) OVER (PARTITION BY k) AND k IN (SELECT k FROM msub_mv WHERE ts - 7447507200000000000L IN '$today')",
                            "v < max(v) OVER (PARTITION BY k) AND k IN (SELECT k FROM msub_mv WHERE timestamp_floor('1d', ts) IN '$today + 236y')"
                    }
                    : new String[]{
                            "v < max(v) OVER (PARTITION BY k) AND k IN (SELECT k FROM msub_mv WHERE to_timezone(ts::timestamp_ns, 'Europe/London') IN '$today + 236y')",
                            "v < max(v) OVER (PARTITION BY k) AND k IN (SELECT k FROM msub_mv WHERE dateadd('d', -86198, ts::timestamp_ns) IN '$today')",
                            "v < max(v) OVER (PARTITION BY k) AND k IN (SELECT k FROM msub_mv WHERE timestamp_floor('1d', ts::timestamp_ns) IN '$today + 236y')"
                    };
            final String readSql = "SELECT v FROM msub_mv ORDER BY v";

            try {
                for (String policy : boundaryPolicies) {
                    setCurrentMicros(t1);
                    execute("ALTER MATERIALIZED VIEW msub_mv SET EXPIRE ROWS WHEN " + policy);
                    drainWalAndMatViewQueues();

                    for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        sqlExecutionContext.setJitMode(mode);
                        for (boolean isParallel : new boolean[]{true, false}) {
                            sqlExecutionContext.setParallelFilterEnabled(isParallel);
                            setCurrentMicros(t1);
                            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                                final CompiledQuery cq = compiler.compile(readSql, sqlExecutionContext);
                                Assert.assertTrue(cq.isCacheable());
                                try (RecordCursorFactory cached = cq.getRecordCursorFactory()) {
                                    final QueryAssertion assertion = new QueryAssertion(engine, cached).withContext(sqlExecutionContext);
                                    assertion.returns(allRows);

                                    setCurrentMicros(t2);
                                    assertion.returns(allRows);
                                    assertQuery(readSql).noLeakCheck().inferRandomAccess().sizeMayVary().returns(allRows);

                                    if (policy.contains("'$today'")) {
                                        setCurrentMicros(t3);
                                        assertion.returns(allRows);
                                        assertQuery(readSql).noLeakCheck().inferRandomAccess().sizeMayVary().returns(allRows);
                                    }
                                }
                            }
                        }
                    }
                }

                // Reversed range in a monotonic self-subquery compiles at 03:00 and follows the clock.
                sqlExecutionContext.setJitMode(jitMode);
                sqlExecutionContext.setParallelFilterEnabled(isParallelFilterEnabled);
                setCurrentMicros(r03);
                execute("CREATE TABLE mrev_base (k SYMBOL, v INT, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO mrev_base VALUES
                        ('a', 1, '2026-04-08T12:00:00.000000Z'),
                        ('a', 2, '2026-04-09T02:00:00.000000Z'),
                        ('b', 3, '2026-04-09T10:00:00.000000Z')
                        """);
                execute("CREATE MATERIALIZED VIEW mrev_mv AS (SELECT * FROM mrev_base)");
                drainWalAndMatViewQueues();
                execute("ALTER MATERIALIZED VIEW mrev_mv SET EXPIRE ROWS WHEN v < max(v) OVER (PARTITION BY k)"
                        + " AND k IN (SELECT k FROM mrev_mv WHERE to_timezone(ts, 'Europe/London') IN '$today..$now - 6h')");
                drainWalAndMatViewQueues();

                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    final CompiledQuery cq = compiler.compile("SELECT v FROM mrev_mv ORDER BY v", sqlExecutionContext);
                    Assert.assertTrue(cq.isCacheable());
                    try (RecordCursorFactory cached = cq.getRecordCursorFactory()) {
                        final QueryAssertion assertion = new QueryAssertion(engine, cached).withContext(sqlExecutionContext);
                        assertion.returns(allRows);
                        setCurrentMicros(r12);
                        assertion.returns(activeRows);
                        setCurrentMicros(r03);
                        assertion.returns(allRows);
                    }
                }

                // Matching-row lenient fallback check: on default TIMESTAMP, 2262-04-10 fits in
                // TIMESTAMP_NS and matches to_timezone(ts::timestamp_ns, 'Europe/London') IN '$today + 236y'
                // on 2026-04-10, so ('a', 1) must expire under both normal and background-job reads.
                if (!isNano) {
                    setCurrentMicros(t1);
                    execute("CREATE TABLE mlen_base (k SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY YEAR WAL");
                    execute("""
                            INSERT INTO mlen_base VALUES
                            ('a', 1, '2026-04-01T00:00:00.000000Z'),
                            ('b', 3, '2026-04-03T00:00:00.000000Z'),
                            ('a', 2, '2262-04-10T12:00:00.000000Z')
                            """);
                    execute("CREATE MATERIALIZED VIEW mlen_mv AS (SELECT * FROM mlen_base)");
                    drainWalAndMatViewQueues();
                    execute("ALTER MATERIALIZED VIEW mlen_mv SET EXPIRE ROWS WHEN v < max(v) OVER (PARTITION BY k)"
                            + " AND k IN (SELECT k FROM mlen_mv WHERE to_timezone(ts::timestamp_ns, 'Europe/London') IN '$today + 236y')");
                    drainWalAndMatViewQueues();

                    final String lenSql = "SELECT v FROM mlen_mv ORDER BY v";
                    try (SqlCompiler compiler = engine.getSqlCompiler()) {
                        final CompiledQuery cq = compiler.compile(lenSql, sqlExecutionContext);
                        Assert.assertTrue(cq.isCacheable());
                        try (RecordCursorFactory cached = cq.getRecordCursorFactory()) {
                            final QueryAssertion normalAssertion = new QueryAssertion(engine, cached).withContext(sqlExecutionContext);
                            normalAssertion.returns(allRows);

                            setCurrentMicros(t2);
                            assertQuery(lenSql).noLeakCheck().inferRandomAccess().sizeMayVary().returns(activeRows);
                            normalAssertion.returns(activeRows);

                            final SqlExecutionContextImpl bgCtx = new SqlExecutionContextImpl(engine, 1) {
                                @Override
                                public boolean isBackgroundJob() {
                                    return true;
                                }
                            };
                            bgCtx.with(sqlExecutionContext.getSecurityContext(), null, null);
                            bgCtx.initNow();
                            new QueryAssertion(engine, cached).withContext(bgCtx).returns(activeRows);
                        }
                    }
                }

                // A reader's own monotonic TICK query still fails closed on cached overflow.
                setCurrentMicros(t1);
                final String readerSql = "SELECT count() FROM msub_base WHERE dateadd('d', -86198, " + tsExpr + ") IN '$today'";
                try (RecordCursorFactory readerFactory = select(readerSql)) {
                    setCurrentMicros(t2);
                    try (RecordCursor cursor = readerFactory.getCursor(sqlExecutionContext)) {
                        TestUtils.drainCursor(cursor);
                        Assert.fail("reader cached query should fail closed on overflow");
                    } catch (CairoException e) {
                        TestUtils.assertEquals("TICK interval is out of range of the timestamp function", e.getFlyweightMessage());
                        Assert.assertEquals(readerSql.indexOf("'$"), e.getPosition());
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
                sqlExecutionContext.setParallelFilterEnabled(isParallelFilterEnabled);
            }
        });
    }

    @Test
    public void testWindowPolicyMonotonicTickSqlPlans() throws Exception {
        // Pin the SQL execution plans for window EXPIRE ROWS monotonic TICK subqueries:
        // - at a safe compile clock (T1), the plan keeps BOTH interval pruning and the residual filter;
        // - at an overflowing compile clock (T2), the plan falls back to [MIN, MAX] with the residual filter;
        // - a non-expiry reader query over the base table keeps the filter-free interval-scan fast path.
        final boolean isParallelFilterEnabled = sqlExecutionContext.isParallelFilterEnabled();
        final long t1 = MicrosFormatUtils.parseTimestamp("2026-04-09T12:00:00.000000Z");
        final long t2 = MicrosFormatUtils.parseTimestamp("2026-04-10T12:00:00.000000Z");
        final boolean isNano = timestampType == TestTimestampType.NANO;
        final String tsExpr = isNano ? "ts" : "ts::timestamp_ns";
        final String tzIntervalT1 = isNano
                ? "intervals: [(\"2262-04-08T23:00:00.000000000Z\",\"2262-04-09T22:59:59.999999999Z\")]"
                : "intervals: [(\"2262-04-08T23:00:00.000000Z\",\"2262-04-09T22:59:59.999999Z\")]";
        final String daIntervalT1 = isNano
                ? "intervals: [(\"2262-04-10T00:00:00.000000000Z\",\"2262-04-10T23:59:59.999999999Z\")]"
                : "intervals: [(\"2262-04-10T00:00:00.000000Z\",\"2262-04-10T23:59:59.999999Z\")]";
        final String day2262_04_09 = "[" + NanosTimestampDriver.floor("2262-04-09T00:00:00.000000000Z")
                + "," + NanosTimestampDriver.floor("2262-04-09T23:59:59.999999999Z") + "]";
        final String day2262_04_10 = "[" + NanosTimestampDriver.floor("2262-04-10T00:00:00.000000000Z")
                + "," + NanosTimestampDriver.floor("2262-04-10T23:59:59.999999999Z") + "]";
        final String day2026_04_09 = "[" + NanosTimestampDriver.floor("2026-04-09T00:00:00.000000000Z")
                + "," + NanosTimestampDriver.floor("2026-04-09T23:59:59.999999999Z") + "]";
        final String day2026_04_10 = "[" + NanosTimestampDriver.floor("2026-04-10T00:00:00.000000000Z")
                + "," + NanosTimestampDriver.floor("2026-04-10T23:59:59.999999999Z") + "]";
        final String tzFilterT1 = "filter: to_timezone(" + tsExpr + ") in " + day2262_04_09;
        final String tzFilterT2 = "filter: to_timezone(" + tsExpr + ") in " + day2262_04_10;
        final String daFilterT1 = "filter: dateadd('d',-86198," + tsExpr + ") in " + day2026_04_09;
        final String daFilterT2 = "filter: dateadd('d',-86198," + tsExpr + ") in " + day2026_04_10;
        final String allRows = "v\n1\n2\n3\n";
        assertMemoryLeak(() -> {
            setCurrentMicros(t1);
            execute("CREATE TABLE psub_base (k SYMBOL, v INT, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO psub_base VALUES
                    ('a', 1, '2026-04-01T00:00:00.000000Z'),
                    ('a', 2, '2026-04-02T00:00:00.000000Z'),
                    ('b', 3, '2026-04-03T00:00:00.000000Z')
                    """);
            execute("CREATE MATERIALIZED VIEW psub_mv AS (SELECT * FROM psub_base)");
            drainWalAndMatViewQueues();

            try {
                // 1. to_timezone(..., 'Europe/London') IN '$today + 236y'
                execute("ALTER MATERIALIZED VIEW psub_mv SET EXPIRE ROWS WHEN v < max(v) OVER (PARTITION BY k)"
                        + " AND k IN (SELECT k FROM psub_mv WHERE to_timezone(" + tsExpr + ", 'Europe/London') IN '$today + 236y')");
                drainWalAndMatViewQueues();

                for (boolean isParallel : new boolean[]{true, false}) {
                    sqlExecutionContext.setParallelFilterEnabled(isParallel);
                    final String filterOperator = isParallel ? "Async Filter" : "Filter";

                    setCurrentMicros(t1);
                    assertQuery("SELECT v FROM psub_mv ORDER BY v")
                            .noLeakCheck()
                            .inferRandomAccess()
                            .sizeMayVary()
                            .withPlanContaining(
                                    filterOperator,
                                    tzFilterT1,
                                    "Interval forward scan on: psub_mv",
                                    tzIntervalT1
                            )
                            .returns(allRows);

                    setCurrentMicros(t2);
                    assertQuery("SELECT v FROM psub_mv ORDER BY v")
                            .noLeakCheck()
                            .inferRandomAccess()
                            .sizeMayVary()
                            .withPlanContaining(
                                    filterOperator,
                                    tzFilterT2,
                                    "Interval forward scan on: psub_mv",
                                    "intervals: [(\"MIN\",\"MAX\")]"
                            )
                            .returns(allRows);
                }

                // 2. dateadd('d', -86198, ...) IN '$today'
                setCurrentMicros(t1);
                execute("ALTER MATERIALIZED VIEW psub_mv SET EXPIRE ROWS WHEN v < max(v) OVER (PARTITION BY k)"
                        + " AND k IN (SELECT k FROM psub_mv WHERE dateadd('d', -86198, " + tsExpr + ") IN '$today')");
                drainWalAndMatViewQueues();

                sqlExecutionContext.setParallelFilterEnabled(true);
                assertQuery("SELECT v FROM psub_mv ORDER BY v")
                        .noLeakCheck()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .withPlanContaining(
                                "Async Filter",
                                daFilterT1,
                                "Interval forward scan on: psub_mv",
                                daIntervalT1
                        )
                        .returns(allRows);

                setCurrentMicros(t2);
                assertQuery("SELECT v FROM psub_mv ORDER BY v")
                        .noLeakCheck()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .withPlanContaining(
                                "Async Filter",
                                daFilterT2,
                                "Interval forward scan on: psub_mv",
                                "intervals: [(\"MIN\",\"MAX\")]"
                        )
                        .returns(allRows);

                // 3. Control: non-expiry queries over the base table keep the filter-free fast path.
                setCurrentMicros(t1);
                assertQuery("SELECT count() FROM psub_base WHERE to_timezone(ts, 'Europe/London') IN '$today'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("Interval forward scan on: psub_base")
                        .withPlanNotContaining("ilter")
                        .returns("count\n0\n");
                assertQuery("SELECT count() FROM psub_base WHERE dateadd('d', -1, ts) IN '$today'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("Interval forward scan on: psub_base")
                        .withPlanNotContaining("ilter")
                        .returns("count\n0\n");
            } finally {
                sqlExecutionContext.setParallelFilterEnabled(isParallelFilterEnabled);
            }
        });
    }

    @Test
    public void testEmptyAndReversedDayRangePolicyRejectedAtDdlTime() throws Exception {
        // Zero-day weekend business-day ranges and reversed day-level ranges in EXPIRE ROWS
        // policies must still validate list-level time/duration suffixes and bare >1,024 caps at
        // CREATE MATERIALIZED VIEW DDL time, rather than succeeding during off-hours/weekends and
        // breaking every SELECT once the range becomes active.
        assertMemoryLeak(() -> {
            final long saturday = MicrosFormatUtils.parseTimestamp("2024-01-06T12:00:00.000000Z");
            final long monday = MicrosFormatUtils.parseTimestamp("2024-01-08T12:00:00.000000Z");
            setCurrentMicros(saturday);
            execute("CREATE TABLE ebase (ts " + timestampType.getTypeName() + ", v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO ebase VALUES " +
                    "('2024-01-02T03:00:00.000000Z', 1)," +
                    "('2024-01-06T09:00:00.000000Z', 2)," +
                    "('2024-01-08T00:00:00.000000Z', 3)," +
                    "('2024-01-08T09:00:00.000000Z', 4)");
            drainWalQueue();

            final StringBuilder disjoint1100 = new StringBuilder("T[");
            final StringBuilder duplicate1100 = new StringBuilder("T[");
            for (int i = 0; i < 1_100; i++) {
                if (i > 0) {
                    disjoint1100.append(',');
                    duplicate1100.append(',');
                }
                final int sec = i * 2;
                disjoint1100.append(String.format("%02d:%02d:%02d", sec / 3600, (sec / 60) % 60, sec % 60));
                duplicate1100.append("00:00:00");
            }
            disjoint1100.append(']');
            duplicate1100.append(']');

            final String overflowErr = timestampType == TestTimestampType.NANO
                    ? "Date expression timestamp is outside valid TIMESTAMP_NS range [1677-09-21T00:12:43.145224193Z, 2262-04-11T23:47:16.854775807Z]"
                    : "Date expression timestamp is outside valid TIMESTAMP range [-290308-12-21T19:59:05.224193Z, 294247-01-10T04:00:54.775807Z]";
            final String overflowDur = timestampType == TestTimestampType.NANO ? "1000y" : "1000000y";
            final Object[][] rejectedPolicies = {
                    {saturday, "$today..$today + 0bd;1h;bad;1", "Period not a number"},
                    {saturday, "[$today..$today + 0bd]T[09:00@InvalidTz,10:00]", "invalid timezone: InvalidTz"},
                    {saturday, "$today..$today + 0bdT[00..23]:[00..59]:00", "Bracket expansion produces too many intervals (max 1024)"},
                    {saturday, "$today..$today + 0bd" + disjoint1100, "Bracket expansion produces too many intervals (max 1024)"},
                    {saturday, "$today" + disjoint1100 + "#Mon", "Bracket expansion produces too many intervals (max 1024)"},
                    {saturday, "[$today..$today + 0bd];" + overflowDur, overflowErr},
                    {saturday, "[$today..$today + 0bd]T10:00;" + overflowDur, overflowErr},
                    {NOW_0300, "[$today..$now - 6h]T[99:99@UTC]", "Invalid date: 2024-01-02T99:99"},
                    {NOW_0300, "[$today..$now - 6h]T[09:00@InvalidTz,10:00]", "invalid timezone: InvalidTz"},
                    {NOW_0300, "$today..$now - 6h;1H", "Invalid duration unit: H"},
                    {NOW_0300, "$today..$now - 6h" + disjoint1100, "Bracket expansion produces too many intervals (max 1024)"},
                    {NOW_0300, "[$today..$now - 6h];" + overflowDur, overflowErr}
            };
            for (int i = 0; i < rejectedPolicies.length; i++) {
                setCurrentMicros((Long) rejectedPolicies[i][0]);
                final String expr = (String) rejectedPolicies[i][1];
                final String expectedError = "invalid EXPIRE ROWS predicate: " + rejectedPolicies[i][2];
                final String mvName = "mv_bad_" + i;
                final String ddl = "CREATE MATERIALIZED VIEW " + mvName + " AS (SELECT * FROM ebase) EXPIRE ROWS WHEN ts IN '" + expr + "'";
                assertExceptionNoLeakCheck(ddl, ddl.indexOf(mvName), expectedError);
            }

            // Valid duration-merged and duplicate-merged policies on empty weekend ranges still
            // succeed at DDL time and evaluate cleanly on both Saturday and Monday.
            setCurrentMicros(saturday);
            execute("CREATE MATERIALIZED VIEW mv_ok_dur AS (SELECT * FROM ebase) EXPIRE ROWS WHEN ts IN '$today..$today + 0bdT[00..23]:[00..59]:00;1h'");
            execute("CREATE MATERIALIZED VIEW mv_ok_dup AS (SELECT * FROM ebase) EXPIRE ROWS WHEN ts IN '$today..$today + 0bd" + duplicate1100 + "'");
            execute("CREATE MATERIALIZED VIEW mv_ok_bare_dur AS (SELECT * FROM ebase) EXPIRE ROWS WHEN ts IN '$today..$today + 0bd" + disjoint1100 + ";1h'");
            drainWalAndMatViewQueues();

            for (String mv : new String[]{"mv_ok_dur", "mv_ok_dup", "mv_ok_bare_dur"}) {
                assertQuery("SELECT v FROM " + mv).noLeakCheck().returns("v\n1\n2\n3\n4\n");
            }
            setCurrentMicros(monday);
            assertQuery("SELECT v FROM mv_ok_dur").noLeakCheck().returns("v\n1\n2\n");
            assertQuery("SELECT v FROM mv_ok_dup").noLeakCheck().returns("v\n1\n2\n4\n");
            assertQuery("SELECT v FROM mv_ok_bare_dur").noLeakCheck().returns("v\n1\n2\n4\n");
        });
    }

    private static void assertReadFails(String sql, String error, int position) throws Exception {
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            TestUtils.drainCursor(cursor);
            Assert.fail("the read should fail: " + sql);
        } catch (CairoException | SqlException e) {
            TestUtils.assertEquals(sql, error, e.getFlyweightMessage());
            Assert.assertEquals(sql, position, e.getPosition());
        }
    }

    private static String expected(Policy policy, long now) {
        final StringSink sink = new StringSink();
        sink.put("v\n");
        for (Row r : ROWS) {
            if (!policy.expiry.isExpired(r, now)) {
                sink.put(r.v).put('\n');
            }
        }
        return sink.toString();
    }

    // '$today..$now - 6h': the day that starts the range, clipped to the point in time that ends it
    private static boolean inA(long t, long now) {
        return inRange(t, today(now), now - 6 * HOUR);
    }

    // '$today + 570m..$now': the points in time from 09:30 to "now"
    private static boolean inB(long t, long now) {
        return inRange(t, today(now) + 570 * MINUTE, now);
    }

    // a range that starts after it ends holds no instant, and NULL is in no range
    private static boolean inRange(long t, long lo, long hi) {
        return t != Numbers.LONG_NULL && lo <= hi && t >= lo && t <= hi;
    }

    private static boolean inYesterday(long t, long now) {
        return inRange(t, today(now) - DAY, today(now) - 1);
    }

    private static String iso(long micros) {
        final StringSink sink = new StringSink();
        MicrosFormatUtils.appendDateTimeUSec(sink, micros);
        return sink.toString();
    }

    private static int maxV(String k) {
        int max = Integer.MIN_VALUE;
        for (Row r : ROWS) {
            if (r.k.equals(k)) {
                max = Math.max(max, r.v);
            }
        }
        return max;
    }

    // an endpoint that ends a random range, see Endpoint
    private static Endpoint randomEnd(Rnd rnd) {
        final int minutes = 1 + rnd.nextInt(1_439);
        return switch (rnd.nextInt(5)) {
            case 0 -> new Endpoint("$now", 0, false, 0);
            case 1 -> new Endpoint("$now - " + minutes + "m", 0, false, -minutes * MINUTE);
            case 2 -> new Endpoint("$today + " + minutes + "m", 1, false, minutes * MINUTE);
            case 3 -> new Endpoint("$tomorrow", 1, true, DAY);
            default -> new Endpoint("$today", 1, true, 0);
        };
    }

    // an endpoint that starts a random range, see Endpoint
    private static Endpoint randomStart(Rnd rnd) {
        final int minutes = 1 + rnd.nextInt(1_439);
        return switch (rnd.nextInt(5)) {
            case 0 -> new Endpoint("$today", 1, true, 0);
            case 1 -> new Endpoint("$yesterday", 1, true, -DAY);
            case 2 -> new Endpoint("$today + " + minutes + "m", 1, false, minutes * MINUTE);
            case 3 -> new Endpoint("$now - " + minutes + "m", 0, false, -minutes * MINUTE);
            default -> new Endpoint("$yesterday + " + (minutes % 24) + "h", 1, false, -DAY + (minutes % 24) * HOUR);
        };
    }

    private static Row row(String ts, String k, int v) {
        final long micros = MicrosFormatUtils.parseTimestamp(ts);
        return new Row(micros, v == 5 ? Numbers.LONG_NULL : micros, micros - micros % 1000, k, v, null);
    }

    private static long today(long now) {
        return now - now % DAY;
    }

    // whether the range that a row value holds contains t, or null for a value that acts as null
    private static Boolean valueContains(String value, long t, long now) {
        return switch (value) {
            case "'$yesterday'" -> inYesterday(t, now);
            case "'$today + 570m..$now'" -> inB(t, now);
            default -> null;
        };
    }

    private static Row valueRow(String ts, int v, String s) {
        return new Row(MicrosFormatUtils.parseTimestamp(ts), Numbers.LONG_NULL, Numbers.LONG_NULL, "a", v, s);
    }

    private void createViews() throws SqlException {
        final StringSink insert = new StringSink();
        insert.put("INSERT INTO base VALUES ");
        for (int i = 0; i < ROWS.length; i++) {
            final Row r = ROWS[i];
            if (i > 0) {
                insert.put(',');
            }
            insert.put("('").put(iso(r.ts)).put("',");
            if (r.ts2 == Numbers.LONG_NULL) {
                insert.put("NULL");
            } else {
                insert.put('\'').put(iso(r.ts2)).put('\'');
            }
            insert.put(",'").put(iso(r.d)).put("'::DATE,'").put(r.k).put("',").put(r.v)
                    .put(",'$today..$now - 6h')");
        }
        execute("CREATE TABLE base (ts " + timestampType.getTypeName() + ", ts2 " + timestampType.getTypeName()
                + ", d DATE, k SYMBOL, v INT, s STRING) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute(insert.toString());
        drainWalQueue();
        for (int i = 0; i < POLICIES.length; i++) {
            execute("CREATE MATERIALIZED VIEW mv" + i + " AS (SELECT * FROM base) EXPIRE ROWS WHEN " + POLICIES[i].sql);
        }
        drainWalAndMatViewQueues();
    }

    /**
     * An endpoint of a random range: a day endpoint covers its day, at {@code offset} from the start of
     * the day of "now" when {@code base} is 1, and a point in time is at {@code offset} from "now"
     * when {@code base} is 0, or from the start of the day of "now" when it is 1.
     */
    private record Endpoint(String text, int base, boolean isDay, long offset) {
        long rangeHi(long now) {
            final long value = (base == 0 ? now : today(now)) + offset;
            return isDay ? value + DAY - 1 : value;
        }

        long rangeLo(long now) {
            return (base == 0 ? now : today(now)) + offset;
        }
    }

    @FunctionalInterface
    private interface Expiry {
        boolean isExpired(Row row, long now);
    }

    private record Policy(String sql, Expiry expiry) {
    }

    // d is the DATE of ts, s the value of a row of vbase
    private record Row(long ts, long ts2, long d, String k, int v, String s) {
    }
}
