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
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.jit.JitUtil;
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
 * row. A row value of the policy that does not parse acts as null. The cleanup job evaluates the
 * policy the same way. The ranges and values that the reader writes still fail the read.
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
                    valueRow("2024-01-02T11:00:00.000000Z", 10, "'$today\uD83D\uDE00'")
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
                    .returns("v\n2\n3\n4\n5\n6\n7\n8\n10\n");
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
            assertPlanContains("SELECT v FROM mv0", "Interval forward scan on: mv0");
            assertPlanContains("SELECT v FROM mv5", JitUtil.isJitSupported() ? "Async JIT Filter" : "Async Filter");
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

    private static void assertPlanContains(String sql, String expected) throws SqlException {
        final StringSink plan = new StringSink();
        TestUtils.printSql(engine, sqlExecutionContext, "EXPLAIN " + sql, plan);
        TestUtils.assertContains(plan, expected);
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
