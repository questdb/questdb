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

package io.questdb.test.griffin.batch;

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.cairo.wal.CheckWalTransactionsJob;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.griffin.engine.functions.catalogue.TxIDCurrentFunctionFactory;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberCancellationSignal;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The inputs of windows, see {@link Input}, for each function of {@link #CALLS} over each frame of {@link #FRAMES} in each
 * window of {@link #SHAPES} that supports them. A test makes one input an expression that waits, that draws a number, or
 * that fails in one row. Plain-column BATCH execution is the reference:
 * <ul>
 * <li>a query that waits in any row returns the rows it returns without the wait, also after an execution that was
 * cancelled there;
 * <li>BATCH computes an input once per row, in the order of the rows, whatever reads it;
 * <li>an input that fails in a row fails the query if a result depends on that row, and does not when the row is pruned
 * or no result depends on it; which of several failures it reports is open;
 * <li>the factory of a failed execution returns the rows of the repaired input.
 * </ul>
 */
public class WindowInputTest extends AbstractCairoTest {
    // the text that no DECIMAL parses, with the number of its row
    private static final String BAD_VALUE = "bad_value_";
    // the columns in braces are the inputs that a test replaces, see Input; the other calls take each width of a DECIMAL
    private static final String[] CALLS = {
            "avg({v})", "avg({e})", "avg({e}, 3)", "avg({v}, 'alpha', 0.5)", "avg({v}, 'period', 3, {w})",
            "avg(e8)", "avg(e16)", "avg(e32)", "avg(e64)", "avg(e128)", "avg(e256)",
            "corr({v}, {w})", "covar_pop({v}, {w})", "covar_samp({v}, {w})",
            "count(*)", "count({v})", "count({e})", "count({i})", "cume_dist()", "dense_rank()",
            "first_value({v})", "first_value({v}) IGNORE NULLS", "first_value({e})", "first_value({i}) IGNORE NULLS", "first_value({t})",
            "ksum({v})",
            "lag({v})", "lag({i}, 2, {j})", "lag({t}, 2, {u}) IGNORE NULLS", "lag({e}, 1, {f})",
            "lag({t}, 3, '1970-01-02')", "lag({t}::TIMESTAMP_NS, 2, {u})", "lead({t}, 1, {u}::DATE)",
            "last_value({v})", "last_value({v}) IGNORE NULLS", "last_value({e}) IGNORE NULLS", "last_value({i})", "last_value({t})",
            "lead({v}, 2) IGNORE NULLS", "lead({i})", "lead({t}, 1, {u})", "lead({e}, 2, {f}) IGNORE NULLS",
            "lttb(ts, {v}, 5)", "m4(ts, {v}, 5)", "minmax(ts, {v}, 6)", "sdt(ts, {v}, 0.5)", "uniform(7)",
            "max({v})", "max({e})", "max({i})", "max({t})", "min({v})", "min({e})", "min({i})", "min({t})",
            "nth_value({v}, 2)", "nth_value({e}, 3)", "nth_value({i}, 1)", "ntile(4)",
            "percent_rank()", "percentile_cont({v}, 0.3)", "percentile_cont({v}, ARRAY[0.0, 0.6])", "percentile_disc({i}, 0.7)",
            "rank()", "row_number()",
            "stddev_pop({v})", "stddev_samp({v})", "sum({v})", "sum({e})",
            "sum(e8)", "sum(e16)", "sum(e32)", "sum(e64)", "sum(e128)", "sum(e256)",
            "var_pop({v})", "var_samp({v})"
    };
    private static final String RUNNING = "ROWS UNBOUNDED PRECEDING";
    private static final String WHOLE = "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING";
    private static final String[] FRAMES = {
            "",
            WHOLE,
            "RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
            RUNNING,
            "RANGE UNBOUNDED PRECEDING",
            "ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING",
            "RANGE BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING",
            "ROWS CURRENT ROW",
            "RANGE CURRENT ROW",
            "ROWS 3 PRECEDING",
            "RANGE 3 PRECEDING",
            "ROWS BETWEEN 5 PRECEDING AND 2 PRECEDING",
            "RANGE BETWEEN 5 PRECEDING AND 2 PRECEDING",
            "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW",
            "ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING",
            "ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING",
            "ROWS BETWEEN 2 PRECEDING AND 3 FOLLOWING",
            "ROWS BETWEEN 1 FOLLOWING AND 3 FOLLOWING",
            // frames without rows
            "ROWS BETWEEN 2 PRECEDING AND 5 PRECEDING",
            "RANGE BETWEEN 2 PRECEDING AND 5 PRECEDING",
            "ROWS BETWEEN 3 FOLLOWING AND 1 FOLLOWING"
    };
    // one of each kind, as the drivers share the rows and not the frames
    private static final String[] FRAMES_OF_DRIVERS = {"", RUNNING, WHOLE, "ROWS 3 PRECEDING", "RANGE 3 PRECEDING", "ROWS BETWEEN 2 PRECEDING AND 3 FOLLOWING"};
    private static final Pattern INPUT = Pattern.compile("\\{([kfjuweitv])}");
    // what may read the rows of a window: all of them, those but one, the first ones
    private static final String[] READERS = {"$", "SELECT * FROM ($) WHERE x <> 12", "SELECT * FROM ($) LIMIT 3"};
    private static final int ROWS = 23;
    // some batches
    private static final int ROWS_OF_BATCHES = 5_002;
    private static final long SEED = 11;
    private static final Shape STORED = new Shape("$", "{k}", "o DESC, x", true);
    private static final Shape STREAMED = new Shape("$", "{k}", "ts", true);
    private static final Shape[] SHAPES = {
            // rows that arrive in the order of the window
            STREAMED,
            new Shape("$", "", "ts", true),
            new Shape("(SELECT * FROM $ WHERE x % 4 <> 1)", "{k}", "ts", true),
            // rows that the window keeps and sorts
            STORED,
            new Shape("$", "", "o, x", true),
            new Shape("(SELECT * FROM $ WHERE x > 11 UNION ALL SELECT * FROM $ WHERE x <= 11)", "{k}", "ts, x", false),
            // rows without an order
            new Shape("$", "{k}", "", true),
            new Shape("$", "", "", true)
    };
    private static final int WAITING_ROW = 12;
    private static final String ZEROS = "-0.0, 0.0, -0.0, -0.0, 0.0";
    // calls whose arithmetic depends on the order of its steps
    private static final Pattern STATISTIC = Pattern.compile("(corr|covar_|stddev_|var_).*|avg\\(.*'.*");
    // Supported calls for each (shape, frame) depend only on the deterministic schema and batch planner.
    private static final Map<SupportedKey, List<String>> SUPPORTED_CALLS = new ConcurrentHashMap<>();
    // Next random value after drawing N values from new Rnd(SEED, SEED) via rnd_int(0, 4, 2).
    private static final Map<Integer, Long> NEXT_DRAW_AFTER_COUNT = new ConcurrentHashMap<>();

    /**
     * A call with the same result in each row needs neither its argument nor its key, and no window.
     */
    @Test
    public void testCallWithoutARowIsAConstant() throws Exception {
        assertOnDrivers(1, queries -> {
            final String bad = "('" + BAD_VALUE + "' || x || '!')::DECIMAL(30, 2)::INT";
            for (String window : new String[]{
                    "sum(%s) OVER (PARTITION BY %s ORDER BY ts ROWS BETWEEN 2 PRECEDING AND 5 PRECEDING)",
                    "max(%s) OVER (PARTITION BY %s ORDER BY ts RANGE BETWEEN 1 second PRECEDING AND 2 minute PRECEDING)",
                    "first_value(%s) OVER (PARTITION BY %s ORDER BY ts ROWS CURRENT ROW EXCLUDE CURRENT ROW)",
                    "nth_value(%s, 4) OVER (PARTITION BY %s ORDER BY ts ROWS 2 PRECEDING)"
            }) {
                final String sql = "SELECT " + window.formatted(bad, bad) + " FROM d LIMIT 2";
                Assert.assertEquals(sql, List.of("null", "null"), queries.rows(QueryEngine.BATCH, sql));
                Assert.assertFalse(sql, String.join("\n", queries.rows(QueryEngine.BATCH, "EXPLAIN " + sql)).contains("Window"));
            }
            for (String[] rank : new String[][]{{"rank()", "1"}, {"dense_rank()", "1"}, {"percent_rank()", "0.0"}, {"cume_dist()", "1.0"}}) {
                final String sql = "SELECT " + rank[0] + " OVER (PARTITION BY " + bad + ") FROM d LIMIT 2";
                Assert.assertEquals(sql, List.of(rank[1], rank[1]), queries.rows(QueryEngine.BATCH, sql));
            }
            final String count = "SELECT count(" + bad + ") OVER (ORDER BY ts ROWS BETWEEN 2 PRECEDING AND 5 PRECEDING) FROM d LIMIT 2";
            Assert.assertEquals(List.of("0", "0"), queries.rows(QueryEngine.BATCH, count));
            // the frame of the last row may hold the third row
            final String held = "SELECT x, nth_value(x, 3) OVER (ORDER BY ts ROWS 2 PRECEDING) FROM d LIMIT 3";
            Assert.assertEquals(List.of("1\tnull", "2\tnull", "3\t3"), queries.rows(QueryEngine.BATCH, held));
        });
    }

    @Test
    public void testDriversComputeAnInputOncePerRow() throws Exception {
        assertOnDrivers(4, WindowInputTest::assertInputsOncePerRow);
    }

    @Test
    public void testDriversFailAndResumeInLaterBatches() throws Exception {
        assertOnDrivers(4, ROWS_OF_BATCHES, WindowInputTest::assertWaitsAndFailures);
    }

    @Test
    public void testDriversFailOnlyForNeededInputs() throws Exception {
        assertOnDrivers(4, WindowInputTest::assertFailures);
    }

    @Test
    public void testDriversResumeAfterAWait() throws Exception {
        assertOnDrivers(4, WindowInputTest::assertWaits);
    }

    @Test
    public void testEachCallFailsOnlyForNeededInputs() throws Exception {
        assertOnDrivers(1, WindowInputTest::assertFailuresOfEachCall);
    }

    @Test
    public void testFailsOnlyForNeededInputs() throws Exception {
        assertOnDrivers(1, WindowInputTest::assertFailures);
    }

    /**
     * A frame that ends 2 rows preceding is empty for rows 1 and 2, and yields the first row from row 3 onward.
     */
    @Test
    public void testFirstValueOfAFrameThatEndsBeforeTheRow() throws Exception {
        assertOnDrivers(1, queries -> Assert.assertEquals(
                List.of("1\tnull", "2\tnull", "3\t2.75", "4\t2.75"),
                queries.rows(QueryEngine.BATCH, "SELECT x, first_value(v) OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING) FROM d LIMIT 4")
        ));
    }

    @Test
    public void testInputsAreComputedOncePerRow() throws Exception {
        assertOnDrivers(1, WindowInputTest::assertInputsOncePerRow);
    }

    @Test
    public void testFailsAndResumesInLaterBatches() throws Exception {
        assertOnDrivers(1, ROWS_OF_BATCHES, WindowInputTest::assertWaitsAndFailures);
    }

    /**
     * The rows behind a LIMIT are not read, so none of them waits or fails, over frames that end at the current row or before it.
     */
    @Test
    public void testLimitKeepsLaterRowsFromTheWindow() throws Exception {
        assertOnDrivers(1, queries -> {
            final List<String> calls = List.of("avg({e})", "avg({e}, 3)", "count({i})", "first_value({t})", "lag({i}, 2, {j})", "last_value({v})",
                    "last_value({e}) IGNORE NULLS", "max({v})", "row_number()", "sum({v})");
            for (String key : new String[]{"", "{k}"}) {
                final Shape shape = new Shape("$", key, "ts", true);
                for (String frame : new String[]{RUNNING, "ROWS CURRENT ROW", "RANGE CURRENT ROW", "ROWS 3 PRECEDING", "RANGE BETWEEN 5 PRECEDING AND 2 PRECEDING"}) {
                    for (Input input : new Input[]{Input.KEY, Input.VALUE}) {
                        final List<String> readers = input.readersOf(queries.supported(shape, frame), shape).stream().filter(calls::contains).toList();
                        if (readers.isEmpty()) {
                            continue;
                        }
                        final String template = template("d", readers, shape, frame) + " LIMIT 3";
                        final List<String> expected = queries.plainRows(plain(template));
                        final String waiting = plain(input.replace(template, column -> waitIn(":n", column)));
                        final String failing = plain(inRow(template, input, null, "('" + BAD_VALUE + "' || x || '!')::DECIMAL(30, 2)"));
                        queries.bind(0);
                        try (
                                RecordCursorFactory waitingFactory = queries.compile(QueryEngine.BATCH, waiting);
                                RecordCursorFactory failingFactory = queries.compile(QueryEngine.BATCH, failing)
                        ) {
                            for (int row : new int[]{3, 4, 5, 12}) {
                                queries.check(waiting + " in row " + row, () -> {
                                    queries.bind(row);
                                    queries.commit();
                                    final long waitCount = queries.commits.getWaiterRegistrationCount();
                                    assertRows(readers, expected, queries.rows(QueryEngine.BATCH, waitingFactory));
                                    Assert.assertEquals(row <= 3, queries.commits.getWaiterRegistrationCount() > waitCount);
                                    if (row > 3) {
                                        assertRows(readers, expected, queries.rows(QueryEngine.BATCH, failingFactory));
                                    }
                                });
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testManyInputsAreComputedOncePerRow() throws Exception {
        assertOnDrivers(1, WindowInputTest::assertManyInputsOncePerRow);
    }

    /**
     * -0.0 is lower than 0.0, whichever of them joins and leaves the frame first.
     */
    @Test
    public void testMaxOrdersTheZeros() throws Exception {
        assertOnDrivers(1, queries -> {
            final String rows = "(SELECT x, ts, CASE x WHEN 1 THEN 0.0 WHEN 5 THEN NULL WHEN 7 THEN 0.0 ELSE -0.0 END v FROM d WHERE x < 9)";
            for (String window : new String[]{"ORDER BY ts", "PARTITION BY x < 9 ORDER BY ts", "ORDER BY x", "PARTITION BY x < 9 ORDER BY x"}) {
                final String sql = "SELECT x, max(v) OVER (" + window + " ROWS 1 PRECEDING), max(v) OVER (" + window + " ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING) FROM " + rows;
                queries.check(sql, () -> Assert.assertEquals(
                        List.of("1\t0.0\t0.0", "2\t0.0\t-0.0", "3\t-0.0\t-0.0", "4\t-0.0\t-0.0", "5\t-0.0\t-0.0", "6\t-0.0\t0.0", "7\t0.0\t0.0", "8\t0.0\t-0.0"),
                        queries.rows(QueryEngine.BATCH, sql)
                ));
            }
        });
    }

    /**
     * The sum of a frame that has too many digits fails where a result is read, whichever call waits beside it.
     */
    @Test
    public void testOverflowAfterAWait() throws Exception {
        assertOnDrivers(1, queries -> {
            for (Shape shape : queries.shapes) {
                for (String frame : new String[]{RUNNING, WHOLE, "ROWS 3 PRECEDING", "ROWS BETWEEN 2 PRECEDING AND 3 FOLLOWING"}) {
                    final String over = " OVER (" + shape.window() + frame + ')';
                    final String sum = "sum(CASE WHEN x > 15 THEN 9" + "0".repeat(75) + "m ELSE 1m END)" + over;
                    final String count = "count({v})" + over;
                    for (String calls : new String[]{sum + ", " + count, count + ", " + sum}) {
                        final String template = "SELECT x, " + calls + " FROM " + shape.source("d");
                        final Outcome expected = queries.outcome(QueryEngine.BATCH, plain(template));
                        Assert.assertNotNull(template, expected.failure);
                        Assert.assertTrue(expected.failure.message, expected.failure.message.toLowerCase().contains("overflow"));
                        final String sql = plain(Input.VALUE.replace(template, column -> waitIn(":n", column)));
                        queries.bind(0);
                        try (RecordCursorFactory factory = queries.compile(QueryEngine.BATCH, sql)) {
                            for (int row : queries.testedRows) {
                                queries.check(sql + " in row " + row, () -> {
                                    queries.bind(row);
                                    queries.commit();
                                    final Failure failure = queries.outcome(QueryEngine.BATCH, factory).failure;
                                    Assert.assertNotNull(failure);
                                    Assert.assertEquals(expected.failure.message, failure.message);
                                    Assert.assertTrue(failure.toString(), sql.startsWith("CASE WHEN x > 15", failure.position));
                                });
                            }
                        }
                        final String unread = "SELECT count(*) FROM (SELECT x FROM (" + plain(template) + "))";
                        queries.check(unread, () -> Assert.assertEquals(
                                List.of(Integer.toString(expectedRowCount(shape, queries.rowCount))),
                                queries.rows(QueryEngine.BATCH, unread)
                        ));
                    }
                }
            }
        });
    }

    @Test
    public void testResumesAfterAWait() throws Exception {
        assertOnDrivers(1, WindowInputTest::assertWaits);
    }

    @Test
    public void testRowThatWaitsDrawsOnce() throws Exception {
        assertOnDrivers(1, WindowInputTest::assertDrawsAroundAWait);
    }

    /**
     * Infinity, NaN and the zeros of both signs, which arithmetic and comparisons treat each in a way of their own.
     */
    @Test
    public void testSpecialValues() throws Exception {
        assertOnDrivers(1, queries -> {
            // Exact special-value semantics on deterministic runtime +/-Infinity, NULL, -0.0, 0.0 rows.
            // In QuestDB, non-finite DOUBLE values (NaN, +Infinity, -Infinity) are treated as NULL by window
            // aggregates while -0.0 and 0.0 are finite and distinct in max/min ordering.
            final String specialExact = """
                    (
                        SELECT x, (x * 1_000_000L)::TIMESTAMP ts,
                            CASE x
                                WHEN 1 THEN -x * 1e308 * 10.0
                                WHEN 2 THEN NULL
                                WHEN 3 THEN -0.0
                                WHEN 4 THEN 0.0
                                WHEN 5 THEN 1.5
                                ELSE x * 1e308 * 10.0
                            END v
                        FROM long_sequence(6)
                    ) TIMESTAMP(ts)
                    """;
            Assert.assertEquals(
                    List.of("1\tnull", "2\tnull", "3\t-0.0", "4\t-0.0", "5\t-0.0", "6\t-0.0"),
                    queries.rows(QueryEngine.BATCH, "SELECT x, min(v) OVER (ORDER BY ts) FROM " + specialExact)
            );
            Assert.assertEquals(
                    List.of("1\tnull", "2\tnull", "3\t-0.0", "4\t0.0", "5\t1.5", "6\t1.5"),
                    queries.rows(QueryEngine.BATCH, "SELECT x, max(v) OVER (ORDER BY ts) FROM " + specialExact)
            );
            Assert.assertEquals(
                    List.of("1\tnull", "2\tnull", "3\t0.0", "4\t0.0", "5\t1.5", "6\t1.5"),
                    queries.rows(QueryEngine.BATCH, "SELECT x, sum(v) OVER (ORDER BY ts) FROM " + specialExact)
            );
            Assert.assertEquals(
                    List.of("1\t0", "2\t0", "3\t1", "4\t2", "5\t3", "6\t3"),
                    queries.rows(QueryEngine.BATCH, "SELECT x, count(v) OVER (ORDER BY ts) FROM " + specialExact)
            );

            // Sweep every supported (shape, frame, call) over Infinity/-Infinity/NULL and signed zeros:
            // must complete cleanly with exact row count and deterministic output across two runs.
            for (String values : new String[]{"1e308 * 10.0, -1e308 * 10.0, NULL, 1.5, -2.5", ZEROS}) {
                final String[] value = values.split(", ");
                final StringBuilder column = new StringBuilder("CASE (x * 7 % 23) % 5");
                for (int i = 0; i < value.length; i++) {
                    column.append(" WHEN ").append(i).append(" THEN ").append(value[i]);
                }
                column.append(" END");
                queries.execute("CREATE TABLE special AS (SELECT x, ts, k, g, i, j, e, f, t, u, c, e8, e16, e32, e64, e128, e256, "
                        + column + " v, " + column.toString().replace("x * 7", "x * 11") + " w FROM d) TIMESTAMP(ts)");
                for (Shape shape : queries.shapes) {
                    final int expectedCount = expectedRowCount(shape, queries.rowCount);
                    for (String frame : queries.frames) {
                        for (String call : queries.supported(shape, frame)) {
                            if (call.contains("{v}")) {
                                final String sql = plain(template("special", List.of(call), shape, frame));
                                queries.check(values + ' ' + sql, () -> {
                                    try (RecordCursorFactory factory = queries.compile(QueryEngine.BATCH, sql)) {
                                        final List<String> pass1 = queries.rows(QueryEngine.BATCH, factory);
                                        final List<String> pass2 = queries.rows(QueryEngine.BATCH, factory);
                                        Assert.assertEquals(expectedCount, pass1.size());
                                        Assert.assertEquals(pass1, pass2);
                                    }
                                });
                            }
                        }
                    }
                }
                queries.execute("DROP TABLE special");
            }
        });
    }

    @Test
    public void testSupportedFramesAndRejection() throws Exception {
        assertOnDrivers(1, queries -> {
            for (Shape shape : queries.shapes) {
                final int expectedCount = expectedRowCount(shape, queries.rowCount);
                for (String frame : queries.frames) {
                    final int failuresBefore = queries.failures.size();
                    final List<String> supportedForKey = new ArrayList<>();
                    for (String call : CALLS) {
                        final String sql = plain(template("d", List.of(call), shape, frame));
                        queries.check(sql, () -> {
                            final Outcome outcome = queries.outcome(QueryEngine.BATCH, sql);
                            if (isBatchExtendedFrame(call, shape, frame)) {
                                Assert.assertNull("expected extended frame to succeed: " + sql, outcome.failure);
                                Assert.assertNotNull(sql, outcome.rows);
                                Assert.assertEquals(expectedCount, outcome.rows.size());
                                supportedForKey.add(call);
                            } else if (outcome.failure == null) {
                                Assert.assertNotNull(sql, outcome.rows);
                                Assert.assertEquals(expectedCount, outcome.rows.size());
                                supportedForKey.add(call);
                            } else {
                                Assert.assertFalse("empty error message for " + sql, outcome.failure.message.isEmpty());
                            }
                        });
                    }
                    if (queries.failures.size() == failuresBefore) {
                        SUPPORTED_CALLS.putIfAbsent(new SupportedKey(shape, frame), List.copyOf(supportedForKey));
                    }
                }
            }
            // Explicit negative checks for invalid frame / window combinations.
            for (String invalidSql : new String[]{
                    "SELECT x, sum(v) OVER (ORDER BY ts ROWS -1 PRECEDING) FROM d",
                    "SELECT x, avg(v, 'alpha', 0.5) OVER (PARTITION BY k) FROM d",
                    "SELECT x, percentile_cont(v, 0.3) OVER (ORDER BY ts) FROM d",
                    "SELECT x, sum(v) OVER (ORDER BY c RANGE 3 PRECEDING) FROM d",
            }) {
                final Outcome outcome = queries.outcome(QueryEngine.BATCH, invalidSql);
                Assert.assertNotNull("expected SQL rejection for " + invalidSql, outcome.failure);
            }
        });
    }

    private static void assertFailures(Queries queries) throws Exception {
        for (Shape shape : queries.shapes) {
            for (String frame : queries.frames) {
                final List<String> calls = queries.supported(shape, frame);
                for (Input input : Input.values()) {
                    final List<String> readers = input.readersOf(calls, shape);
                    if (readers.isEmpty()) {
                        continue;
                    }
                    for (String reader : queries.readers) {
                        assertFailuresOf(queries, readers, shape, frame, reader, input, null, null);
                    }
                    if (queries.readers == READERS && (frame.equals(RUNNING) || frame.equals(WHOLE))) {
                        // the frame does not matter to what happens below the window
                        for (Input other : Input.values()) {
                            if (other != input && !other.readersOf(readers, shape).isEmpty()) {
                                assertFailuresOf(queries, readers, shape, frame, "$", input, null, other);
                                assertFailuresOf(queries, readers, shape, frame, "$", input, other, null);
                            }
                        }
                    }
                }
            }
        }
    }

    /**
     * Checks each call alone, where no other call needs the value that fails.
     */
    private static void assertFailuresOfEachCall(Queries queries) throws Exception {
        for (Shape shape : queries.shapes) {
            if (!shape.rows.equals("$")) {
                continue;
            }
            for (String frame : queries.frames) {
                final List<String> calls = queries.supported(shape, frame);
                if (calls.isEmpty()) {
                    continue;
                }
                final List<String> allExpected = queries.plainRows(plain(template("d", calls, shape, frame)));
                final Map<String, List<String>> expectedByCall = projectSingleCallRows(calls, allExpected);
                for (Input input : new Input[]{Input.KEY, Input.ORDER, Input.SECOND, Input.VALUE}) {
                    for (String call : input.readersOf(calls, shape)) {
                        assertFailuresOf(queries, List.of(call), shape, frame, "$", input, null, null, expectedByCall.get(call));
                    }
                }
            }
        }
    }

    private static Map<String, List<String>> projectSingleCallRows(List<String> calls, List<String> allRows) {
        final Map<String, List<String>> byCall = new HashMap<>(calls.size() * 2);
        final int rowCount = allRows.size();
        final String[][] splitRows = new String[rowCount][];
        for (int r = 0; r < rowCount; r++) {
            splitRows[r] = allRows.get(r).split("\t", -1);
        }
        for (int c = 0, n = calls.size(); c < n; c++) {
            final List<String> projected = new ArrayList<>(rowCount);
            for (int r = 0; r < rowCount; r++) {
                final String[] cells = splitRows[r];
                projected.add(cells[0] + '\t' + cells[1] + '\t' + cells[2 + c]);
            }
            byCall.put(calls.get(c), projected);
        }
        return byCall;
    }

    /**
     * Checks the executions of one factory whose {@code input} fails in one row after another. In the row before it
     * {@code failing} fails too and {@code waiting} waits, if they are not null. If the query succeeds without failing,
     * replacing that row's value with extreme values must leave the output unchanged (proving no result depended on it).
     */
    private static void assertFailuresOf(
            Queries queries,
            List<String> calls,
            Shape shape,
            String frame,
            String reader,
            Input input,
            @Nullable Input failing,
            @Nullable Input waiting
    ) throws Exception {
        assertFailuresOf(queries, calls, shape, frame, reader, input, failing, waiting, null);
    }

    private static void assertFailuresOf(
            Queries queries,
            List<String> calls,
            Shape shape,
            String frame,
            String reader,
            Input input,
            @Nullable Input failing,
            @Nullable Input waiting,
            @Nullable List<String> precomputedExpected
    ) throws Exception {
        final String template = reader.replace("$", template("d", calls, shape, frame));
        final List<String> expected = precomputedExpected != null ? precomputedExpected : queries.plainRows(plain(template));
        final String badValue = "('" + BAD_VALUE + "' || x || '!')::DECIMAL(30, 2)";
        final String badTemplate = inRow(template, input, failing, badValue);
        final String reference = plain(badTemplate);
        final String sql = waiting == null ? reference : plain(waiting.replace(badTemplate, column -> waitIn(":n - 1", column)));
        final long[] probeValues = {Numbers.LONG_NULL, 1_000_003L, -1_000_003L};
        RecordCursorFactory probeFactory = null;
        final boolean[] cachedRefFailed = waiting != null ? queries.failurePresenceBySql.get(reference) : null;
        final boolean[] recordedFailed = waiting == null ? new boolean[queries.testedRows.length] : null;
        queries.bind(0);
        queries.bindProbe(0);
        try (
                RecordCursorFactory referenceFactory = waiting == null || cachedRefFailed != null ? null : queries.compile(QueryEngine.BATCH, reference);
                RecordCursorFactory factory = queries.compile(QueryEngine.BATCH, sql)
        ) {
            final RecordCursorFactory[] probeHolder = {null};
            try {
                for (int r = 0; r < queries.testedRows.length; r++) {
                    final int rowIndex = r;
                    final int row = queries.testedRows[r];
                    queries.check(sql + " in row " + row, () -> {
                        queries.bind(row);
                        if (waiting != null) {
                            queries.commit();
                        }
                        final Outcome outcome = queries.outcome(QueryEngine.BATCH, factory);
                        if (recordedFailed != null) {
                            recordedFailed[rowIndex] = outcome.failure != null;
                        }
                        if (cachedRefFailed != null) {
                            Assert.assertEquals("wait changed failure presence", cachedRefFailed[rowIndex], outcome.failure != null);
                        } else if (referenceFactory != null) {
                            final Outcome refOutcome = queries.outcome(QueryEngine.BATCH, referenceFactory);
                            Assert.assertEquals("wait changed failure presence", refOutcome.failure != null, outcome.failure != null);
                        }
                        if (outcome.failure != null) {
                            final boolean rowFilteredOut = shape.rows.contains("x % 4 <> 1")
                                    && row % 4 == 1
                                    && (failing == null || (row - 1) % 4 == 1);
                            Assert.assertFalse("filtered-out row must not fail: " + outcome.failure, rowFilteredOut);
                            final String message = outcome.failure.message;
                            Assert.assertTrue(message, message.contains(BAD_VALUE + row + "!")
                                    || failing != null && message.contains(BAD_VALUE + (row - 1) + "!"));
                            Assert.assertTrue(outcome.failure.toString(), sql.startsWith("|| '!')::DECIMAL", outcome.failure.position));
                            return;
                        }
                        assertRows(calls, expected, outcome.rows);
                        if (probeHolder[0] == null) {
                            probeHolder[0] = queries.compile(QueryEngine.BATCH, plain(inRow(template, input, failing, ":p")));
                        }
                        for (long probe : probeValues) {
                            // no result needs the value
                            queries.bindProbe(probe);
                            assertRows(calls, expected, queries.rows(QueryEngine.BATCH, probeHolder[0]));
                        }
                    });
                }
                if (recordedFailed != null) {
                    queries.failurePresenceBySql.put(reference, recordedFailed);
                }
                queries.check(sql + " after the failures", () -> {
                    queries.bind(0);
                    assertRows(calls, expected, queries.rows(QueryEngine.BATCH, factory));
                });
            } finally {
                probeFactory = probeHolder[0];
            }
        } finally {
            Misc.free(probeFactory);
        }
    }

    private static void assertInputsOncePerRow(Queries queries) throws Exception {
        final String draw = "(CASE WHEN txid_current() > 0 THEN rnd_int(0, 4, 2) END)";
        for (Shape shape : queries.shapes) {
            // the draws of the rows, a column of a table in the order of the input of the window
            queries.execute("CREATE TABLE drawn AS (SELECT *, rnd_int(0, 4, 2) r FROM " + shape.rows.replace("$", "d") + ")" + (shape.isTimed ? " TIMESTAMP(ts)" : ""));
            final Shape stored = new Shape("$", shape.key, shape.order, shape.isTimed);
            for (String frame : queries.frames) {
                final List<String> calls = queries.supported(shape, frame);
                for (Input input : Input.values()) {
                    final List<String> readers = input.readersOf(calls, shape);
                    if (readers.isEmpty()) {
                        continue;
                    }
                    // Materialized column `r` in `drawn` is deterministic across calls, so compute all
                    // reference columns in one SELECT and slice per single call while keeping each
                    // tested window query single-call.
                    final List<String> batchedExpected = queries.rows(
                            QueryEngine.BATCH,
                            plain(input.replace(template("drawn", readers, stored, frame), column -> "r" + castOf(column)))
                    );
                    final Map<String, List<String>> expectedByCall = projectSingleCallRows(readers, batchedExpected);
                    for (String call : readers) {
                        queries.assertDrawsExpected(
                                plain(input.replace(template("d", List.of(call), shape, frame), column -> draw + castOf(column))),
                                expectedByCall.get(call),
                                List.of(call)
                        );
                    }
                }
                if (!calls.isEmpty()) {
                    // one draw per row for all calls over a named window
                    if (!shape.key.isEmpty()) {
                        queries.assertDraws(
                                plain(Input.KEY.replace(namedTemplate("d", calls, shape, frame), _ -> draw)),
                                plain(Input.KEY.replace(namedTemplate("drawn", calls, stored, frame), _ -> "r")),
                                calls
                        );
                    }
                    // and for a value, a key, an order and a column of the result
                    String everywhere = template("$", calls, stored, frame);
                    for (Input input : Input.values()) {
                        everywhere = input.replace(everywhere, column -> "q" + castOf(column));
                    }
                    queries.assertDraws(
                            everywhere.replace("$", "(SELECT *, " + draw + " q FROM " + shape.rows.replace("$", "d") + ")"),
                            everywhere.replace("$", "(SELECT *, r q FROM drawn)"),
                            calls
                    );
                }
            }
            queries.execute("DROP TABLE drawn");
        }
    }

    /**
     * Draws a number for each input of each call, in the order in which the query names them.
     */
    private static void assertManyInputsOncePerRow(Queries queries) throws Exception {
        for (Shape shape : queries.shapes) {
            for (String frame : queries.frames) {
                final List<String> calls = queries.callsOfAllInputs(shape, frame);
                if (!calls.isEmpty()) {
                    assertManyInputsOncePerRow(queries, calls, shape, frame, -1);
                }
            }
        }
    }

    /**
     * Compares the results of {@code calls} with those over a table whose columns r0, r1 and so on hold the numbers that
     * their inputs draw. The input {@code waiting} draws one more in a row, waits there, and then draws its own.
     */
    private static void assertManyInputsOncePerRow(Queries queries, List<String> calls, Shape shape, String frame, int waiting) throws Exception {
        final String draw = "rnd_int(0, 4, 2)";
        final String waitingDraw = "(CASE WHEN x <> " + WAITING_ROW + " OR (rnd_int(0, 9, 0) >= 0 AND $) THEN " + draw + " END)";
        final String template = template("$", calls, shape, frame);
        final StringBuilder draws = new StringBuilder();
        final int[] count = {0};
        final String reference = INPUT.matcher(template).replaceAll(input -> {
            draws.append(", ").append(count[0] == waiting ? waitingDraw.replace("$", "true") : draw).append(" r").append(count[0]);
            return "r" + count[0]++ + castOf(input.group(1));
        });
        count[0] = 0;
        final String sql = INPUT.matcher(template).replaceAll(input ->
                (count[0]++ == waiting ? waitingDraw.replace("$", "wait_wal_table('observed')") : draw) + castOf(input.group(1)));
        final int drawCount = count[0];
        final String drawnTable = queries.prepareDrawnTable(shape.isTimed, drawCount);
        final StringBuilder insertCols = new StringBuilder("x, ts, c, g, e8, e16, e32, e64, e128, e256");
        for (int i = 0; i < drawCount; i++) {
            insertCols.append(", r").append(i);
        }
        queries.execute("INSERT INTO " + drawnTable + " (" + insertCols + ") SELECT x, ts, c, g, e8, e16, e32, e64, e128, e256"
                + draws + " FROM " + shape.rows.replace("$", "d"));
        final long nextDraw = queries.context.getRandom().nextLong();
        final String drawnRows = new Shape("$", shape.key, shape.order, shape.isTimed).source(drawnTable);
        final List<String> expected = queries.rows(QueryEngine.BATCH, plain(reference.replace(shape.source("$"), drawnRows)));
        final String query = plain(sql.replace(shape.source("$"), shape.source("d")));
        try (RecordCursorFactory factory = queries.compile(QueryEngine.BATCH, query)) {
            queries.check(query, () -> {
                final long waitCount = queries.commits.getWaiterRegistrationCount();
                if (waiting >= 0) {
                    queries.commit();
                    queries.cancelAtTheWait(factory);
                }
                final Rnd random = new Rnd(SEED, SEED);
                queries.context.setRandom(random);
                assertRows(calls, expected, queries.rows(QueryEngine.BATCH, factory));
                Assert.assertEquals("no wait", waiting >= 0, queries.commits.getWaiterRegistrationCount() > waitCount);
                Assert.assertEquals("the next number", nextDraw, random.nextLong());
            });
        }
    }

    private static void assertOnDrivers(int drivers, Check check) throws Exception {
        assertOnDrivers(drivers, ROWS, check);
    }

    private static void assertOnDrivers(int drivers, int rowCount, Check check) throws Exception {
        setProperty(PropertyKey.LOG_SQL_QUERY_PROGRESS_EXE, "false");
        // a driver takes a few rows at a time
        final int frameRows = rowCount == ROWS ? 5 : 1_000;
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 1);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, frameRows);
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MIN_ROWS, 1);
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MAX_ROWS, frameRows);
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = drivers == 1 ? null : new TestWorkerPool("window-input", drivers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, drivers) {
                @Override
                public boolean shouldLogSql() {
                    return false;
                }
            }.with(
                    engine.getConfiguration().getFactoryProvider().getSecurityContextFactory().getRootContext(),
                    new BindVariableServiceImpl(configuration)
            )) {
                if (pool != null) {
                    TestUtils.setupWorkerPool(pool, engine);
                    pool.start(LOG);
                }
                engine.getBatchTestHooks().setSmallDataShared(true);
                execute("CREATE TABLE observed (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        CREATE TABLE d AS (SELECT x, ((x - 1) / 2)::TIMESTAMP ts, CASE WHEN x % 7 > 0 THEN (x % 3)::INT END k, (x * 7 % $)::INT g,
                        CASE WHEN x % 5 > 0 THEN (x * 11 % 17) / 4.0 END v, CASE WHEN x % 6 > 0 THEN (x * 5 % 13) / 2.0 END w,
                        CASE WHEN x % 5 > 0 THEN x * 13 % 19 END i, x * 17 % 23 j,
                        CASE WHEN x % 4 > 0 THEN x * 13 % 19 - 7 END::DECIMAL(30, 2) e, x::DECIMAL(30, 2) f,
                        CASE WHEN x % 5 > 0 THEN x * 13 % 19 END::TIMESTAMP t, x::TIMESTAMP u, ('c' || x)::VARCHAR c,
                        (x % 3)::DECIMAL(2, 0) e8, (x % 5)::DECIMAL(4, 1) e16, (x % 7)::DECIMAL(9, 2) e32, (x % 11)::DECIMAL(18, 2) e64,
                        (x % 13)::DECIMAL(38, 2) e128, (x % 17)::DECIMAL(70, 2) e256
                        FROM long_sequence($)) TIMESTAMP(ts)""".replace("$", Integer.toString(rowCount)));
                try (Queries queries = new Queries(context, drivers, rowCount)) {
                    check.run(queries);
                    Assert.assertEquals("", String.join("\n\n", queries.failures));
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
                if (pool != null) {
                    pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
                }
            }
        });
    }

    /**
     * Compares rows of x, c and the results of {@code calls}, and accepts other last digits of a {@link #STATISTIC}.
     */
    private static void assertRows(List<String> calls, List<String> expected, List<String> actual) {
        if (expected.equals(actual)) {
            return;
        }
        if (expected.size() != actual.size()) {
            Assert.assertEquals(String.join("\n", expected), String.join("\n", actual));
        }
        for (int i = 0, n = expected.size(); i < n; i++) {
            final String[] expectedCells = expected.get(i).split("\t", -1);
            final String[] cells = actual.get(i).split("\t", -1);
            Assert.assertEquals(expectedCells.length, cells.length);
            for (int j = 0; j < cells.length; j++) {
                final String cell = (j > 1 ? calls.get(j - 2) : "column " + j) + " of row " + i;
                final boolean isStatistic = j > 1 && STATISTIC.matcher(calls.get(j - 2)).matches();
                if (isStatistic && !expectedCells[j].equals("null") && !cells[j].equals("null")) {
                    final double value = Double.parseDouble(expectedCells[j]);
                    Assert.assertEquals(cell, value, Double.parseDouble(cells[j]), Math.max(1e-9 * Math.abs(value), 1e-12));
                } else {
                    Assert.assertEquals(cell, expectedCells[j], cells[j]);
                }
            }
        }
    }

    private static void assertWaits(Queries queries) throws Exception {
        for (Shape shape : queries.shapes) {
            for (String frame : queries.frames) {
                final List<String> calls = queries.supported(shape, frame);
                for (Input input : Input.values()) {
                    final List<String> readers = input.readersOf(calls, shape);
                    if (!readers.isEmpty()) {
                        assertWaitsOf(queries, readers, shape, frame, input);
                    }
                }
            }
        }
    }

    /**
     * Checks the executions of one factory whose {@code input} waits in one row after another, one that is cancelled there
     * and one that resumes, and at last an execution without a wait.
     */
    private static void assertWaitsOf(Queries queries, List<String> calls, Shape shape, String frame, Input input) throws Exception {
        final String template = template("d", calls, shape, frame);
        final List<String> expected = queries.plainRows(plain(template));
        final String sql = plain(input.replace(template, column -> waitIn(":n", column)));
        queries.bind(0);
        try (RecordCursorFactory factory = queries.compile(QueryEngine.BATCH, sql)) {
            for (int row : queries.testedRows) {
                queries.check(sql + " in row " + row, () -> {
                    queries.bind(row);
                    queries.commit();
                    queries.cancelAtTheWait(factory);
                    final long waitCount = queries.commits.getWaiterRegistrationCount();
                    assertRows(calls, expected, queries.rows(QueryEngine.BATCH, factory));
                    // one shape filters the first row out
                    Assert.assertTrue("no wait", row == 1 || queries.commits.getWaiterRegistrationCount() > waitCount);
                });
            }
            queries.check(sql + " without a wait", () -> assertRows(calls, expected, queries.rows(QueryEngine.BATCH, factory)));
        }
    }

    /**
     * Checks that a row that waits keeps the numbers that it drew, also after an execution that was cancelled there.
     */
    private static void assertDrawsAroundAWait(Queries queries) throws Exception {
        for (Shape shape : queries.shapes) {
            for (String frame : FRAMES_OF_DRIVERS) {
                final List<String> calls = queries.callsOfAllInputs(shape, frame);
                if (calls.isEmpty()) {
                    continue;
                }
                final int inputCount = (int) INPUT.matcher(template("d", calls, shape, frame)).results().count();
                for (int waiting : new int[]{0, inputCount / 2, inputCount - 1}) {
                    assertManyInputsOncePerRow(queries, calls, shape, frame, waiting);
                }
            }
        }
    }

    private static void assertWaitsAndFailures(Queries queries) throws Exception {
        assertWaits(queries);
        assertFailures(queries);
    }

    private static String castOf(String column) {
        return switch (column) {
            case "c" -> "::VARCHAR";
            case "e", "f" -> "::DECIMAL(30, 2)";
            case "g", "k" -> "::INT";
            case "i", "j" -> "::LONG";
            case "t", "u" -> "::LONG::TIMESTAMP";
            case "v", "w" -> "::DOUBLE";
            default -> throw new AssertionError(column);
        };
    }

    /**
     * Replaces {@code input} in the row {@code :n} and {@code before}, if any, in the row before it with {@code value}.
     */
    private static String inRow(String template, Input input, @Nullable Input before, String value) {
        final String replaced = input.replace(template, column -> "CASE WHEN x = :n THEN " + value + castOf(column) + " ELSE " + column + " END");
        return before == null ? replaced
                : before.replace(replaced, column -> "CASE WHEN x = :n - 1 THEN " + value + castOf(column) + " ELSE " + column + " END");
    }

    private static boolean isBatchExtendedFrame(String call, Shape shape, String frame) {
        if (!isRowsFrameCall(call)) {
            return false;
        }
        return frame.equals("ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING")
                || frame.equals("ROWS BETWEEN 1 FOLLOWING AND 3 FOLLOWING")
                || frame.equals("ROWS BETWEEN 3 FOLLOWING AND 1 FOLLOWING")
                || frame.equals("RANGE CURRENT ROW") && !shape.order.isEmpty() && (!shape.isTimed || !shape.order.equals("ts"));
    }

    private static boolean isRowsFrameCall(String call) {
        if (call.startsWith("avg(")) {
            return !call.contains("'alpha'") && !call.contains("'period'");
        }
        return call.startsWith("corr(")
                || call.startsWith("covar_pop(")
                || call.startsWith("covar_samp(")
                || call.startsWith("count(")
                || call.startsWith("first_value(")
                || call.startsWith("ksum(")
                || call.startsWith("last_value(")
                || call.startsWith("max(")
                || call.startsWith("min(")
                || call.startsWith("nth_value(")
                || call.startsWith("stddev_pop(")
                || call.startsWith("stddev_samp(")
                || call.startsWith("sum(")
                || call.startsWith("var_pop(")
                || call.startsWith("var_samp(");
    }

    private static int expectedRowCount(Shape shape, int rowCount) {
        if (shape.rows.contains("x % 4 <> 1")) {
            return rowCount - (rowCount + 3) / 4;
        }
        return rowCount;
    }

    /**
     * The query of {@link #template} with one window that all {@code calls} name.
     */
    private static String namedTemplate(String table, List<String> calls, Shape shape, String frame) {
        final StringBuilder sql = new StringBuilder("SELECT x, {c}");
        for (String call : calls) {
            sql.append(", ").append(call).append(" OVER w");
        }
        return sql.append(" FROM ").append(shape.source(table)).append(" WINDOW w AS (").append(shape.window()).append(frame).append(')').toString();
    }

    /**
     * The query of a template whose inputs, but for those already replaced, are their columns.
     */
    private static String plain(String template) {
        return template.replaceAll("\\{(\\w)}", "$1");
    }

    /**
     * The query of {@code calls} over {@code table}, with its inputs in braces.
     */
    private static String template(String table, List<String> calls, Shape shape, String frame) {
        final StringBuilder sql = new StringBuilder("SELECT x, {c}");
        for (String call : calls) {
            sql.append(", ").append(call).append(" OVER (").append(shape.window()).append(frame).append(')');
        }
        return sql.append(" FROM ").append(shape.source(table)).toString();
    }

    private static String waitIn(String row, String column) {
        return "CASE WHEN x <> " + row + " OR wait_wal_table('observed') THEN " + column + " END";
    }

    /**
     * The inputs of a window, each with the columns of the table that stand for it.
     */
    private enum Input {
        // the column beside the results, the key, the order, the second argument and the first one
        CARRIED("c"), KEY("k"), ORDER("g"), SECOND("fjuw"), VALUE("eitv");

        private final Pattern columns;

        Input(String columns) {
            this.columns = Pattern.compile("\\{([" + columns + "])}");
        }

        List<String> readersOf(List<String> calls, Shape shape) {
            return calls.stream().filter(call -> columns.matcher(template("d", List.of(call), shape, "")).find()).toList();
        }

        String replace(String template, UnaryOperator<String> expression) {
            return columns.matcher(template).replaceAll(match -> Matcher.quoteReplacement(expression.apply(match.group(1))));
        }
    }

    @FunctionalInterface
    private interface Case {
        void run() throws Exception;
    }

    @FunctionalInterface
    private interface Check {
        void run(Queries queries) throws Exception;
    }

    private static final class Queries implements AutoCloseable {
        private final CheckWalTransactionsJob checkWalTransactionsJob;
        private final SeqTxnTracker commits;
        private final SqlExecutionContext context;
        private final Map<String, boolean[]> failurePresenceBySql = new HashMap<>();
        private final List<String> failures = new ArrayList<>();
        private final String[] frames;
        private final Map<String, List<String>> plainRows = new HashMap<>();
        private final String[] readers;
        private final int rowCount;
        private final Shape[] shapes;
        private final int[] testedRows;
        private final ApplyWal2TableJob walApplyJob;
        private final WalWriter observedWriter;
        private int drawnTimedCols = -1;
        private int drawnPlainCols = -1;

        private Queries(SqlExecutionContext context, int drivers, int rowCount) {
            final boolean isSmall = rowCount == ROWS;
            this.rowCount = rowCount;
            this.frames = !isSmall ? new String[]{RUNNING, WHOLE} : drivers == 1 ? FRAMES : FRAMES_OF_DRIVERS;
            this.readers = isSmall ? READERS : new String[]{"$"};
            this.shapes = isSmall ? SHAPES : new Shape[]{STREAMED, STORED};
            // each in another batch; a shape filters the first one out, and a reader the second
            this.testedRows = isSmall ? new int[]{1, 12, ROWS} : new int[]{2_050, rowCount};
            this.context = context;
            final TableToken observedToken = engine.verifyTableName("observed");
            this.commits = engine.getTableSequencerAPI().getTxnTracker(observedToken);
            this.observedWriter = engine.getWalWriter(observedToken);
            this.walApplyJob = new ApplyWal2TableJob(engine, 0);
            this.checkWalTransactionsJob = new CheckWalTransactionsJob(engine);
        }

        @Override
        public void close() {
            Misc.free(observedWriter);
            Misc.free(walApplyJob);
            Misc.free(checkWalTransactionsJob);
        }

        /**
         * Checks that BATCH draws one number per row, which the column r of the {@code reference} holds, or none that is not needed.
         */
        void assertDraws(String sql, String reference, List<String> calls) {
            check(sql, () -> {
                final List<String> expected = rows(QueryEngine.BATCH, reference);
                verifyDraws(sql, expected, calls);
            });
        }

        void assertDrawsExpected(String sql, List<String> expected, List<String> calls) {
            check(sql, () -> verifyDraws(sql, expected, calls));
        }

        private void verifyDraws(String sql, List<String> expected, List<String> calls) throws Exception {
            final Rnd draws = new Rnd(SEED, SEED);
            context.setRandom(draws);
            final long drawCount = TxIDCurrentFunctionFactory.getTxID();
            assertRows(calls, expected, rows(QueryEngine.BATCH, sql));
            if (TxIDCurrentFunctionFactory.getTxID() != drawCount) {
                Assert.assertEquals(expected.size(), TxIDCurrentFunctionFactory.getTxID() - drawCount);
                Assert.assertEquals(nextDrawAfter(expected.size()), draws.nextLong());
            }
        }

        private long nextDrawAfter(int count) throws Exception {
            Long cached = NEXT_DRAW_AFTER_COUNT.get(count);
            if (cached == null) {
                context.setRandom(new Rnd(SEED, SEED));
                rows(QueryEngine.BATCH, "SELECT rnd_int(0, 4, 2) FROM long_sequence(" + count + ")");
                cached = context.getRandom().nextLong();
                NEXT_DRAW_AFTER_COUNT.put(count, cached);
            }
            return cached;
        }

        void bind(long row) throws SqlException {
            context.getBindVariableService().setLong("n", row);
        }

        void bindProbe(long value) throws SqlException {
            context.getBindVariableService().setLong("p", value);
        }

        String prepareDrawnTable(boolean isTimed, int drawCols) throws SqlException {
            final String table = isTimed ? "drawn_timed" : "drawn_plain";
            int current = isTimed ? drawnTimedCols : drawnPlainCols;
            if (current < 0) {
                final int initial = Math.max(drawCols, 200);
                final StringBuilder ddl = new StringBuilder("CREATE TABLE ").append(table)
                        .append(" (x LONG, ts TIMESTAMP, c VARCHAR, g INT, e8 DECIMAL(2, 0), e16 DECIMAL(4, 1), e32 DECIMAL(9, 2), e64 DECIMAL(18, 2), e128 DECIMAL(38, 2), e256 DECIMAL(70, 2)");
                for (int i = 0; i < initial; i++) {
                    ddl.append(", r").append(i).append(" INT");
                }
                ddl.append(')');
                if (isTimed) {
                    ddl.append(" TIMESTAMP(ts)");
                }
                execute(ddl.toString());
                if (isTimed) {
                    drawnTimedCols = initial;
                } else {
                    drawnPlainCols = initial;
                }
            } else {
                execute("TRUNCATE TABLE " + table);
                if (drawCols > current) {
                    final StringBuilder alter = new StringBuilder("ALTER TABLE ").append(table).append(" ADD COLUMN ");
                    for (int i = current; i < drawCols; i++) {
                        if (i > current) {
                            alter.append(", ");
                        }
                        alter.append('r').append(i).append(" INT");
                    }
                    execute(alter.toString());
                    if (isTimed) {
                        drawnTimedCols = drawCols;
                    } else {
                        drawnPlainCols = drawCols;
                    }
                }
            }
            return table;
        }

        /**
         * Cancels an execution where it waits; one that finishes first read no row that waits.
         */
        void cancelAtTheWait(RecordCursorFactory factory) throws Exception {
            final AtomicReference<TaskWait> wait = new AtomicReference<>();
            final TaskWait.Sink previousSink = TaskWait.enter(wait::set);
            final FiberCancellationSignal previousSignal = SuspensionScope.getSupplementalCancellationSignal();
            final long generation = SuspensionScope.getSupplementalCancellationSignalGeneration();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursor cursor = factory.getCursor(context)) {
                final FiberCancellationSignal signal = new FiberCancellationSignal();
                SuspensionScope.enterSupplementalCancellationSignal(signal, signal.getGeneration());
                try {
                    while (cursor.hasNext()) {
                        Assert.assertNotNull(cursor.getRecord());
                    }
                } catch (QueryPendingException e) {
                    Objects.requireNonNull(wait.get()).arm(() -> {
                    });
                    signal.cancel();
                    Assert.assertTrue(Assert.assertThrows(CairoException.class, cursor::hasNext).isCancellation());
                }
            } finally {
                SuspensionScope.enterSupplementalCancellationSignal(previousSignal, generation);
                TaskWait.enter(previousSink);
            }
        }

        /**
         * Runs one case of a test, which goes on after a failure and reports all of them at its end.
         */
        void check(String name, Case test) {
            try {
                test.run();
            } catch (Throwable e) {
                failures.add(name + '\n' + e);
            }
        }

        /**
         * Commits to the table that queries wait for, which applies the commit once {@link #rows} waits.
         */
        void commit() {
            observedWriter.newRow(1).append();
            observedWriter.commit();
        }

        private void drainObserved() {
            walApplyJob.drain(0);
            if (commits.getWriterTxn() < commits.getSeqTxn()) {
                checkWalTransactionsJob.run();
                walApplyJob.drain(0);
            }
        }

        RecordCursorFactory compile(QueryEngine queryEngine, String sql) throws SqlException {
            context.setQueryEngine(queryEngine);
            return engine.select(sql, context);
        }

        void execute(String sql) throws SqlException {
            context.setQueryEngine(QueryEngine.BATCH);
            context.setRandom(new Rnd(SEED, SEED));
            engine.execute(sql, context);
        }

        List<String> plainRows(String sql) throws Exception {
            List<String> rows = plainRows.get(sql);
            if (rows == null) {
                plainRows.put(sql, rows = rows(QueryEngine.BATCH, sql));
            }
            return rows;
        }

        Outcome outcome(QueryEngine queryEngine, String sql) throws Exception {
            return outcome(() -> rows(queryEngine, sql));
        }

        Outcome outcome(QueryEngine queryEngine, RecordCursorFactory factory) throws Exception {
            return outcome(() -> rows(queryEngine, factory));
        }

        List<String> rows(QueryEngine queryEngine, String sql) throws Exception {
            try (RecordCursorFactory factory = compile(queryEngine, sql)) {
                return rows(queryEngine, factory);
            }
        }

        private static Outcome outcome(Callable<List<String>> query) throws Exception {
            try {
                return new Outcome(query.call(), null);
            } catch (Exception e) {
                if (e instanceof FlyweightMessageContainer failure) {
                    return new Outcome(null, new Failure(failure.getFlyweightMessage().toString(), failure.getPosition()));
                }
                throw e;
            }
        }

        /**
         * The rows as text, with the infinities that a {@link CursorPrinter} prints as null.
         */
        List<String> rows(QueryEngine queryEngine, RecordCursorFactory factory) throws Exception {
            final AtomicReference<TaskWait> wait = new AtomicReference<>();
            final TaskWait.Sink previousSink = TaskWait.enter(wait::set);
            long waitCount = commits.getWaiterRegistrationCount();
            final List<String> rows = new ArrayList<>();
            final StringSink row = new StringSink();
            final RecordMetadata metadata = factory.getMetadata();
            context.setQueryEngine(queryEngine);
            try (RecordCursor cursor = factory.getCursor(context)) {
                while (true) {
                    try {
                        if (!cursor.hasNext()) {
                            return rows;
                        }
                    } catch (QueryPendingException e) {
                        final CountDownLatch woken = new CountDownLatch(1);
                        Objects.requireNonNull(wait.getAndSet(null)).arm(woken::countDown);
                        // it ends as the drivers go on, or with the commit that one of them waits for
                        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                        while (woken.getCount() > 0) {
                            if (commits.getWaiterRegistrationCount() > waitCount) {
                                waitCount = commits.getWaiterRegistrationCount();
                                drainObserved();
                                if (woken.getCount() == 0) {
                                    break;
                                }
                            }
                            if (woken.await(100, TimeUnit.MICROSECONDS)) {
                                break;
                            }
                            Assert.assertTrue("the wait does not end", System.nanoTime() < deadline);
                        }
                        continue;
                    }
                    row.clear();
                    for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                        if (i > 0) {
                            row.put('\t');
                        }
                        final double value = ColumnType.isDouble(metadata.getColumnType(i)) ? cursor.getRecord().getDouble(i) : 0;
                        if (Double.isInfinite(value)) {
                            row.put(value > 0 ? "Infinity" : "-Infinity");
                        } else {
                            CursorPrinter.printColumn(cursor.getRecord(), metadata, i, row);
                        }
                    }
                    rows.add(row.toString());
                }
            } finally {
                TaskWait.enter(previousSink);
            }
        }

        /**
         * The calls of {@link #supported} whose results need each of their inputs.
         */
        List<String> callsOfAllInputs(Shape shape, String frame) throws Exception {
            if (frame.contains("BETWEEN 2 PRECEDING AND 5 PRECEDING") || frame.contains("3 FOLLOWING AND 1 FOLLOWING") || frame.equals("ROWS CURRENT ROW")) {
                return List.of();
            }
            final List<String> calls = supported(shape, frame);
            calls.removeIf(call -> call.startsWith("last_value(") || call.contains("rank(") || call.startsWith("cume_dist("));
            return calls;
        }

        /**
         * The calls that BATCH computes over {@code frame} in the window {@code shape}.
         */
        List<String> supported(Shape shape, String frame) throws Exception {
            final SupportedKey key = new SupportedKey(shape, frame);
            List<String> cached = SUPPORTED_CALLS.get(key);
            if (cached == null) {
                final List<String> calls = new ArrayList<>();
                for (String call : CALLS) {
                    if (outcome(QueryEngine.BATCH, plain(template("d", List.of(call), shape, frame))).failure == null) {
                        calls.add(call);
                    }
                }
                cached = List.copyOf(calls);
                SUPPORTED_CALLS.put(key, cached);
            }
            return new ArrayList<>(cached);
        }
    }

    private record SupportedKey(Shape shape, String frame) {
    }

    private record Failure(String message, int position) {
    }

    private record Outcome(@Nullable List<String> rows, @Nullable Failure failure) {
    }

    /**
     * A window over {@code rows}, where $ stands for the table; {@code isTimed}: they have a designated timestamp. An
     * ORDER BY takes columns only, so the input of the order is the column o.
     */
    private record Shape(String rows, String key, String order, boolean isTimed) {
        String source(String table) {
            final String source = rows.replace("$", table);
            return order.startsWith("o") ? "(SELECT *, {g} o FROM " + source + ")" : source;
        }

        String window() {
            return (key.isEmpty() ? "" : "PARTITION BY " + key + ' ') + (order.isEmpty() ? "" : "ORDER BY " + order + ' ');
        }
    }
}
