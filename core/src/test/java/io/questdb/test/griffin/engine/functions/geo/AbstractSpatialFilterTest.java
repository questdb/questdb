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

package io.questdb.test.griffin.engine.functions.geo;

import io.questdb.PropertyKey;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.griffin.engine.functions.test.TestTimestampDriftFactory;
import io.questdb.mp.WorkerPool;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.engine.functions.test.SubQueryWorkerCloneAssert;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;

/**
 * The base of the tests of {@code within_box()}, {@code within_radius()} and {@code geo_within_radius_latlon()}: a
 * worker pool for their parallel filters, the tables those filters scan, and the checks that a sub-query inside a
 * spatial argument runs once per execution and hands its result to every worker clone.
 * <p>
 * A drifting argument is {@code CASE WHEN p.ts > <bound> THEN <value> ELSE <value> END}. In the spatial call the bound
 * is a sub-query over {@code test_timestamp_drift()}, which returns a later bound on every run, and in the plain
 * comparisons of the reference it is the bind variable {@code $1}. A template of arguments writes the bound as
 * {@code %1$s}.
 */
public abstract class AbstractSpatialFilterTest extends AbstractCairoTest {
    // the bound src2 holds, 2024-01-01T02:00:00Z, which the first run of the drifting sub-query returns
    protected static final long DRIFT_BOUND = 1_704_074_400_000_000L;
    protected static final int POINT_ROW_COUNT = 2_000;
    protected static final int WORKER_COUNT = 4;
    private static final String DRIFT_SUB_QUERY = "(SELECT test_timestamp_drift(ts) FROM src2)";
    // executions of one factory: the first two read their rows, the third rewinds mid-stream
    private static final int EXECUTION_COUNT = 3;

    // Creates points and src2 for the tests that hand the state of one compiled filter to another.
    protected static void createDonationTables() throws SqlException {
        execute("CREATE TABLE points (ts TIMESTAMP, x DOUBLE, y DOUBLE, lat DOUBLE, lon DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO points VALUES ('2024-01-01T00:00:00.000000Z', 1.0, 1.0, 1.0, 1.0), ('2024-01-01T03:00:00.000000Z', 2.0, 2.0, 2.0, 2.0)");
        execute("CREATE TABLE src2 (ts TIMESTAMP)");
        execute("INSERT INTO src2 VALUES ('2024-01-01T02:00:00.000000Z')");
    }

    // Creates the tables the queries of the spatial tests read. points holds 2_000 rows 10 seconds apart from
    // 2024-01-01 over six HOUR partitions: k cycles through A, B, C and D, x and y are whole numbers from -99 to 99
    // with a NULL on every 50th and 70th row, lat runs from -90 to 89 and lon from -180 to 179, and s cycles through
    // alpha, beta and gamma. dim maps A and B to grp 1 and C to grp 0, quotes holds 4_000 bids 5 seconds apart, and
    // src2 holds the bound of the drifting sub-query.
    protected static void createPoints(SqlCompiler compiler, SqlExecutionContext ctx) throws SqlException {
        execute(
                compiler,
                "CREATE TABLE points (ts TIMESTAMP, k SYMBOL, x DOUBLE, y DOUBLE, lat DOUBLE, lon DOUBLE, s SYMBOL INDEX) "
                        + "TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL",
                ctx
        );
        execute(
                compiler,
                """
                        INSERT INTO points
                        SELECT timestamp_sequence('2024-01-01', 10_000_000L),
                               CASE x % 4 WHEN 0 THEN 'A' WHEN 1 THEN 'B' WHEN 2 THEN 'C' ELSE 'D' END,
                               CASE WHEN x % 50 = 0 THEN NULL ELSE ((x * 37) % 200) - 100.0 END,
                               CASE WHEN x % 70 = 0 THEN NULL ELSE ((x * 53) % 200) - 100.0 END,
                               ((x * 7) % 180) - 90.0,
                               ((x * 11) % 360) - 180.0,
                               CASE x % 3 WHEN 0 THEN 'alpha' WHEN 1 THEN 'beta' ELSE 'gamma' END
                        FROM long_sequence(2_000)
                        """,
                ctx
        );
        execute(compiler, "CREATE TABLE dim (ts TIMESTAMP, k SYMBOL, grp INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
        execute(
                compiler,
                """
                        INSERT INTO dim VALUES
                            ('2024-01-01T00:00:00.000000Z', 'A', 1),
                            ('2024-01-01T00:00:01.000000Z', 'B', 1),
                            ('2024-01-01T00:00:02.000000Z', 'C', 0)
                        """,
                ctx
        );
        execute(compiler, "CREATE TABLE quotes (ts TIMESTAMP, k SYMBOL, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
        execute(
                compiler,
                """
                        INSERT INTO quotes
                        SELECT timestamp_sequence('2024-01-01', 5_000_000L),
                               CASE x % 4 WHEN 0 THEN 'A' WHEN 1 THEN 'B' WHEN 2 THEN 'C' ELSE 'D' END,
                               x::DOUBLE
                        FROM long_sequence(4_000)
                        """,
                ctx
        );
        execute(compiler, "CREATE TABLE src2 (ts TIMESTAMP)", ctx);
        execute(compiler, "INSERT INTO src2 VALUES ('2024-01-01T02:00:00.000000Z')", ctx);
    }

    // Creates empty points and dim tables, whose columns the stability tests compile filters over.
    protected static void createStabilityTables() throws SqlException {
        execute("CREATE TABLE points (ts TIMESTAMP, k SYMBOL, x DOUBLE, y DOUBLE, lat DOUBLE, lon DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE dim (ts TIMESTAMP, k SYMBOL, grp INT) TIMESTAMP(ts) PARTITION BY DAY");
    }

    // A drifting argument: valueAfter for the rows later than the bound, valueBefore for the others.
    protected static String drifting(String valueAfter, String valueBefore) {
        return "CASE WHEN p.ts > %1$s THEN " + valueAfter + " ELSE " + valueBefore + " END";
    }

    // Returns the filter of the first factory down the tree that has one.
    protected static Function findFilter(RecordCursorFactory factory) {
        while (factory.getFilter() == null) {
            factory = factory.getBaseFactory();
        }
        return factory.getFilter();
    }

    // The rows of a query that selects the given ids.
    protected static String idRows(int... ids) {
        final StringBuilder expected = new StringBuilder("id\n");
        for (int id : ids) {
            expected.append(id).append('\n');
        }
        return expected.toString();
    }

    // The spatial call with the given arguments, whose drifting argument runs the sub-query.
    protected static String spatialCall(String function, String[] args) {
        return function + '(' + String.join(", ", args).formatted(DRIFT_SUB_QUERY) + ')';
    }

    // Asserts that the query, whose spatial call carries a drifting argument, returns the rows of the reference on
    // each of two executions of one factory and runs the sub-query once per execution. $1 binds the bound the
    // sub-query returns on that execution, 02:00 and then 03:00, so a worker clone that ran the sub-query itself would
    // read a later bound than the owner and the reference.
    protected void assertDriftingArgumentRunsOncePerExecution(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            String query,
            String reference
    ) throws Exception {
        TestTimestampDriftFactory.STEP.set(Micros.HOUR_MICROS);
        final BindVariableService bindVariableService = ctx.getBindVariableService();
        bindVariableService.clear();
        bindVariableService.setTimestamp(0, DRIFT_BOUND);
        final StringSink expected = new StringSink();
        try (RecordCursorFactory factory = compiler.compile(query, ctx).getRecordCursorFactory()) {
            // a JIT attempt at compile time may run the sub-query, so count the runs of the executions only
            TestTimestampDriftFactory.OPENS.set(0);
            for (int execution = 0; execution < 2; execution++) {
                bindVariableService.setTimestamp(0, DRIFT_BOUND + execution * Micros.HOUR_MICROS);
                TestUtils.printSql(compiler, ctx, reference, expected);
                try (RecordCursor cursor = factory.getCursor(ctx)) {
                    TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
                }
                Assert.assertEquals(
                        "execution " + execution + " runs the sub-query once: " + query,
                        execution + 1,
                        TestTimestampDriftFactory.OPENS.get()
                );
            }
        }
        bindVariableService.clear();
    }

    // Compiles SELECT * FROM points WHERE <filter> for each case and asserts the end of the name of the class at the
    // root of the filter, whether the filter is stable within a cursor and, unless the case holds null, whether it is
    // stable within an execution.
    protected void assertFilterStability(ObjList<Object[]> cases) throws SqlException {
        for (int i = 0, n = cases.size(); i < n; i++) {
            final Object[] c = cases.getQuick(i);
            final String sql = "SELECT * FROM points WHERE " + c[0];
            try (RecordCursorFactory factory = select(sql)) {
                final Function filter = findFilter(factory);
                Assert.assertTrue(sql + ": " + filter.getClass().getName(), filter.getClass().getName().endsWith((String) c[1]));
                Assert.assertEquals("stable within a cursor: " + sql, c[2], filter.isStableWithinCursor());
                if (c[3] != null) {
                    Assert.assertEquals("stable within an execution: " + sql, c[3], filter.isStableWithinExecution());
                }
            }
        }
    }

    // Opens a cursor of the donor, whose filter runs its drifting sub-query, hands the state of the donor's filter to
    // the receiver's filter, then opens a cursor of the receiver: a receiver of the donor's class inherits the result,
    // one of another class runs its own sub-query. Asserts the classes of both filters and the runs of the sub-query.
    protected void assertOfferStateTo(
            String donorQuery,
            String donorClass,
            String receiverQuery,
            String receiverClass,
            long expectedSubQueryRuns
    ) throws SqlException {
        try (
                RecordCursorFactory donor = select(donorQuery);
                RecordCursorFactory receiver = select(receiverQuery)
        ) {
            final Function donorFilter = findFilter(donor);
            final Function receiverFilter = findFilter(receiver);
            Assert.assertTrue(donorFilter.getClass().getName(), donorFilter.getClass().getName().endsWith(donorClass));
            Assert.assertTrue(receiverFilter.getClass().getName(), receiverFilter.getClass().getName().endsWith(receiverClass));
            // a JIT attempt at compile time may run the sub-query, so count the runs of the cursors only
            TestTimestampDriftFactory.OPENS.set(0);
            try (RecordCursor cursor = donor.getCursor(sqlExecutionContext)) {
                Assert.assertNotNull(cursor);
            }
            Assert.assertEquals("the donor runs its sub-query: " + donorQuery, 1, TestTimestampDriftFactory.OPENS.get());
            donorFilter.offerStateTo(receiverFilter);
            try (RecordCursor cursor = receiver.getCursor(sqlExecutionContext)) {
                Assert.assertNotNull(cursor);
            }
            Assert.assertEquals(
                    "runs of the sub-query: " + donorQuery + " -> " + receiverQuery,
                    expectedSubQueryRuns,
                    TestTimestampDriftFactory.OPENS.get()
            );
        }
    }

    // Asserts that the spatial call over the point columns of pts returns the rows of the expected ids with the
    // bounds passed as bind variables, in a parallel filter, and as the columns of a one-row table of bounds, b0, b1
    // and so on, which the call reads per row.
    protected void assertRuntimeValueClass(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            String function,
            String[] pointArgs,
            Bound[] bounds,
            int... expectedIds
    ) throws Exception {
        final String expected = idRows(expectedIds);
        final StringBuilder binds = new StringBuilder();
        final StringBuilder columns = new StringBuilder();
        final StringBuilder insertBinds = new StringBuilder();
        for (int i = 0; i < bounds.length; i++) {
            binds.append(", $").append(i + 1);
            columns.append(", b.b").append(i);
            insertBinds.append(i > 0 ? ", $" : "$").append(i + 1);
        }
        final BindVariableService bindVariableService = ctx.getBindVariableService();
        bindVariableService.clear();
        for (int i = 0; i < bounds.length; i++) {
            bounds[i].binder().bind(bindVariableService, i);
        }
        assertQuery("SELECT id FROM pts WHERE " + function + '(' + String.join(", ", pointArgs) + binds + ')')
                .withContext(ctx)
                .noLeakCheck()
                .withPlanContaining("Async Filter workers: " + WORKER_COUNT)
                .returns(expected);

        bindVariableService.clear();
        execute(compiler, "TRUNCATE TABLE bnd", ctx);
        for (int i = 0; i < bounds.length; i++) {
            bindVariableService.setDouble(i, bounds[i].value());
        }
        execute(compiler, "INSERT INTO bnd VALUES (" + insertBinds + ')', ctx);
        bindVariableService.clear();
        final StringBuilder pointColumns = new StringBuilder();
        for (String pointArg : pointArgs) {
            pointColumns.append(pointColumns.isEmpty() ? "p." : ", p.").append(pointArg);
        }
        assertQuery("SELECT p.id FROM pts p CROSS JOIN bnd b WHERE " + function + '(' + pointColumns + columns + ')')
                .withContext(ctx)
                .noLeakCheck()
                .noRandomAccess()
                .returns(expected);
    }

    // Asserts that the query returns the rows of the reference and that its plan holds the fragments.
    protected void assertSpatialFilter(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            String query,
            String reference,
            String... planFragments
    ) throws Exception {
        final StringSink expected = new StringSink();
        TestUtils.printSql(compiler, ctx, reference, expected);
        assertQuery(query)
                .withContext(ctx)
                .noLeakCheck()
                .inferRandomAccess()
                .inferTimestamp()
                .sizeMayVary()
                .withPlanContaining(planFragments)
                .returns(expected.toString());
    }

    // Asserts that the spatial call over the point columns of pts returns the rows of the expected ids with the
    // bounds passed as bind variables, in a parallel filter, as constants, which the factory may fold, and as the
    // columns of a one-row table of bounds, which the call reads per row.
    protected void assertValueClass(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            String function,
            String[] pointArgs,
            Bound[] bounds,
            int... expectedIds
    ) throws Exception {
        assertRuntimeValueClass(compiler, ctx, function, pointArgs, bounds, expectedIds);
        final StringBuilder constants = new StringBuilder();
        for (Bound bound : bounds) {
            constants.append(", ").append(bound.constant());
        }
        // an invalid constant bound folds the call into false, whose empty factory supports random access
        assertQuery("SELECT id FROM pts WHERE " + function + '(' + String.join(", ", pointArgs) + constants + ')')
                .withContext(ctx)
                .noLeakCheck()
                .inferRandomAccess()
                .returns(idRows(expectedIds));
    }

    // For each case, asserts that the worker clones of a parallel filter over the spatial call read the result of the
    // sub-query the owner runs, on three executions of one factory whose bounds drift from 02:00 by an hour each, the
    // last one rewound mid-stream. The filter is test_worker_clone() over the spatial call and a value that is 1.0
    // where the plain comparisons pass for the bound $1 holds.
    protected void assertWorkerClonesShareDriftingArgument(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            String function,
            ObjList<DriftingArgumentCase> cases,
            PlainPredicate plainPredicate
    ) throws Exception {
        TestTimestampDriftFactory.STEP.set(Micros.HOUR_MICROS);
        final BindVariableService bindVariableService = ctx.getBindVariableService();
        for (int i = 0, n = cases.size(); i < n; i++) {
            final String[] args = cases.getQuick(i).args();
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, DRIFT_BOUND);
            bindVariableService.setDouble(1, cases.getQuick(i).boundOfSecondBind());
            final String plain = plainPredicate.of(args).formatted("$1");
            final String reference = "SELECT * FROM points p WHERE " + plain;
            final String query = "SELECT * FROM points p WHERE test_worker_clone(" + spatialCall(function, args)
                    + ", CASE WHEN " + plain + " THEN 1.0 ELSE 0.0 END)";
            final StringSink expected = new StringSink();
            SubQueryWorkerCloneAssert.assertClonesShareSubQueryResultOnEachExecution(
                    compiler,
                    ctx,
                    query,
                    WORKER_COUNT + 1,
                    0.5,
                    POINT_ROW_COUNT,
                    TestTimestampDriftFactory.OPENS,
                    EXECUTION_COUNT,
                    execution -> {
                        bindVariableService.setTimestamp(0, DRIFT_BOUND + execution * Micros.HOUR_MICROS);
                        TestUtils.printSql(compiler, ctx, reference, expected);
                        return expected.toString();
                    }
            );
            bindVariableService.clear();
        }
    }

    // Runs the body with a pool of the given number of workers on the engine of the test, page frames of the given
    // number of rows and dev mode on, which the test_* functions need.
    protected void runWithPool(int workerCount, int pageFrameMaxRows, PoolBody body) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, pageFrameMaxRows);
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            try (
                    WorkerPool pool = new TestWorkerPool(workerCount, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine, new BindVariableServiceImpl(configuration), workerCount)
            ) {
                TestUtils.setupWorkerPool(pool, engine);
                pool.start(LOG);
                try {
                    body.run(compiler, ctx);
                } finally {
                    pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
                }
            }
        });
    }

    // Runs the body with four workers and page frames of 100 rows, so each worker filters several frames.
    protected void runWithPool(PoolBody body) throws Exception {
        runWithPool(WORKER_COUNT, 100, body);
    }

    @FunctionalInterface
    protected interface BoundBinder {
        void bind(BindVariableService bindVariableService, int index) throws SqlException;
    }

    @FunctionalInterface
    protected interface PlainPredicate {
        // the predicate the spatial function stands for, written as plain comparisons over the same arguments
        String of(String[] args);
    }

    @FunctionalInterface
    protected interface PoolBody {
        void run(SqlCompiler compiler, SqlExecutionContext ctx) throws Exception;
    }

    /**
     * A bound of a spatial call: the constant that spells it, its DOUBLE value, which the table of bounds stores,
     * and how to bind it.
     */
    protected record Bound(String constant, double value, BoundBinder binder) {

        protected static Bound ofDouble(double value, String constant) {
            return new Bound(constant, value, (bindVariableService, index) -> bindVariableService.setDouble(index, value));
        }

        protected static Bound ofInt(int value, String constant) {
            return new Bound(
                    constant,
                    value == Numbers.INT_NULL ? Double.NaN : value,
                    (bindVariableService, index) -> bindVariableService.setInt(index, value)
            );
        }

        protected static Bound ofLong(long value, String constant) {
            return new Bound(
                    constant,
                    value == Numbers.LONG_NULL ? Double.NaN : value,
                    (bindVariableService, index) -> bindVariableService.setLong(index, value)
            );
        }
    }

    /**
     * The arguments of a spatial call, one of which drifts, and the value of {@code $2}, which a case binds to one of
     * its bounds to keep its box or center from being constant, as the general function needs.
     */
    protected record DriftingArgumentCase(double boundOfSecondBind, String... args) {
    }
}
