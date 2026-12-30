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

package io.questdb.test.griffin.fuzz;

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolConfiguration;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.mp.continuation.FiberTask;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.TestListener;
import io.questdb.test.cairo.fuzz.FailureFileFacade;
import io.questdb.test.griffin.fuzz.clauses.SetOperationClause;
import io.questdb.test.griffin.fuzz.expr.BindContext;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;

import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceArray;

/**
 * Seeded random query fuzzer. Generates 2..3 WAL tables with all supported
 * scalar types plus DECIMAL and DOUBLE arrays, inserts rows that span
 * multiple DAY partitions, then runs a budget of randomly generated
 * SELECT / GROUP BY / SAMPLE BY / LATEST ON / ASOF-LT-SPLICE / HORIZON /
 * WINDOW JOIN / equi-join GROUP BY / set operation / outer join
 * queries and
 * materializes every result row, additionally re-iterating each cursor
 * after {@code toTop()} and cross-checking {@code size()} /
 * {@code calculateSize()} against the materialized row count.
 * <p>
 * Oracle is crash-only: {@link SqlException} is swallowed (legitimate
 * user-facing error); anything else, including {@link CairoException},
 * is recorded as a failure, because a generated SELECT should never leak
 * an internal exception. Failures are collected for the whole run and
 * reported together at the end, so a single invocation surfaces every
 * bug in one go. The driving seeds are printed so a failure can be
 * reproduced deterministically.
 * <p>
 * Budget knobs:
 * <ul>
 *     <li>{@code -Dquestdb.fuzz.queries=N} &mdash; number of queries per
 *         run (default 1,000). Crank up locally when hunting bugs.</li>
 *     <li>{@code -Dquestdb.fuzz.diff.jit=true|false} &mdash; differential
 *         JIT-on/off mode (default true). When enabled, every query is run
 *         twice and the materializations are compared; any divergence is
 *         reported as a failure.</li>
 *     <li>{@code -Dquestdb.fuzz.diff.shadow=true|false} &mdash; differential
 *         storage mode (default true). Each fuzz table has a shadow sibling
 *         that holds identical data with independently random parquet/index
 *         settings; every query is run against both and the materializations
 *         compared. With both diffs enabled, three runs per query are
 *         needed (primary @ JIT-on, primary @ JIT-off, shadow @ JIT-off)
 *         and either divergence axis fails the query.</li>
 *     <li>{@code -Dquestdb.fuzz.verify.cursor=true|false} &mdash; verify
 *         per-cursor self-consistency (default true): every materialization
 *         is re-iterated after {@code toTop()} and must reproduce the same
 *         result set, {@code toTop()} must preserve {@code preComputedStateSize()},
 *         and {@code size()} / {@code calculateSize()} must agree with the
 *         materialized row count. These hold for every cursor, so a violation
 *         is reported as a failure with no skip valves.</li>
 *     <li>{@code -Dquestdb.fuzz.faults=true|false} &mdash; randomly enabled
 *         fault injection (default true). On a fraction of queries
 *         ({@code -Dquestdb.fuzz.fault.pct=N}, default 15) one fault is armed:
 *         a failing filesystem op, a native allocation that trips the RSS
 *         memory limit, or a thrown {@code test_fault()} woven into the query.
 *         The runner then asserts the factory frees its resources on the error
 *         path and that the same query runs cleanly once the fault is removed.
 *         Fault queries bypass the differential oracle. All three fault types
 *         run with parallel SQL execution enabled by default
 *         ({@code -Dquestdb.fuzz.fault.parallel}, default true), so the parallel
 *         filter / GROUP BY / top-K reduce error paths get exercised; pass false
 *         to run them serially. The writer pool is halted for the whole query
 *         loop, so no background job competes with the armed FILE / MALLOC fault
 *         (which would otherwise fire on a background-job file op or trip the
 *         process-global RSS ceiling on a background thread).</li>
 *     <li>{@code -Dquestdb.fuzz.window=true|false} &mdash; generate
 *         window-function shapes ({@code fn(...) OVER (PARTITION BY ...
 *         ORDER BY ts [frame])}) on a fraction of queries (default true).
 *         On by default like fault injection; it currently surfaces
 *         still-unfixed window-function defects, so the run goes red on
 *         the seeds that hit them. The WINDOW band is carved from the
 *         SIMPLE range, so the other shapes' frequencies are unchanged;
 *         pass {@code false} to drop window shapes and exercise the
 *         rest.</li>
 *     <li>{@code -Dquestdb.fuzz.lateston=true|false} &mdash; generate
 *         LATEST ON shapes ({@code ... LATEST ON ts PARTITION BY col[, ...]},
 *         the latest row per partition key) on a fraction of queries
 *         (default true). The LATEST ON band is carved from the SIMPLE
 *         range just below the WINDOW band, so the other shapes' frequencies
 *         are unchanged; pass {@code false} to drop them and give the band
 *         back to SIMPLE. The result is a stable multiset (timestamps are
 *         unique), so the differential oracle compares result sets row for
 *         row across JIT and the indexed-symbol storage shadow. On by
 *         default like window.</li>
 *     <li>{@code -Dquestdb.fuzz.horizonjoin=true|false} and
 *         {@code -Dquestdb.fuzz.windowjoin=true|false} &mdash; generate
 *         HORIZON JOIN (a keyed GROUP BY over offset-shifted ASOF matches)
 *         and WINDOW JOIN (a per-master-row aggregate over a slave time
 *         frame) shapes (both default true). They share the join band with
 *         the ASOF/LT/SPLICE temporal joins, so enabling them splits that
 *         band rather than widening it; with both off the band is
 *         temporal-only. Their WHERE is master-side only, so the FUNCTION
 *         fault is woven there like the other shapes.</li>
 *     <li>{@code -Dquestdb.fuzz.hashjoin=true|false} &mdash; generate
 *         equi-join GROUP BY shapes (an INNER, LEFT, RIGHT or FULL join on one
 *         or two of the shared key columns under a keyed or scalar aggregate),
 *         the shape the fused hash join GROUP BY replaces (default true). Their band is carved from
 *         the GROUP BY range, so the other shapes' frequencies are unchanged;
 *         pass {@code false} to give the band back to GROUP BY.</li>
 *     <li>{@code -Dquestdb.fuzz.setop=true|false} &mdash; generate set
 *         operations whose branches give one column different types, under a
 *         WHERE or JOIN ON over that column (default true). Their band is
 *         carved from the SAMPLE BY range, so the other shapes' frequencies
 *         are unchanged; pass {@code false} to give the band back to SAMPLE
 *         BY.</li>
 *     <li>{@code -Dquestdb.fuzz.diff.fused=true|false} &mdash; run every
 *         equi-join GROUP BY query a second time with the fused hash join
 *         GROUP BY disabled and compare the two materializations (default
 *         true). The JIT, storage and bind axes run the fused plan on both of
 *         their sides, so only this axis sees a fused plan that returns wrong
 *         rows. The run asserts that the fused plan ran on enough of the
 *         comparisons whose query compiled to rule out a planner that has
 *         stopped selecting it.</li>
 *     <li>{@code -Dquestdb.fuzz.diff.stream=true|false} &mdash; run every
 *         query whose plan uses the stream GROUP BY a second time with it
 *         disabled and compare against the hash GROUP BY (default true). Inner
 *         SAMPLE BY subqueries put the stream plan under LATEST ON, joins and
 *         LIMIT. The run asserts that the axis compared at least one query
 *         once SAMPLE BY reaches the sample floor.</li>
 *     <li>{@code -Dquestdb.fuzz.diff.mappage=true|false} &mdash; run every
 *         query once more, and an equi-join GROUP BY query several more times,
 *         with {@code cairo.sql.small.map.page.size} cut to between 8 and 512
 *         bytes, and compare each run with the default-page one (default
 *         true). The tables are too small to grow a map with the
 *         default page, so only this axis runs operators over maps that grow
 *         while they hold cursors and flyweights into them.</li>
 *     <li>{@code -Dquestdb.fuzz.hashjoin.payload=row_ids|copied} &mdash; force
 *         every fused hash join GROUP BY to read its build's payload columns
 *         where they live, or from the copy its build makes (default: neither,
 *         the operator's own rule, which copies over the fuzz tables' equal
 *         row counts unless an interval leaves the probe under half the
 *         build).</li>
 *     <li>{@code -Dquestdb.fuzz.s0=L -Dquestdb.fuzz.s1=L} - replay a
 *         specific seed pair, as printed in the run's "random seeds: ..."
 *         line. Use to reproduce a failure deterministically.</li>
 * </ul>
 * <p>
 * Each query also has a small chance of running with parallel SQL
 * execution disabled (parallel filter, GROUP BY, fused hash join GROUP BY,
 * top-K, parquet read), so
 * the serial code paths get exercised alongside the parallel ones. The
 * coin flip pulls from the seeded rnd, so replaying with the same seeds
 * reproduces the same on/off pattern.
 * <p>
 * On a smaller fraction of queries the runner also generates a
 * bind-variable variant: the same query rewritten with a subset of
 * bindable typed constants replaced by named {@code :bN::TYPE}
 * placeholders, with values supplied through
 * {@code BindVariableService.setStr(name, value)}. The variant runs at
 * JIT-off and (when diff-JIT is enabled) at JIT-on, each compared
 * against the literal form's pivot at the same JIT mode, since the JIT
 * compiler has its own bind-variable handling that doesn't share code
 * with the Java-filter path. Any divergence between the literal and bind
 * paths (bind-time coercion vs constant fold) is reported as a fuzz
 * failure.
 */
public class QueryFuzzTest extends AbstractCairoTest {
    private static final int CONCURRENT_PAGE_FRAME_ROWS = 100;
    private static final long CONCURRENT_STALL_NANOS = 60_000_000_000L;
    // Per-constant chance, in percent, of substituting a bindable literal
    // with a bind variable inside the bind variant.
    private static final int CONSTANT_BIND_PROBABILITY_PCT = 50;
    // Differential queries a shape needs before runFuzz holds it to MIN_ACCEPTED_PCT_PER_SHAPE.
    // Below this count the accepted rate is too noisy to assert on. FuzzConfig's default budget is
    // sized so every shape the run can draw clears this - at the old 100-query default only
    // SAMPLE_BY did, leaving the guard dormant for the other eight shapes. runFuzz logs any shape
    // that still falls short, so a generator that goes rare cannot silently stop being guarded; it
    // is logged rather than asserted because the rarest shape draws ~3.4% of a run, which at the
    // default budget dips under the floor often enough by chance alone to make an assertion flaky.
    // A shape that generated nothing at all is a different case and MIN_QUERIES_FOR_ZERO_GUARD
    // guards it: no budget lifts POSTING off zero, because it needs the run's random schema to
    // carry a posting-indexed SYMBOL.
    private static final int MIN_SHAPE_QUERIES_FOR_ACCEPT_FLOOR = 25;
    // Per-query chance, in percent, of generating a bind-variable variant.
    private static final int QUERY_BIND_PROBABILITY_PCT = 20;
    // Name of the query (SQL) worker pool. Its worker threads are named
    // QUERY_POOL_NAME + '_' + workerId, which the FILE fault's query-execution
    // scope matches to admit reduce workers alongside the test thread.
    private static final String QUERY_POOL_NAME = "fuzzQuery";
    private static final boolean[] SERIAL_FLAGS = new boolean[7];
    // Per-query chance, in percent, of running with parallel SQL execution disabled.
    private static final int SERIAL_PROBABILITY_PCT = 5;

    @Test
    public void testBinomialLowerTail() {
        // Exact rational arithmetic computed the expected values, outside the code under test.
        assertBinomialLowerTail(2.84302880299297e-06, 0, 25);
        assertBinomialLowerTail(5.022684218620914e-05, 1, 25);
        assertBinomialLowerTail(2.7766914642564675e-04, 2, 26);
        assertBinomialLowerTail(1.5917802375868418e-03, 3, 26);
        assertBinomialLowerTail(9.416824245541328e-06, 41, 170);
        assertBinomialLowerTail(1.9811797371565857e-05, 42, 170);
        // The first term, 0.6^2000, underflows a double, and the terms near k carry the tail.
        assertBinomialLowerTail(2.371628584995946e-06, 700, 2_000);
        assertBinomialLowerTail(0.5097100085964106, 800, 2_000);
        Assert.assertEquals(0.0, QueryFuzzDriver.binomialLowerTail(0, 2_000, 0.4), 0.0);
        Assert.assertEquals(1.0, QueryFuzzDriver.binomialLowerTail(26, 26, 0.4), 1e-12);
    }

    @Test
    public void testConcurrentFiberQueryFuzz() throws Exception {
        assertMemoryLeak(() -> {
            final Long s0 = Long.getLong("questdb.fuzz.s0");
            final Long s1 = Long.getLong("questdb.fuzz.s1");
            final Rnd rnd = s0 != null && s1 != null ? TestUtils.generateRandom(LOG, s0, s1) : TestUtils.generateRandom(LOG);
            final FuzzConfig config = FuzzConfig.forConcurrency(rnd);
            final int queryWorkerCount = 1 + rnd.nextInt(2);
            final int ownerWorkerCount = 2 + rnd.nextInt(2);
            final int ownerCount = ownerWorkerCount * (2 + rnd.nextInt(3));
            LOG.info().$("concurrent fuzz config: tables=").$(config.getNumTables())
                    .$(", rows=").$(config.getRowsPerTable())
                    .$(", queries=").$(config.getNumQueries())
                    .$(", queryWorkers=").$(queryWorkerCount)
                    .$(", ownerWorkers=").$(ownerWorkerCount)
                    .$(", owners=").$(ownerCount)
                    .$();
            if (config.getHashJoinPayloadLayout() != null) {
                config.getHashJoinPayloadLayout().apply(node1.getConfigurationOverrides());
            }
            config.getHashJoinBuildMode().applyProperties(node1.getConfigurationOverrides());
            setProperty(PropertyKey.CAIRO_SQL_LATEST_BY_JIT_ENABLED, Boolean.toString(rnd.nextBoolean()));
            // The VARCHAR pages of these tables are too small for the default window size.
            setProperty(PropertyKey.CAIRO_SQL_PARQUET_DECODE_WINDOW_SIZE, 1 + rnd.nextInt(1_000));

            final WorkerPool queryPool = new TestWorkerPool(QUERY_POOL_NAME, queryWorkerCount, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            WorkerPoolUtils.setupQueryJobs(queryPool, engine, true);
            final WorkerPool writerPool = TestWorkerPool.createWithRandomMode(rnd, new WorkerPoolConfiguration() {
                @Override
                public String getPoolName() {
                    return "fuzzWriter";
                }

                @Override
                public int getWorkerCount() {
                    return 2;
                }
            });
            WorkerPoolUtils.setupWriterJobs(writerPool, engine);
            final WorkerPool ownerPool = new TestWorkerPool("fuzzOwner", ownerWorkerCount, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            queryPool.start(LOG);
            writerPool.start(LOG);
            ownerPool.start(LOG);
            final ObjList<SqlExecutionContextImpl> contexts = new ObjList<>();
            try {
                final SqlExecutionContextImpl buildContext = newFuzzContext(queryWorkerCount);
                contexts.add(buildContext);
                final ObjList<FuzzTable> tables = createTables(rnd, config, buildContext);
                engine.releaseInactive();
                writerPool.halt();

                final ObjList<GeneratedQuery> queries = new ObjList<>();
                final boolean[] isSerial = new boolean[config.getNumQueries()];
                for (int q = 0; q < config.getNumQueries(); q++) {
                    final long preGenS0 = rnd.getSeed0();
                    final long preGenS1 = rnd.getSeed1();
                    GeneratedQuery query = generateConcurrentQuery(rnd, tables, null, config);
                    if (rnd.nextInt(100) < QUERY_BIND_PROBABILITY_PCT) {
                        final long bindS0 = rnd.nextLong();
                        final long bindS1 = rnd.nextLong();
                        rnd.reset(preGenS0, preGenS1);
                        final BindContext bindContext = new BindContext(new Rnd(bindS0, bindS1), CONSTANT_BIND_PROBABILITY_PCT);
                        final GeneratedQuery bindForm = generateConcurrentQuery(rnd, tables, bindContext, config);
                        if (bindContext.getBindValues().size() > 0) {
                            query = query.withBind(bindForm.sql(), bindContext.getBindNames(), bindContext.getBindValues());
                        }
                    }
                    queries.add(query);
                    isSerial[q] = rnd.nextInt(100) < SERIAL_PROBABILITY_PCT;
                }

                final CountDownLatch doneLatch = new CountDownLatch(ownerCount);
                final AtomicInteger completedCount = new AtomicInteger();
                final AtomicReferenceArray<String> runningSql = new AtomicReferenceArray<>(ownerCount);
                final AtomicReference<Throwable> ownerError = new AtomicReference<>();
                final ObjList<QueryRunner.Result> failures = new ObjList<>();
                for (int o = 0; o < ownerCount; o++) {
                    final int ownerIndex = o;
                    final SqlExecutionContextImpl context = newFuzzContext(queryWorkerCount);
                    contexts.add(context);
                    context.changePageFrameSizes(CONCURRENT_PAGE_FRAME_ROWS, CONCURRENT_PAGE_FRAME_ROWS);
                    final QueryRunner runner = new QueryRunner(
                            engine,
                            context,
                            config.isDiffJitEnabled(),
                            config.isDiffShadowEnabled(),
                            config.isDiffFusedEnabled(),
                            config.isDiffStreamEnabled(),
                            null,
                            config.isVerifyCursorEnabled(),
                            tables,
                            QUERY_POOL_NAME + '_'
                    );
                    final FiberTask owner = new FiberTask() {
                        // The runtime calls onDone() last on every exit, after onError(), so the
                        // main thread cannot pass the latch before the error is recorded.
                        @Override
                        protected void onDone() {
                            doneLatch.countDown();
                        }

                        @Override
                        protected void onError(Throwable th) {
                            ownerError.compareAndSet(null, th);
                        }

                        @Override
                        protected boolean runStep() {
                            final boolean[] parallelFlags = parallelFlags(context);
                            for (int i = ownerIndex, n = queries.size(); i < n; i += ownerCount) {
                                final GeneratedQuery query = queries.getQuick(i);
                                runningSql.set(ownerIndex, query.sql());
                                final QueryRunner.Result result;
                                if (isSerial[i]) {
                                    setParallelFlags(context, SERIAL_FLAGS);
                                    try {
                                        result = runner.run(query);
                                    } finally {
                                        setParallelFlags(context, parallelFlags);
                                    }
                                } else {
                                    result = runner.run(query);
                                }
                                if (result.isFailed()) {
                                    synchronized (failures) {
                                        failures.add(result);
                                    }
                                }
                                completedCount.incrementAndGet();
                            }
                            runningSql.set(ownerIndex, null);
                            return true;
                        }
                    };
                    Assert.assertSame(LaunchResult.LAUNCHED, ownerPool.getFiberRuntime().launch(owner));
                }

                int lastCompletedCount = -1;
                long lastProgressNanos = System.nanoTime();
                while (!doneLatch.await(100, TimeUnit.MILLISECONDS)) {
                    final int completed = completedCount.get();
                    if (completed != lastCompletedCount) {
                        lastCompletedCount = completed;
                        lastProgressNanos = System.nanoTime();
                    } else if (System.nanoTime() - lastProgressNanos > CONCURRENT_STALL_NANOS) {
                        TestListener.dumpThreadStacks();
                        final StringBuilder running = new StringBuilder();
                        for (int o = 0; o < ownerCount; o++) {
                            final String sql = runningSql.get(o);
                            if (sql != null) {
                                running.append("\n  ").append(sql);
                            }
                        }
                        Assert.fail("concurrent query fuzz stalled after " + completed + " of " + queries.size() + " queries, running:" + running);
                    }
                }
                if (ownerError.get() != null) {
                    throw new AssertionError("query owner failed", ownerError.get());
                }
                Assert.assertEquals("queries completed", queries.size(), completedCount.get());
                if (failures.size() > 0) {
                    throw QueryFuzzDriver.buildFailure(failures);
                }
            } finally {
                haltQuietly(queryPool);
                haltQuietly(ownerPool);
                haltQuietly(writerPool);
                Misc.freeObjList(contexts);
            }
        });
    }

    @Test
    public void testDecimalAggregationOverflowToleratedByOracle() throws Exception {
        // Bug from window-function fuzzing: a sum/avg over a high-precision
        // DECIMAL (Decimal256-backed) whose running total exceeds Decimal256's
        // 256-bit capacity raises a CairoException "... aggregation failed: an
        // overflow occurred". This is a genuine, data-dependent arithmetic limit -
        // the plain group-by sum/avg overflows identically on the same data, and
        // WindowDecimalFunctionTest pins it - so the oracle must treat it as an
        // accepted skip rather than reporting it as an engine defect. Drive the
        // repro queries straight through QueryRunner.run() to exercise the real
        // classification path.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, g SYMBOL, d DECIMAL(76, 3)) TIMESTAMP(ts) PARTITION BY HOUR");
            // 73 integer nines + 3 fractional nines == DECIMAL(76, 3) maximum; two in
            // one partition overflow the Decimal256 accumulator at add time.
            String nearMax = "9".repeat(73) + ".999m";
            execute("INSERT INTO t VALUES " +
                    "('2024-01-01T00:00:00', 'a', " + nearMax + "), " +
                    "('2024-01-01T00:01:00', 'a', " + nearMax + ")");

            QueryRunner runner = new QueryRunner(engine, sqlExecutionContext, false, false, false, false, null, true, new ObjList<>(), null);

            QueryRunner.Result avgResult = runner.run(
                    new GeneratedQuery("SELECT avg(d) OVER (PARTITION BY g ORDER BY ts) c FROM t", true));
            Assert.assertTrue("avg overflow must be tolerated, not failed: "
                    + (avgResult.getFailure() != null ? avgResult.getFailure().getMessage() : ""), avgResult.isSkipped());
            Assert.assertFalse(avgResult.isFailed());

            QueryRunner.Result sumResult = runner.run(
                    new GeneratedQuery("SELECT sum(d) OVER (PARTITION BY g ORDER BY ts) c FROM t", true));
            Assert.assertTrue("sum overflow must be tolerated, not failed: "
                    + (sumResult.getFailure() != null ? sumResult.getFailure().getMessage() : ""), sumResult.isSkipped());
            Assert.assertFalse(sumResult.isFailed());

            // A query that does not overflow still runs to completion: the carve-out
            // is narrow and does not turn a clean run into a skip.
            execute("CREATE TABLE small (ts TIMESTAMP, g SYMBOL, d DECIMAL(18, 2)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("INSERT INTO small VALUES " +
                    "('2024-01-01T00:00:00', 'a', 1.00m), ('2024-01-01T00:01:00', 'a', 2.00m)");
            QueryRunner.Result okResult = runner.run(
                    new GeneratedQuery("SELECT avg(d) OVER (PARTITION BY g ORDER BY ts) c FROM small", true));
            Assert.assertFalse(okResult.isSkipped());
            Assert.assertFalse(okResult.isFailed());
        });
    }

    @Test
    public void testFusedEmptyInnerBuildShortCircuitTolerated() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l (k INT, lk LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE r (k INT, lk LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            // l has more rows than r so the primary fused orientation builds r while the
            // BuildChoice alternate orientation builds l when l's timestamp interval is empty.
            execute("INSERT INTO l SELECT (x % 5)::INT, 100 + x, timestamp_sequence('2024-01-01', 1_000_000L) FROM long_sequence(20)");
            execute("INSERT INTO r SELECT (x % 5)::INT, 100 + x, timestamp_sequence('2024-01-01', 1_000_000L) FROM long_sequence(5)");

            // Queries where the ordinary plan builds r (the smaller table, which throws on its filter)
            // while the fused plan's BuildChoice switches to empty l and skips probing r.
            final String[] divergentQueries = {
                    // Empty l via interval (BuildChoice picks alternate)
                    """
                    SELECT count(), count(r.k)
                    FROM l JOIN r ON l.k = r.k
                    WHERE abs(r.lk)::DECIMAL(2,2) <= 1 AND l.ts IN '2099-01-01'""",
                    // Keyed INNER JOIN with empty build via interval
                    """
                    SELECT l.k, count(), count(r.k)
                    FROM l JOIN r ON l.k = r.k
                    WHERE abs(r.lk)::DECIMAL(2,2) <= 1 AND l.ts IN '2099-01-01'
                    GROUP BY l.k"""
            };
            // Queries where both the fused plan and HashJoinLight build empty r and skip probing l.
            final String[] bothShortCircuitQueries = {
                    // Empty r via interval (BuildChoice picks primary)
                    """
                    SELECT count(), count(r.k)
                    FROM l JOIN r ON l.k = r.k
                    WHERE abs(l.lk)::DECIMAL(2,2) <= 1 AND r.ts IN '2099-01-01'""",
                    // Empty r via build-side filter (no BuildChoice)
                    """
                    SELECT count(), count(r.k)
                    FROM l JOIN r ON l.k = r.k
                    WHERE r.k = -999 AND abs(l.lk)::DECIMAL(2,2) <= 1"""
            };

            final QueryRunner runner = new QueryRunner(
                    engine, sqlExecutionContext,
                    true, false, true, false, null, true, new ObjList<>(), null
            );
            for (String sql : divergentQueries) {
                // Confirm the ordinary plan actually throws ImplicitCastException on this query.
                sqlExecutionContext.setParallelHashJoinGroupByEnabled(false);
                try {
                    try (RecordCursorFactory factory = engine.select(sql, sqlExecutionContext);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            // consume
                        }
                        Assert.fail("ordinary plan must throw ImplicitCastException for: " + sql);
                    } catch (ImplicitCastException expected) {
                        // expected
                    }
                } finally {
                    sqlExecutionContext.setParallelHashJoinGroupByEnabled(true);
                }

                final QueryRunner.Result result = runner.run(
                        new GeneratedQuery(sql, true).withShape(QueryShape.HASH_JOIN_GROUP_BY));
                Assert.assertFalse(
                        "empty INNER fused build short-circuit must be tolerated, not failed: "
                                + (result.getFailure() != null ? result.getFailure().getMessage() : ""),
                        result.isFailed());
            }
            for (String sql : bothShortCircuitQueries) {
                // Both ordinary HashJoinLight and fused short-circuit on empty build r without probing l.
                sqlExecutionContext.setParallelHashJoinGroupByEnabled(false);
                try {
                    assertQuery(sql)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("""
                                    count\tcount1
                                    0\t0
                                    """);
                } finally {
                    sqlExecutionContext.setParallelHashJoinGroupByEnabled(true);
                }

                final QueryRunner.Result result = runner.run(
                        new GeneratedQuery(sql, true).withShape(QueryShape.HASH_JOIN_GROUP_BY));
                Assert.assertFalse(
                        "empty INNER build short-circuit must not fail: "
                                + (result.getFailure() != null ? result.getFailure().getMessage() : ""),
                        result.isFailed());
                Assert.assertFalse("matching empty-build short-circuit must not be skipped", result.isSkipped());
            }
            Assert.assertEquals(divergentQueries.length + bothShortCircuitQueries.length, runner.getFusedAxisRuns());
            Assert.assertEquals(divergentQueries.length + bothShortCircuitQueries.length, runner.getFusedAxisSelected());

            // LEFT JOIN with an empty build (ON-clause filter empties r) must still probe, so both
            // fused and ordinary throw ImplicitCastException on the probe-side filter.
            final String leftJoinSql = """
                    SELECT count(), count(r.k)
                    FROM l LEFT JOIN r ON l.k = r.k AND r.ts IN '2099-01-01'
                    WHERE abs(l.lk)::DECIMAL(2,2) <= 1""";
            try (RecordCursorFactory factory = engine.select(leftJoinSql, sqlExecutionContext);
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                while (cursor.hasNext()) {
                    // consume
                }
                Assert.fail("fused LEFT JOIN must probe even on an empty build");
            } catch (ImplicitCastException expected) {
                // expected
            }
            final QueryRunner.Result leftJoinResult = runner.run(
                    new GeneratedQuery(leftJoinSql, true).withShape(QueryShape.HASH_JOIN_GROUP_BY));
            Assert.assertFalse(
                    "LEFT JOIN where both plans throw ImplicitCastException must not fail: "
                            + (leftJoinResult.getFailure() != null ? leftJoinResult.getFailure().getMessage() : ""),
                    leftJoinResult.isFailed());
        });
    }

    @Test
    public void testFusedFullJoinToleratedOnlyWhenWhereReducesIt() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l (k INT, lk LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE r (k INT, lk LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO l SELECT (x % 5)::INT, 100 + x, timestamp_sequence('2024-01-01', 1_000_000L) FROM long_sequence(20)");
            execute("INSERT INTO r SELECT (x % 7)::INT, 100 + x, timestamp_sequence('2024-01-01', 1_000_000L) FROM long_sequence(10)");
            final QueryRunner runner = new QueryRunner(
                    engine, sqlExecutionContext,
                    true, false, true, false, null, true, new ObjList<>(), null
            );
            final String fullJoin = "SELECT count(), count(r.k) FROM l FULL JOIN r ON l.k = r.k";
            // the WHERE drops the rows that each side NULL-extends, so the fused INNER join runs
            final String reduced = fullJoin + " WHERE l.lk > 100 AND r.lk > 100";
            try (RecordCursorFactory factory = select(reduced)) {
                Assert.assertTrue(QueryRunner.factoryHasFusedHashJoin(factory));
            }
            for (String sql : new String[]{fullJoin, reduced}) {
                final QueryRunner.Result result = runner.run(new GeneratedQuery(sql, true).withShape(QueryShape.HASH_JOIN_GROUP_BY));
                Assert.assertFalse(sql + ": " + (result.getFailure() != null ? result.getFailure().getMessage() : ""), result.isFailed());
                Assert.assertFalse(sql, result.isSkipped());
            }
            // a fused run of a query whose ordinary plan runs a FULL join fails
            final QueryRunner.Outcome fused = QueryRunner.Outcome.ok(0, false, -1, false, false, true, false, false, false, new boolean[0]);
            final QueryRunner.Outcome ordinary = QueryRunner.Outcome.ok(0, false, -1, false, false, false, false, false, true, new boolean[0]);
            final QueryRunner.Result result = runner.runFusedVariant(new GeneratedQuery(fullJoin, true).withShape(QueryShape.HASH_JOIN_GROUP_BY), fused, ordinary);
            Assert.assertTrue(result.isFailed());
            TestUtils.assertContains(result.getFailure().getMessage(), "the fused hash join GROUP BY ran a FULL join");
        });
    }

    @Test
    public void testFusedShareGuard() {
        // A working planner drew 2 fused of 26 completed comparisons on CI, which the old 15% floor
        // failed. Every share at or above the baseline passes.
        Assert.assertFalse(QueryFuzzDriver.isFusedShareImplausible(2, 26));
        Assert.assertFalse(QueryFuzzDriver.isFusedShareImplausible(1, 26));
        Assert.assertFalse(QueryFuzzDriver.isFusedShareImplausible(11, 26));
        Assert.assertFalse(QueryFuzzDriver.isFusedShareImplausible(26, 26));
        // A planner that stops fusing fails at the smallest guarded sample.
        Assert.assertTrue(QueryFuzzDriver.isFusedShareImplausible(0, QueryFuzzDriver.MIN_SHAPE_QUERIES_FOR_ACCEPT_FLOOR));
        Assert.assertFalse(QueryFuzzDriver.isFusedShareImplausible(1, QueryFuzzDriver.MIN_SHAPE_QUERIES_FOR_ACCEPT_FLOOR));
        // A soak's larger sample holds the share to more: 41 of 170 (24%) fails and 42 passes.
        Assert.assertTrue(QueryFuzzDriver.isFusedShareImplausible(41, 170));
        Assert.assertFalse(QueryFuzzDriver.isFusedShareImplausible(42, 170));
    }

    @Test
    public void testFpTolerantRowSetComparison() {
        final boolean[] fpMask = {false, true};
        // Last-digit drift in the FP column, rows in a different order.
        Assert.assertTrue(RowSetDigest.rowsetEqualsWithFpTolerance(
                rows(fpMask, row("a", "1.0"), row("b", "2.0")),
                rows(fpMask, row("b", "2.0000000000000004"), row("a", "1.0000000000000002")),
                fpMask
        ));
        // An exact cell differs.
        Assert.assertFalse(RowSetDigest.rowsetEqualsWithFpTolerance(
                rows(fpMask, row("a", "1.0"), row("b", "2.0")),
                rows(fpMask, row("a", "1.0"), row("c", "2.0")),
                fpMask
        ));
        // The FP cell differs by more than drift.
        Assert.assertFalse(RowSetDigest.rowsetEqualsWithFpTolerance(
                rows(fpMask, row("a", "1.0")),
                rows(fpMask, row("a", "1.5")),
                fpMask
        ));
        // Different row counts.
        Assert.assertFalse(RowSetDigest.rowsetEqualsWithFpTolerance(
                rows(fpMask, row("a", "1.0")),
                rows(fpMask, row("a", "1.0"), row("a", "1.0")),
                fpMask
        ));
        // Rows that share their exact cells pair up by their FP cells, in any order...
        Assert.assertTrue(RowSetDigest.rowsetEqualsWithFpTolerance(
                rows(fpMask, row("a", "1.0"), row("a", "2.0")),
                rows(fpMask, row("a", "2.0000000000000004"), row("a", "1.0000000000000002")),
                fpMask
        ));
        // ...and each row pairs once: two different rows cannot both take the same row.
        Assert.assertFalse(RowSetDigest.rowsetEqualsWithFpTolerance(
                rows(fpMask, row("a", "1.0"), row("a", "2.0")),
                rows(fpMask, row("a", "1.0"), row("a", "1.0")),
                fpMask
        ));
        // A FLOAT drift of 64 FLOAT epsilons passes, one twice that does not.
        Assert.assertTrue(RowSetDigest.rowsetEqualsWithFpTolerance(
                rows(fpMask, row("a", "1000.0")),
                rows(fpMask, row("a", Double.toString(1000.0 * (1 + 64 * Math.ulp(1f))))),
                fpMask
        ));
        Assert.assertFalse(RowSetDigest.rowsetEqualsWithFpTolerance(
                rows(fpMask, row("a", "1000.0")),
                rows(fpMask, row("a", Double.toString(1000.0 * (1 + 128 * Math.ulp(1f))))),
                fpMask
        ));
        // The tolerance scales with the larger value: past 64 FLOAT epsilons of the smaller one.
        final double epsilon = 64 * (double) Math.ulp(1f);
        Assert.assertTrue(RowSetDigest.rowsetEqualsWithFpTolerance(
                rows(fpMask, row("a", "1000.0")),
                rows(fpMask, row("a", Double.toString(1000.0 * (1 + epsilon * (1 + epsilon / 2))))),
                fpMask
        ));
        // Every FP cell of a row must be within the tolerance, not only the one telling rows apart.
        final boolean[] twoFpMask = {true, true};
        Assert.assertFalse(RowSetDigest.rowsetEqualsWithFpTolerance(
                rows(twoFpMask, row("1.0", "10.0"), row("1.0", "20.0"), row("2.0", "30.0")),
                rows(twoFpMask, row("1.0", "10.000000000000002"), row("1.0", "20.000000000000004"), row("1.5", "30.000000000000004")),
                twoFpMask
        ));
    }

    @Test
    public void testFpTolerantRowSetComparisonChecksRowsWithinReach() {
        // The first column holds values apart by less than the tolerance, so rows are told apart by
        // the second.
        final int rowCount = 10_000;
        final boolean[] fpMask = {true, true};
        final RowSetDigest a = new RowSetDigest();
        final RowSetDigest drifted = new RowSetDigest();
        final RowSetDigest shifted = new RowSetDigest();
        a.of(fpMask);
        drifted.of(fpMask);
        shifted.of(fpMask);
        for (int i = 0; i < rowCount; i++) {
            final int twin = rowCount - 1 - i;
            addRow(a, Double.toString(1.5 + i * 1e-12), Double.toString(i + 0.25));
            addRow(drifted, Double.toString(1.5 + twin * 1e-12), Double.toString((twin + 0.25) * (i % 2 == 0 ? 1 + 1e-9 : 1 - 1e-9)));
            addRow(shifted, Double.toString(1.5 + i * 1e-12), Double.toString(i + 0.75));
        }
        // Every row drifts within the tolerance, in reverse order: each checks its twin alone.
        Assert.assertTrue(RowSetDigest.rowsetEqualsWithFpTolerance(a, drifted, fpMask));
        Assert.assertEquals(rowCount, a.getToleranceCheckCount());
        // Every row moves past the tolerance: none has a row within reach.
        final StringSink diff = new StringSink();
        RowSetDigest.appendDiff(diff, a, "A", shifted, "B", fpMask);
        TestUtils.assertContains(diff, "  rows only in A (10000):\n    1.5\t0.25\t\n    1.500000000001\t1.25\t\n");
        TestUtils.assertContains(diff, "  rows only in B (10000):\n    1.5\t0.75\t\n    1.500000000001\t1.75\t\n");
        Assert.assertEquals(0, a.getToleranceCheckCount());
    }

    @Test
    public void testFpTolerantRowSetComparisonMatchesNonFiniteCellsByText() {
        final boolean[] fpMask = {false, true};
        for (String nonFinite : new String[]{"NaN", "Infinity", "-Infinity"}) {
            // printed as CursorPrinter prints it
            Assert.assertEquals(nonFinite, "a\tnull\t\n", rows(fpMask, row("a", nonFinite)).toString());
            Assert.assertTrue(nonFinite, RowSetDigest.rowsetEqualsWithFpTolerance(
                    rows(fpMask, row("b", "1.0"), row("a", nonFinite)),
                    rows(fpMask, row("a", "NaN"), row("b", "1.0000000000000002")),
                    fpMask
            ));
            // Not a number on one side only.
            for (String finite : new String[]{"1.0", "1.7976931348623157E308"}) {
                Assert.assertFalse(nonFinite, RowSetDigest.rowsetEqualsWithFpTolerance(
                        rows(fpMask, row("a", nonFinite)),
                        rows(fpMask, row("a", finite)),
                        fpMask
                ));
            }
        }
        // A NULL cell beside a cell that drifts.
        final boolean[] twoFpMask = {false, true, true};
        Assert.assertTrue(RowSetDigest.rowsetEqualsWithFpTolerance(
                rows(twoFpMask, row("k", "null", "1.0")),
                rows(twoFpMask, row("k", "null", "1.0000000000000002")),
                twoFpMask
        ));
    }

    @Test
    public void testFpTolerantRowSetComparisonOfColumnTypedApart() {
        // On the bind axis one projection can type a column as DOUBLE and the other as an integer;
        // QueryRunner then passes the intersection of their masks, and the column compares exactly.
        final boolean[] fpMask = {false, true};
        final boolean[] exactMask = {false, false};
        Assert.assertTrue(RowSetDigest.rowsetEquals(
                rows(fpMask, row("a", "1.0"), row("b", "2.0")),
                rows(exactMask, row("b", "2.0"), row("a", "1.0"))
        ));
        Assert.assertTrue(RowSetDigest.rowsetEqualsWithFpTolerance(
                rows(fpMask, row("a", "1.0"), row("b", "2.0")),
                rows(exactMask, row("b", "2.0"), row("a", "1.0")),
                exactMask
        ));
        Assert.assertFalse(RowSetDigest.rowsetEqualsWithFpTolerance(
                rows(fpMask, row("a", "1.0")),
                rows(exactMask, row("a", "1.0000000000000002")),
                exactMask
        ));
        // A column the mask leaves out compares exactly, though both projections type it as DOUBLE.
        Assert.assertFalse(RowSetDigest.rowsetEqualsWithFpTolerance(
                rows(fpMask, row("a", "1.0")),
                rows(fpMask, row("a", "1.0000000000000002")),
                exactMask
        ));
        // A mask wider than either projection's still tolerates only their shared FP columns.
        Assert.assertTrue(RowSetDigest.rowsetEqualsWithFpTolerance(
                rows(fpMask, row("a", "1.0")),
                rows(exactMask, row("a", "1.0")),
                fpMask
        ));
        Assert.assertFalse(RowSetDigest.rowsetEqualsWithFpTolerance(
                rows(fpMask, row("a", "1.0")),
                rows(exactMask, row("a", "1.0000000000000002")),
                fpMask
        ));
        // The column typed apart still compares by its text beside a column that drifts.
        final boolean[] bothMask = {false, true, true};
        final boolean[] secondMask = {false, false, true};
        Assert.assertTrue(RowSetDigest.rowsetEqualsWithFpTolerance(
                rows(bothMask, row("a", "1.5", "1.0")),
                rows(secondMask, row("a", "1.5", "1.0000000000000002")),
                QueryRunner.intersectFpColumnMasks(bothMask, secondMask)
        ));
        Assert.assertFalse(RowSetDigest.rowsetEqualsWithFpTolerance(
                rows(bothMask, row("a", "1.5", "1.0")),
                rows(secondMask, row("a", "1.5000000000000002", "1.0000000000000002")),
                QueryRunner.intersectFpColumnMasks(bothMask, secondMask)
        ));
    }

    @Test
    public void testFpTolerantRowSetComparisonOfFloatColumn() {
        final boolean[] fpMask = {false, true};
        final RowSetDigest a = new RowSetDigest();
        final RowSetDigest b = new RowSetDigest();
        final RowSetDigest asDouble = new RowSetDigest();
        a.of(fpMask);
        b.of(fpMask);
        asDouble.of(fpMask);
        a.addCell("k");
        a.addFloat(0.1f);
        a.endRow();
        b.addCell("k");
        b.addFloat(Math.nextUp(0.1f));
        b.endRow();
        asDouble.addCell("k");
        asDouble.addDouble(0.1);
        asDouble.endRow();
        // printed as a FLOAT, not as the DOUBLE it widens to
        Assert.assertEquals("k\t0.1\t\n", a.toString());
        Assert.assertEquals("k\t0.10000001\t\n", b.toString());
        Assert.assertFalse(RowSetDigest.rowsetEquals(a, b));
        Assert.assertTrue(RowSetDigest.rowsetEqualsWithFpTolerance(a, b, fpMask));
        // One side types the column FLOAT, the other DOUBLE.
        Assert.assertTrue(RowSetDigest.rowsetEquals(a, asDouble));
        Assert.assertTrue(RowSetDigest.rowsetEqualsWithFpTolerance(b, asDouble, fpMask));
    }

    // Found by testConcurrentFiberQueryFuzz: GROUPING SETS printed three FLOAT keys of one group, the
    // UNION ALL reference printed them widened to DOUBLE in another order. The outer two differ by more
    // than the FLOAT tolerance and each lies within it of the middle one, so pairing each row with the
    // first row it matches took the middle one for an outer one and left the other outer one unpaired.
    @Test
    public void testFpTolerantRowSetComparisonOfChainedNeighbours() {
        final boolean[] fpMask = {false, true};
        final RowSetDigest floats = rows(fpMask, row("1", "0.9636272"), row("1", "0.9636304"), row("1", "0.96362144"));
        final RowSetDigest doubles = rows(fpMask, row("1", "0.9636214375495911"), row("1", "0.9636272192001343"), row("1", "0.9636303782463074"));
        Assert.assertTrue(RowSetDigest.rowsetEqualsWithFpTolerance(floats, doubles, fpMask));
        Assert.assertTrue(RowSetDigest.rowsetEqualsWithFpTolerance(doubles, floats, fpMask));
        // Two rows near the low end cannot both pair with the one low row of the other side.
        Assert.assertFalse(RowSetDigest.rowsetEqualsWithFpTolerance(
                rows(fpMask, row("1", "0.96362144"), row("1", "0.96362144"), row("1", "0.9636304")),
                rows(fpMask, row("1", "0.9636304"), row("1", "0.9636304"), row("1", "0.96362144")),
                fpMask
        ));
        // With two FP cells the order of the first pairs rows the second tells apart; they pair up all the same.
        final boolean[] twoFpMask = {false, true, true};
        Assert.assertTrue(RowSetDigest.rowsetEqualsWithFpTolerance(
                rows(twoFpMask, row("1", "1.0", "5.0"), row("1", "1.000001", "3.0")),
                rows(twoFpMask, row("1", "1.0000005", "3.0"), row("1", "1.0000015", "5.0")),
                twoFpMask
        ));
    }

    // Comparing every row with every other row took over a minute at 125k rows and stalled
    // testConcurrentFiberQueryFuzz. The timeout turns a return of that into a failure, not a hang.
    @Test(timeout = 120_000)
    public void testFpTolerantRowSetComparisonOfLargeResult() {
        final int rowCount = 300_000;
        final boolean[] fpMask = {false, true};
        final RowSetDigest forward = new RowSetDigest();
        final RowSetDigest reversed = new RowSetDigest();
        forward.of(fpMask);
        reversed.of(fpMask);
        for (int i = 0; i < rowCount; i++) {
            addRow(forward, "k" + i, "1.0");
            addRow(reversed, "k" + (rowCount - 1 - i), "1.0000000000000002");
        }
        Assert.assertTrue(RowSetDigest.rowsetEqualsWithFpTolerance(forward, reversed, fpMask));
        // One exact cell off in the last row.
        addRow(reversed, "k0", "1.0");
        addRow(forward, "k1", "1.0");
        Assert.assertFalse(RowSetDigest.rowsetEqualsWithFpTolerance(forward, reversed, fpMask));
    }

    @Test
    public void testFpTolerantRowSetComparisonPairsEachRowWhenOnlyOnePairingExists() {
        // Of x and x + 0.5t, only x + 0.5t is within t of x + 1.2t, where t is the tolerance at
        // 1000, so x has to take x + 0.4t, whichever row comes first.
        final double t = 1000.0 * 64 * Math.ulp(1f);
        final boolean[] fpMask = {false, true};
        final RowSetDigest a = new RowSetDigest();
        final RowSetDigest b = new RowSetDigest();
        a.of(fpMask);
        b.of(fpMask);
        for (int i = 0; i < 20; i++) {
            final String key = "k" + i;
            addRow(a, key, Double.toString(1000.0 + 0.5 * t));
            addRow(a, key, "1000.0");
            addRow(b, key, Double.toString(1000.0 + 1.2 * t));
            addRow(b, key, Double.toString(1000.0 + 0.4 * t));
        }
        Assert.assertTrue(RowSetDigest.rowsetEqualsWithFpTolerance(a, b, fpMask));
        Assert.assertTrue(RowSetDigest.rowsetEqualsWithFpTolerance(b, a, fpMask));
    }

    @Test
    public void testFpTolerantRowSetComparisonPairsEqualRowsFirst() {
        // Past 2^17 the tolerance spans neighbouring integers, so a row could take its neighbour.
        final boolean[] fpMask = {true};
        final RowSetDigest ascending = new RowSetDigest();
        final RowSetDigest descending = new RowSetDigest();
        ascending.of(fpMask);
        descending.of(fpMask);
        for (int i = 0; i < 100; i++) {
            addRow(ascending, (200_000 + i) + ".0");
            addRow(descending, (200_099 - i) + ".0");
        }
        Assert.assertTrue(RowSetDigest.rowsetEqualsWithFpTolerance(ascending, descending, fpMask));
        // Each row moved to its neighbour: pairing the twins first leaves 200_000 and 200_002 apart.
        Assert.assertTrue(RowSetDigest.rowsetEqualsWithFpTolerance(
                rows(fpMask, row("200000.0"), row("200001.0")),
                rows(fpMask, row("200002.0"), row("200001.0")),
                fpMask
        ));
        addRow(descending, "0.0");
        final StringSink diff = new StringSink();
        RowSetDigest.appendDiff(diff, ascending, "A", descending, "B", fpMask);
        Assert.assertEquals("""
                  rows only in A (0):
                  rows only in B (1):
                    0.0\t
                """, diff.toString());
        // In two columns, the first row could take the twin of the second, which matches no other.
        final double t = 1000.0 * 64 * Math.ulp(1f);
        final boolean[] twoFpMask = {true, true};
        Assert.assertTrue(RowSetDigest.rowsetEqualsWithFpTolerance(
                rows(twoFpMask, row(Double.toString(1000.0 - 0.5 * t), Double.toString(1000.0 + 0.6 * t)), row("1000.0", "1000.0")),
                rows(twoFpMask, row("1000.0", "1000.0"), row(Double.toString(1000.0 + 0.3 * t), Double.toString(1000.0 + 1.2 * t))),
                twoFpMask
        ));
    }

    @Test
    public void testSeparatorCellsKeepFpToleranceAligned() {
        // Found by the fused on/off axis: in SELECT (l.lk)::CHAR e0, count(*), stddev_samp(...),
        // count(), count(r.k) FROM l LEFT JOIN r ON l.vk = r.vk, one group's CHAR key was code 9.
        // When rows were compared as text, the tab split its row into one more cell, so the
        // stddev_samp cell met the count column's exact rule. Cells now hash one by one.
        final boolean[] fpMask = {false, false, true, false, false};
        for (String key : new String[]{"\t", "\n", "\r", "\\", "\t\n", "a"}) {
            Assert.assertTrue(key, RowSetDigest.rowsetEqualsWithFpTolerance(
                    rows(fpMask, row(key, "74", "35.52387071528208", "74", "71")),
                    rows(fpMask, row(key, "74", "35.52387071528207", "74", "71")),
                    fpMask
            ));
            // The count cells still compare exactly.
            Assert.assertFalse(key, RowSetDigest.rowsetEqualsWithFpTolerance(
                    rows(fpMask, row(key, "74", "35.52387071528208", "74", "71")),
                    rows(fpMask, row(key, "74", "35.52387071528208", "74", "72")),
                    fpMask
            ));
        }
        // Moving a separator between cells changes the row.
        Assert.assertFalse(RowSetDigest.rowsetEquals(
                rows(new boolean[]{false, false}, row("a\t", "b")),
                rows(new boolean[]{false, false}, row("a", "\tb"))
        ));
        // An escaped separator stays distinct from the text of its escape.
        Assert.assertNotEquals(line("\t"), line("\\t"));
        Assert.assertNotEquals(line("\\", "t"), line("\t"));
    }

    @Test
    public void testHorizonJoinFloatSumStorageReductionOrderToleratedByOracle() throws Exception {
        // Bug from multi-table HORIZON JOIN fuzzing (storage diff): a non-keyed
        // HORIZON JOIN that sums a FLOAT slave column diverged between a native
        // master/slave and a parquet shadow - native returned 374.97897, parquet
        // 374.98038 (one row each, ~32x FLOAT epsilon). The parallel non-keyed path
        // accumulates a per-worker partial FLOAT sum per frame and merges the
        // partials (SumFloatGroupByFunction.merge is FLOAT + FLOAT) in an order set
        // by the worker/frame partition. Native page frames and parquet row groups
        // have different boundaries, so the partials - and the merge order - differ,
        // and FLOAT addition is not associative. The result is reduction-order noise,
        // not a row-set difference: count(p.c6) and sum(p.c6::double) are bit-identical
        // across the two storages, so every storage layout sums the same multiset of
        // FLOAT values; only the single-precision accumulation order differs. The
        // oracle's FLOAT tolerance was just under the drift on this path.
        //
        // Two regression guards below:
        //  1. Engine row-set identity (deterministic): with parallel HORIZON JOIN off,
        //     the single-threaded float sum is storage-independent (master-driven
        //     accumulation order), so native and parquet agree bit for bit on count,
        //     the FLOAT sum, and the DOUBLE sum. This confirms the frame row-set is
        //     identical - not an off-by-one frame boundary - which is the premise
        //     for tolerating the parallel divergence.
        //  2. Oracle tolerance: the refined per-cell FLOAT tolerance accepts the
        //     reported divergence and still rejects a real one.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master_n (ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE slave_n (ts TIMESTAMP, sym SYMBOL, c6 FLOAT) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE master_p (ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE slave_p (ts TIMESTAMP, sym SYMBOL, c6 FLOAT) TIMESTAMP(ts) PARTITION BY HOUR");
            // Master every 20s, slave every 3s, so each RANGE FROM -4m TO 6m STEP 2m
            // offset finds an ASOF match and the sum runs over many FLOAT terms.
            execute("INSERT INTO master_n SELECT generate_series, rnd_symbol('a','b','c') " +
                    "FROM generate_series('2024-01-01', '2024-01-01T02', '20s')");
            execute("INSERT INTO slave_n SELECT generate_series, rnd_symbol('a','b','c'), rnd_float(8) " +
                    "FROM generate_series('2024-01-01', '2024-01-01T02', '3s')");
            // Identical data into the parquet shadow, then convert.
            execute("INSERT INTO master_p SELECT * FROM master_n");
            execute("INSERT INTO slave_p SELECT * FROM slave_n");
            execute("ALTER TABLE master_p CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            execute("ALTER TABLE slave_p CONVERT PARTITION TO PARQUET WHERE ts >= 0");

            final boolean savedParallelHorizonJoin = sqlExecutionContext.isParallelHorizonJoinEnabled();
            sqlExecutionContext.setParallelHorizonJoinEnabled(false);
            try {
                final String q = "SELECT count(p.c6) AS n, sum(p.c6) AS a0, sum(p.c6::double) AS d " +
                        "FROM %s t HORIZON JOIN %s p ON (t.sym = p.sym) RANGE FROM -4m TO 6m STEP 2m AS h";
                final StringSink nSink = new StringSink();
                final StringSink pSink = new StringSink();
                printSql(String.format(q, "master_n", "slave_n"), nSink);
                printSql(String.format(q, "master_p", "slave_p"), pSink);
                TestUtils.assertEquals("native vs parquet row-set must be identical", nSink, pSink);
            } finally {
                sqlExecutionContext.setParallelHorizonJoinEnabled(savedParallelHorizonJoin);
            }

            // The reported parallel storage divergence (~32x FLOAT epsilon, identical
            // row set) is now tolerated; the pre-fix bottom-of-binade ulp * 32 bound
            // rejected it (374.98 sits low in the [256, 512) binade, where the bare ulp
            // runs ~1.5x tight), the relative FLOAT epsilon * 64 bound covers it. The
            // single-column mask marks the cell FP-typed, so the tolerance applies.
            final boolean[] fpMask = {true};
            final boolean[] exactMask = {false};
            Assert.assertTrue("reported FLOAT-sum reduction-order drift must be tolerated",
                    isRowWithinFpTolerance("374.97897", "374.98038", fpMask));
            // A real row-set divergence - e.g. one storage dropped a whole FLOAT term -
            // shifts the sum by thousands of FLOAT epsilons, far beyond reduction noise,
            // and must still be flagged.
            Assert.assertFalse("a real FLOAT-sum divergence must still be flagged",
                    isRowWithinFpTolerance("374.97897", "375.51", fpMask));
            // An integer COUNT/SUM column must compare exactly: a one-unit divergence
            // at scale (1000000 vs 1000001) is within the relative FLOAT tolerance
            // (floatEps ~ 7.6 at this magnitude) and would be masked if the tolerance
            // applied. Gating to FP columns flags it instead.
            Assert.assertFalse("an integer-column divergence at scale must be flagged",
                    isRowWithinFpTolerance("1000000", "1000001", exactMask));
            // The same drift on an FP-typed column is still tolerated, confirming the
            // gate keys on column type rather than magnitude.
            Assert.assertTrue("FP-column reduction drift at scale stays tolerated",
                    isRowWithinFpTolerance("1000000", "1000001", fpMask));

            // The envelope is relative to the MAGNITUDE of the result, so a term much smaller than
            // the sum fits inside it: for {1_000_000, 1_000_000, 1_000_000, 9} the tolerance at 3e6
            // is roughly 23, and losing the 9 costs nothing. It cannot be tightened away either - a
            // sum over a FLOAT column is typed DOUBLE, so the metadata cannot tell a
            // float-precision accumulation from a double-precision one, and every FP aggregate has
            // to keep the FLOAT-sized envelope.
            // Characterizing the envelope as it stands, not requiring it: if the tolerance is ever
            // tightened this assertion is the one to update.
            Assert.assertTrue("the FP envelope currently absorbs a term far below the sum's magnitude",
                    isRowWithinFpTolerance("3000009", "3000000", fpMask));
            // Which is why JoinClauseSupport.appendRowSetGuard projects an exact count of the
            // matched slave rows next to every join aggregate: the count is an integer column,
            // compared exactly, so the dropped row that hid in the sum is flagged by its neighbour.
            // It does not catch a same-cardinality shift (one row dropped, one admitted) - that
            // needs an absolute oracle.
            final boolean[] sumAndCountMask = {true, false};
            Assert.assertFalse("the exact matched-row count must flag the dropped term",
                    isRowWithinFpTolerance("3000009\t4", "3000000\t3", sumAndCountMask));
            // ... while a genuine reduction-order difference over the SAME rows stays accepted, so
            // the guard costs no tolerance.
            Assert.assertTrue("reduction-order drift over an identical row set stays tolerated",
                    isRowWithinFpTolerance("3000009\t4", "3000009.5\t4", sumAndCountMask));

            // The mask a reconcile uses must be the AND of the two projections it compares,
            // not whichever side ran last. On the bind axis the two projections are not
            // guaranteed identical - bind values are bound as STRINGs, so the bind form's
            // overload resolution can type a projection column DOUBLE where the literal form
            // types it INT. Reading the mask from the bind side alone would hand that integer
            // column the FP tolerance and silently absorb the one-unit divergence asserted
            // above.
            final boolean[] literalMask = {false, true};
            final boolean[] bindMask = {true, true};
            final boolean[] reconcileMask = QueryRunner.intersectFpColumnMasks(literalMask, bindMask);
            Assert.assertFalse("a column either side types as an integer must compare exactly", reconcileMask[0]);
            Assert.assertTrue("a column both sides type as FP keeps the tolerance", reconcileMask[1]);
            Assert.assertFalse("an integer column must not inherit the other side's FP tolerance",
                    isRowWithinFpTolerance("1000000\t1.0", "1000001\t1.0", reconcileMask));
            Assert.assertTrue("the same drift on the shared FP column stays tolerated",
                    isRowWithinFpTolerance("5\t1000000", "5\t1000001", reconcileMask));
        });
    }

    @Test
    public void testHorizonJoinIndexedMasterToleratedByOracle() throws Exception {
        // Bug from multi-table HORIZON JOIN fuzzing (storage diff): the
        // single-threaded HORIZON JOIN path requires the master to support random
        // access (it revisits master rows in sorted order). When the master filter
        // is fully served by a POSTING covering index, the master access path is a
        // bare CoveringIndex, which does not support random access, so the LHS is
        // rejected at compile time with "left-hand side of HORIZON JOIN can only be
        // a table with an optional filter". The non-indexed shadow sibling
        // full-scans, supports random access, and compiles, returning rows. The two
        // storage configs therefore diverge structurally (one compiles, one
        // rejects), not in data. This is the same planner-sensitivity asymmetry the
        // oracle already tolerates for the SPLICE/ASOF index-vs-scan rejections, so
        // isPlannerSensitivityAsymmetry must classify it as a skip rather than a
        // divergence. Drive the diverging pair straight through QueryRunner to
        // exercise the real storage-axis classification path.
        //
        // Parallel HORIZON JOIN is disabled below so the planner takes the
        // single-threaded path deterministically - the same path the engine uses
        // whenever it has no shared query workers - regardless of how many workers
        // the test pool happens to advertise. (With parallel HORIZON JOIN on, the
        // covering index supplies a page-frame cursor and the parallel path
        // accepts it; the rejection is specific to the single-threaded path.)
        final String horizonJoin = "SELECT (h.offset / 1_000_000) AS e0, count(p.c5) AS a0 " +
                "FROM master_%s t " +
                "HORIZON JOIN slave_%s p LIST (-3m, -2m, -1m, 0m) AS h " +
                "WHERE t.sym IS NULL " +
                "GROUP BY e0 ORDER BY e0";
        assertMemoryLeak(() -> {
            // Primary master: sym not indexed -> page-frame full scan, random access.
            execute("CREATE TABLE master_p (ts TIMESTAMP, sym SYMBOL, c2 FLOAT) TIMESTAMP(ts) PARTITION BY HOUR");
            // Shadow master: identical rows, sym POSTING-EF indexed covering c2. The
            // sym IS NULL filter is served entirely by the index, so the master
            // access path is a bare CoveringIndex with no random access.
            execute("CREATE TABLE master_s (ts TIMESTAMP, sym SYMBOL INDEX TYPE POSTING EF INCLUDE (c2), c2 FLOAT) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE slave_p (ts TIMESTAMP, sym SYMBOL, c5 LONG) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE slave_s (ts TIMESTAMP, sym SYMBOL, c5 LONG) TIMESTAMP(ts) PARTITION BY HOUR");
            // Some master rows carry a NULL sym so the WHERE keeps them.
            final String masterRows = " VALUES ('2024-01-01T00:00:00.000000Z', NULL, 1.0), " +
                    "('2024-01-01T00:30:00.000000Z', 'a', 2.0), " +
                    "('2024-01-01T01:00:00.000000Z', NULL, 3.0)";
            execute("INSERT INTO master_p" + masterRows);
            execute("INSERT INTO master_s" + masterRows);
            final String slaveRows = " VALUES ('2024-01-01T00:00:00.000000Z', 'a', 10), " +
                    "('2024-01-01T00:30:00.000000Z', 'b', 20)";
            execute("INSERT INTO slave_p" + slaveRows);
            execute("INSERT INTO slave_s" + slaveRows);

            final boolean savedParallelHorizonJoin = sqlExecutionContext.isParallelHorizonJoinEnabled();
            sqlExecutionContext.setParallelHorizonJoinEnabled(false);
            try {
                // Sanity: the indexed (shadow) master rejects the HORIZON JOIN LHS
                // at compile time...
                try (RecordCursorFactory ignore = engine.select(String.format(horizonJoin, "s", "s"), sqlExecutionContext)) {
                    Assert.fail("indexed master must reject the HORIZON JOIN LHS");
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(),
                            "left-hand side of HORIZON JOIN can only be a table with an optional filter");
                }
                // ...while the non-indexed (primary) master compiles and returns rows.
                try (RecordCursorFactory factory = engine.select(String.format(horizonJoin, "p", "p"), sqlExecutionContext)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        int rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals(4, rows);
                    }
                }

                // Wire the storage diff to rewrite master_p -> master_s, slave_p -> slave_s.
                final FuzzTable masterShadow = new FuzzTable("master_s", new ObjList<>(), "ts");
                final FuzzTable slaveShadow = new FuzzTable("slave_s", new ObjList<>(), "ts");
                final FuzzTable master = new FuzzTable("master_p", new ObjList<>(), "ts", FuzzTableFactory.ParquetMode.NONE, null, null, masterShadow);
                final FuzzTable slave = new FuzzTable("slave_p", new ObjList<>(), "ts", FuzzTableFactory.ParquetMode.NONE, null, null, slaveShadow);
                final ObjList<FuzzTable> tables = new ObjList<>();
                tables.add(master);
                tables.add(slave);

                // The storage-axis oracle tolerates the compile/reject asymmetry
                // rather than reporting it as a divergence. run() swallows a
                // tolerated per-axis skip into an overall ok result and only
                // surfaces a failed axis, so the regression assertion is that the
                // run is not failed; without isPlannerSensitivityAsymmetry the
                // storage axis would report a divergence and the run would fail.
                final QueryRunner runner = new QueryRunner(engine, sqlExecutionContext, false, true, false, false, null, false, tables, null);
                final QueryRunner.Result result = runner.run(new GeneratedQuery(String.format(horizonJoin, "p", "p"), true));
                Assert.assertFalse(
                        "storage divergence must be tolerated, not failed: "
                                + (result.getFailure() != null ? result.getFailure().getMessage() : ""),
                        result.isFailed());
            } finally {
                sqlExecutionContext.setParallelHorizonJoinEnabled(savedParallelHorizonJoin);
            }
        });
    }

    @Test
    public void testDecimalScaleAlignedComparisonNotSkipped() throws Exception {
        // Comparing two decimals of different scale used to raise a bare
        // NumericException whenever aligning the smaller-scale operand left the
        // type's range, and the oracle swallowed it as an accepted skip.
        // Decimal64/128/256.compareTo now derives the ordering from the sign, so
        // the query completes. The oracle no longer accepts a bare
        // NumericException either, so a regression is reported as a failure
        // rather than skipped. Drive the query through QueryRunner.run() to
        // exercise the real classification path.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE cmp (a DECIMAL(76, 0), b DECIMAL(76, 1))");
            // 76 nines is the DECIMAL(76, 0) maximum; scaling it up by 10 to
            // meet b's scale is past what Decimal256 can hold.
            final String nines = "9".repeat(76);
            execute("INSERT INTO cmp VALUES (" + nines + "m, 1.0m), (-" + nines + "m, 1.0m)");

            QueryRunner runner = new QueryRunner(engine, sqlExecutionContext, false, false, false, false, null, true, new ObjList<>(), null);
            QueryRunner.Result result = runner.run(
                    new GeneratedQuery("SELECT count() c FROM cmp WHERE a > b", true));
            Assert.assertFalse("comparison must not be skipped: " + result.getSkipReason(), result.isSkipped());
            Assert.assertFalse("comparison must not fail: "
                    + (result.getFailure() != null ? result.getFailure().getMessage() : ""), result.isFailed());
        });
    }

    @Test
    public void testImplicitTimestampLimitTolerated() throws Exception {
        // Bug from fault-injection fuzzing: SELECT max(ts) FROM t WHERE test_fault()
        // swallowed the injected fault under parallel execution and was reported as a
        // swallowed-error failure. The optimiser
        // (TimestampEndpointLimit.limitEndpointInputs) rewrites a lone
        // min/max/first/last over the designated timestamp into an
        // ORDER BY ts [DESC] LIMIT 1 scan, so a fault that fires on a frame past the
        // single-row cutoff is legitimately discarded -- the same early termination
        // an explicit LIMIT gives -- yet the SQL text carries no "limit" keyword. The
        // swallow oracle keys off the rewritten plan's pushed-down limit marker
        // instead. Pin that the rewrite still produces the marker for the four
        // timestamp aggregates, and that aggregates which do not get the rewrite
        // (and so must surface a fired fault) do not carry it.
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (c0 INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t SELECT x::int, timestamp_sequence('2024-01-01', 1_000_000_000L) " +
                    "FROM long_sequence(100)");

            // The timestamp min/max/first/last rewrite pushes LIMIT 1 into the scan.
            String[] pushed = {
                    "SELECT max(ts) AS a0 FROM t WHERE test_fault() ORDER BY a0",
                    "SELECT min(ts) AS a0 FROM t WHERE test_fault() ORDER BY a0",
                    "SELECT first(ts) AS a0 FROM t WHERE test_fault()",
                    "SELECT last(ts) AS a0 FROM t WHERE test_fault()",
            };
            for (String sql : pushed) {
                Assert.assertTrue("expected pushed-down limit in plan: " + sql,
                        QueryRunner.planHasPushedLimit(planOf(sql)));
            }

            // Aggregates that keep a real aggregation step have no pushed limit, so a
            // fired fault must surface and the oracle must not be relaxed for them.
            // This includes a LIMIT over a row-count-changing aggregate: the LIMIT is
            // trivially satisfied by the single aggregate row and pushes no scan limit,
            // so the async filter still scans every frame and a fired fault must
            // surface. Since the SQL text does carry "limit", the swallow oracle keeps
            // these from being silently tolerated through factoryHasBlockingAggregation
            // rather than the pushed-limit marker.
            String[] notPushed = {
                    "SELECT max(c0) AS a0 FROM t WHERE test_fault() ORDER BY a0",
                    "SELECT max(ts) AS a0, count() AS a1 FROM t WHERE test_fault()",
                    "SELECT count() AS a0 FROM t WHERE test_fault()",
                    "SELECT count() AS a0 FROM t WHERE test_fault() LIMIT 5",
                    "SELECT sum(c0) AS a0 FROM t WHERE test_fault() LIMIT 5",
                    "SELECT avg(c0) AS a0 FROM t WHERE test_fault() LIMIT 1",
            };
            for (String sql : notPushed) {
                Assert.assertFalse("unexpected pushed-down limit in plan: " + sql,
                        QueryRunner.planHasPushedLimit(planOf(sql)));
            }
        });
    }

    @Test
    public void testSetOperationFenceKeepsFiltersAboveTheSet() throws Exception {
        // QueryRunner compares a set operation with its fenced form, which proves something
        // only if the planner pushes the filters of the one into the set's branches and keeps
        // those of the other above the set. The optimiser pushes a filter into branches that
        // read the column at the set's type, and rewrites it at the precision of a branch that
        // reads the column at a coarser temporal type.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE b (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO a SELECT x::INT % 4, timestamp_sequence('2024-01-01', 1_800_000_000L) FROM long_sequence(150)");
            execute("INSERT INTO b SELECT x::INT % 4, timestamp_sequence('2024-01-01', 1_800_000_000L) FROM long_sequence(150)");
            final String sameType = "(SELECT ts v, k id FROM a UNION ALL SELECT ts v1, k id1 FROM b)";
            final String mixedPrecision = "(SELECT ts v, k id FROM a UNION ALL SELECT ts::TIMESTAMP_NS v1, k id1 FROM b)";
            final String where = " u WHERE v > '2024-01-02T05:00:00.000000Z'";
            final String on = " u JOIN b x ON u.id = x.k AND u.v > '2024-01-02T05:00:00.000000Z'";

            assertQuery("SELECT v, id FROM " + sameType + where)
                    .noLeakCheck()
                    .assertsPlan("""
                            Union All
                                SelectedRecord
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: a
                                          intervals: [("2024-01-02T05:00:00.000001Z","MAX")]
                                SelectedRecord
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: b
                                          intervals: [("2024-01-02T05:00:00.000001Z","MAX")]
                            """);
            assertQuery("SELECT v, id FROM " + SetOperationClause.fence(sameType) + where)
                    .noLeakCheck()
                    .assertsPlan("""
                            Filter filter: 2024-01-02T05:00:00.000000Z<v
                                Limit value: 1000000 skip-rows: 0 take-rows: 300
                                    Union All
                                        SelectedRecord
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: a
                                        SelectedRecord
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: b
                            """);
            assertQuery("SELECT v, id FROM " + mixedPrecision + where)
                    .noLeakCheck()
                    .assertsPlan("""
                            Union All
                                SelectedRecord
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: a
                                          intervals: [("2024-01-02T05:00:00.000001Z","MAX")]
                                Filter filter: 2024-01-02T05:00:00.000000000Z<v1
                                    VirtualRecord
                                      functions: [ts::timestamp_ns,k]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: b
                            """);
            assertQuery("SELECT v, id FROM " + SetOperationClause.fence(mixedPrecision) + where)
                    .noLeakCheck()
                    .assertsPlan("""
                            Filter filter: 2024-01-02T05:00:00.000000000Z<v
                                Limit value: 1000000 skip-rows: 0 take-rows: 300
                                    Union All
                                        SelectedRecord
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: a
                                        VirtualRecord
                                          functions: [ts::timestamp_ns,k]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: b
                            """);
            assertQuery("SELECT u.v, u.id, x.ts FROM " + mixedPrecision + on)
                    .noLeakCheck()
                    .assertsPlanContaining(
                            "Interval forward scan on: a",
                            "Filter filter: 2024-01-02T05:00:00.000000000Z<v1"
                    );
            assertQuery("SELECT u.v, u.id, x.ts FROM " + SetOperationClause.fence(mixedPrecision) + on)
                    .noLeakCheck()
                    .assertsPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: x.k=u.id
                                    Filter filter: 2024-01-02T05:00:00.000000000Z<v
                                        Limit value: 1000000 skip-rows: 0 take-rows: 300
                                            Union All
                                                SelectedRecord
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: a
                                                VirtualRecord
                                                  functions: [ts::timestamp_ns,k]
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: b
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: b
                            """);

            assertSqlCursors("SELECT v, id FROM " + sameType + where + " ORDER BY v, id",
                    "SELECT v, id FROM " + SetOperationClause.fence(sameType) + where + " ORDER BY v, id");
            assertSqlCursors("SELECT v, id FROM " + mixedPrecision + where + " ORDER BY v, id",
                    "SELECT v, id FROM " + SetOperationClause.fence(mixedPrecision) + where + " ORDER BY v, id");
            assertSqlCursors("SELECT u.v, u.id, x.ts FROM " + mixedPrecision + on + " ORDER BY u.v, x.ts",
                    "SELECT u.v, u.id, x.ts FROM " + SetOperationClause.fence(mixedPrecision) + on + " ORDER BY u.v, x.ts");
        });
    }

    @Test
    public void testQueryFuzz() throws Exception {
        // Enable dev mode so the test_fault() function the FUNCTION fault relies on
        // is active; it folds to the constant true otherwise.
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        // Install a FailureFileFacade as the engine's files facade so the runner can
        // arm file-I/O faults; it is a transparent passthrough until armed.
        final FailureFileFacade faultFf = new FailureFileFacade(engine.getConfiguration().getFilesFacade());
        engine.clear();
        assertMemoryLeak(faultFf, () -> {
            // Query (SQL) jobs and writer (O3 / purge / index) jobs run on two
            // separate pools so runFuzz can halt the writer pool once the tables are
            // built, leaving the query loop with no background file ops or native
            // allocations on the shared workers. That quiesced query phase lets FILE
            // and MALLOC faults run under parallel SQL execution. The fresh
            // SqlExecutionContext advertises the real pool width to the planner (the
            // default test context reports getSharedQueryWorkerCount()=1).
            final int workerCount = Integer.getInteger("questdb.fuzz.workers", 4);
            final Rnd modeRnd = TestUtils.generateRandom(LOG);
            final WorkerPool queryPool = TestWorkerPool.createWithRandomMode(modeRnd, new WorkerPoolConfiguration() {
                @Override
                public String getPoolName() {
                    return QUERY_POOL_NAME;
                }

                @Override
                public int getWorkerCount() {
                    return workerCount;
                }
            });
            WorkerPoolUtils.setupQueryJobs(queryPool, engine, true);
            final WorkerPool writerPool = TestWorkerPool.createWithRandomMode(modeRnd, new WorkerPoolConfiguration() {
                @Override
                public String getPoolName() {
                    return "fuzzWriter";
                }

                @Override
                public int getWorkerCount() {
                    return workerCount;
                }
            });
            WorkerPoolUtils.setupWriterJobs(writerPool, engine);
            queryPool.start(LOG);
            writerPool.start(LOG);
            try (
                    SqlExecutionContext parallelCtx = new SqlExecutionContextImpl(engine, workerCount)
                            .with(securityContext, bindVariableService, null, -1, circuitBreaker)
            ) {
                parallelCtx.initNow();
                runFuzz(parallelCtx, writerPool, QUERY_POOL_NAME + '_');
            } finally {
                // Suppress halt-time failures so they don't mask the original
                // assertion or test exception that's already on its way out. halt()
                // is idempotent, so halting the writer pool here is a no-op once
                // runFuzz has already halted it after the build phase.
                haltQuietly(writerPool);
                haltQuietly(queryPool);
            }
        });
    }

    @Test
    public void testRowSetComparisonKeepsColumnPositions() {
        for (boolean[] fpMask : new boolean[][]{{false, false}, {true, true}, {false, true}, {true, false}}) {
            final String mask = Arrays.toString(fpMask);
            Assert.assertTrue(mask, RowSetDigest.rowsetEquals(rows(fpMask, row("1", "2")), rows(fpMask, row("1", "2"))));
            Assert.assertFalse(mask, RowSetDigest.rowsetEquals(rows(fpMask, row("1", "2")), rows(fpMask, row("2", "1"))));
            Assert.assertFalse(mask, RowSetDigest.rowsetEqualsWithFpTolerance(
                    rows(fpMask, row("1", "2")),
                    rows(fpMask, row("2", "1")),
                    fpMask
            ));
        }
    }

    @Test
    public void testRowSetComparisonOfDifferentRowCounts() {
        for (boolean[] fpMask : new boolean[][]{{false}, {true}}) {
            final String mask = Arrays.toString(fpMask);
            final RowSetDigest once = rows(fpMask, row("1"));
            final RowSetDigest twice = rows(fpMask, row("1"), row("1"));
            Assert.assertFalse(mask, RowSetDigest.rowsetEquals(once, twice));
            Assert.assertFalse(mask, RowSetDigest.rowsetEquals(twice, once));
            Assert.assertFalse(mask, RowSetDigest.rowsetEqualsWithFpTolerance(once, twice, fpMask));
            Assert.assertFalse(mask, RowSetDigest.rowsetEqualsWithFpTolerance(twice, once, fpMask));
        }
    }

    @Test
    public void testRowSetComparisonPastKeptText() {
        // Rows of 9 chars, so a budget of 36 keeps exactly the first four.
        final int rowCount = 1_000;
        final RowSetDigest forward = new RowSetDigest(36);
        final RowSetDigest reversed = new RowSetDigest(36);
        forward.of(new boolean[]{false, false});
        reversed.of(new boolean[]{false, false});
        for (int i = 0; i < rowCount; i++) {
            addRow(forward, "k" + (1_000 + i), "v");
            addRow(reversed, "k" + (1_000 + rowCount - 1 - i), "v");
        }
        Assert.assertEquals(rowCount, forward.getRowCount());
        Assert.assertEquals(4, forward.getTextRowCount());
        Assert.assertEquals("""
                k1000\tv\t
                k1001\tv\t
                k1002\tv\t
                k1003\tv\t
                ... 996 more rows not kept, -Dquestdb.fuzz.rows.full=true keeps them
                """, forward.toString());
        Assert.assertTrue(RowSetDigest.rowsetEquals(forward, reversed));
        // Rows past the kept text still decide the comparison.
        final RowSetDigest changed = new RowSetDigest(36);
        changed.of(new boolean[]{false, false});
        for (int i = 0; i < rowCount; i++) {
            addRow(changed, "k" + (1_000 + i), i == 900 ? "w" : "v");
        }
        Assert.assertFalse(RowSetDigest.rowsetEquals(forward, changed));
        Assert.assertFalse(RowSetDigest.rowsetEqualsWithFpTolerance(forward, changed, new boolean[]{false, false}));
        final StringSink diff = new StringSink();
        RowSetDigest.appendDiff(diff, forward, "forward", changed, "changed");
        Assert.assertEquals("""
                  rows only in forward (1):
                    row 900, text not kept
                  rows only in changed (1):
                    row 900, text not kept
                """, diff.toString());
        // Every row kept, the rows that differ show their text, in row order.
        final RowSetDigest a = new RowSetDigest();
        final RowSetDigest b = new RowSetDigest();
        a.of(new boolean[]{false});
        b.of(new boolean[]{false});
        for (String cell : new String[]{"x", "a\tb", "y", "c", "z"}) {
            addRow(a, cell);
        }
        for (String cell : new String[]{"z", "d", "x", "y", "c", "e"}) {
            addRow(b, cell);
        }
        diff.clear();
        RowSetDigest.appendDiff(diff, a, "A", b, "B");
        Assert.assertEquals("""
                  rows only in A (1):
                    a\\tb\t
                  rows only in B (2):
                    d\t
                    e\t
                """, diff.toString());
    }

    @Test
    public void testRowSetComparisonSortsOnlyRowsOutOfOrder() {
        final boolean[] fpMask = {false, true};
        RowSetDigest a = rows(fpMask, row("a", "1.5"), row("b", "2.5"));
        RowSetDigest b = rows(fpMask, row("a", "1.5"), row("b", "2.5"));
        Assert.assertTrue(RowSetDigest.rowsetEquals(a, b));
        Assert.assertFalse(a.isSorted() || b.isSorted());
        b = rows(fpMask, row("b", "2.5"), row("a", "1.5"));
        Assert.assertTrue(RowSetDigest.rowsetEquals(a, b));
        Assert.assertTrue(a.isSorted() && b.isSorted());
    }

    @Test
    public void testRowSetDiffCapsRenderedRows() {
        final RowSetDigest a = new RowSetDigest();
        a.of(new boolean[]{false});
        final StringSink expected = new StringSink();
        expected.put("  rows only in A (60):\n");
        for (int i = 0; i < 60; i++) {
            addRow(a, "r" + i);
            if (i < 50) {
                expected.put("    r").put(i).put("\t\n");
            }
        }
        expected.put("    ... 10 more\n  rows only in B (0):\n");
        final StringSink diff = new StringSink();
        RowSetDigest.appendDiff(diff, a, "A", rows(new boolean[]{false}), "B");
        TestUtils.assertEquals(expected, diff);
    }

    @Test
    public void testRowSetDiffLeavesOutRowsWithinFpTolerance() {
        final boolean[] fpMask = {false, true};
        final RowSetDigest a = new RowSetDigest();
        final RowSetDigest b = new RowSetDigest();
        a.of(fpMask);
        b.of(fpMask);
        for (int i = 0; i < 10; i++) {
            addRow(a, "k" + i, "1.0");
            addRow(b, "k" + i, i == 5 ? "7.0" : "1.0000000000000002");
        }
        final StringSink diff = new StringSink();
        RowSetDigest.appendDiff(diff, a, "A", b, "B", fpMask);
        Assert.assertEquals("""
                  rows only in A (1):
                    k5\t1.0\t
                  rows only in B (1):
                    k5\t7.0\t
                """, diff.toString());
        // Compared exactly, every row differs.
        diff.clear();
        RowSetDigest.appendDiff(diff, a, "A", b, "B");
        TestUtils.assertContains(diff, "rows only in A (10):");
        TestUtils.assertContains(diff, "rows only in B (10):");
        // A row more on one side.
        addRow(b, "k10", "1.0");
        diff.clear();
        RowSetDigest.appendDiff(diff, a, "A", b, "B", fpMask);
        Assert.assertEquals("""
                  rows only in A (1):
                    k5\t1.0\t
                  rows only in B (2):
                    k5\t7.0\t
                    k10\t1.0\t
                """, diff.toString());
    }

    @Test
    public void testRowSetDigestDropsLargeResult() {
        final RowSetDigest digest = new RowSetDigest();
        digest.of(new boolean[]{false, true});
        for (int i = 0; i <= RowSetDigest.MAX_RETAINED_ROWS; i++) {
            addRow(digest, "k" + i, "1.5");
        }
        Assert.assertTrue(digest.getRowCapacity() > RowSetDigest.MAX_RETAINED_ROWS);
        Assert.assertTrue(digest.getFpCapacity() > RowSetDigest.MAX_RETAINED_ROWS);
        Assert.assertEquals(RowSetDigest.MAX_RETAINED_ROWS + 1, digest.getRowCount());
        CharSequence text = digest.getText();
        digest.clear();
        Assert.assertEquals(0, digest.getRowCount());
        Assert.assertTrue(digest.getRowCapacity() < RowSetDigest.MAX_RETAINED_ROWS);
        Assert.assertTrue(digest.getFpCapacity() < RowSetDigest.MAX_RETAINED_ROWS);
        Assert.assertNotSame(text, digest.getText());

        // Rows of 3 chars: the text of every row fits the budget, and keeps its buffer.
        digest.of(new boolean[]{false});
        for (int i = 0; i <= RowSetDigest.MAX_RETAINED_ROWS; i++) {
            addRow(digest, "a");
        }
        Assert.assertEquals(RowSetDigest.MAX_RETAINED_ROWS + 1, digest.getTextRowCount());
        Assert.assertTrue(digest.getTextRowCapacity() > RowSetDigest.MAX_RETAINED_ROWS);
        text = digest.getText();
        digest.clear();
        Assert.assertTrue(digest.getTextRowCapacity() < RowSetDigest.MAX_RETAINED_ROWS);
        Assert.assertSame(text, digest.getText());
        // A small result keeps its arrays for the next one.
        digest.of(new boolean[]{false});
        addRow(digest, "a");
        digest.clear();
        addRow(digest, "b");
        Assert.assertEquals(1, digest.getRowCount());
        Assert.assertEquals("b\t\n", digest.toString());
    }

    @Test
    public void testRowSetDigestTrimsTextToDefaultBudget() {
        Assume.assumeFalse(Boolean.getBoolean(RowSetDigest.FULL_TEXT_PROP));
        final RowSetDigest digest = new RowSetDigest();
        digest.of(new boolean[]{false});
        int keptRows = 0;
        int keptChars = 0;
        for (int i = 0; i < 100_000; i++) {
            final String cell = "row " + i;
            addRow(digest, cell);
            final int rowChars = cell.length() + 2;
            if (keptRows == i && keptChars + rowChars <= RowSetDigest.DEFAULT_MAX_TEXT_CHARS) {
                keptRows++;
                keptChars += rowChars;
            }
        }
        Assert.assertEquals(100_000, digest.getRowCount());
        Assert.assertEquals(keptRows, digest.getTextRowCount());
        Assert.assertEquals(keptChars, digest.getText().length());
    }

    @Test
    public void testRunnerReleasesResultsOnEveryAxis() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ax_l AS (SELECT (x % 100)::INT k, x::DOUBLE v FROM long_sequence(1_000))");
            execute("CREATE TABLE ax_r AS (SELECT x::INT k, (x % 10)::INT g, 'v' s FROM long_sequence(100))");
            execute("CREATE TABLE ax_t AS (SELECT timestamp_sequence('2024-01-01', 360_000_000) ts, x::DOUBLE v, 'v' s FROM long_sequence(240)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE sh_l AS (SELECT * FROM ax_l)");
            execute("CREATE TABLE sh_r AS (SELECT * FROM ax_r)");
            execute("CREATE TABLE sh_t AS (SELECT * FROM ax_t) TIMESTAMP(ts) PARTITION BY DAY");
            final ObjList<FuzzTable> tables = new ObjList<>();
            for (String name : new String[]{"l", "r", "t"}) {
                tables.add(new FuzzTable("ax_" + name, new ObjList<>(), null,
                        FuzzTableFactory.ParquetMode.NONE, null, null,
                        new FuzzTable("sh_" + name, new ObjList<>(), null)));
            }
            final ObjList<String> names = new ObjList<>();
            names.add("b0");
            final ObjList<String> values = new ObjList<>();
            values.add("none");
            final QueryRunner runner = new QueryRunner(engine, sqlExecutionContext, true, true, true, true, staticOverrides, true, tables, null);

            // 10 rows, compared on the JIT, shadow, fused, map page, reference and bind axes
            final String joinSql = "SELECT r.g, sum(l.v) v FROM ax_l l JOIN ax_r r ON l.k = r.k ORDER BY r.g";
            QueryRunner.Result result = runner.run(new GeneratedQuery(joinSql, true)
                    .withShape(QueryShape.HASH_JOIN_GROUP_BY)
                    .withReference(joinSql)
                    .withBind("SELECT r.g, sum(l.v) v FROM ax_l l JOIN ax_r r ON l.k = r.k WHERE r.s != :b0 ORDER BY r.g", names, values));
            assertRunOk(result);
            Assert.assertEquals(1, runner.getFusedAxisSelected());
            final LongList expected = new LongList();
            expected.add(0);
            // the JIT-on rows stay for the bind axis
            expected.add(10);
            expected.add(20);
            // the fused-off rows stay for the map page axis
            expected.add(20);
            for (int i = 0; i < 2 * QueryRunner.MAP_PAGE_VARIANTS_HASH_JOIN; i++) {
                expected.add(30);
            }
            // reference, bind with JIT off and on
            expected.add(20);
            expected.add(20);
            expected.add(20);
            Assert.assertEquals(expected.toString(), runner.getRetainedRowsAtRuns().toString());

            // 24 rows, compared on the JIT, shadow, map page, stream, reference, spelling and bind axes
            final String sampleSql = "SELECT ts, sum(v) v FROM ax_t SAMPLE BY 1h";
            result = runner.run(new GeneratedQuery(sampleSql, true)
                    .withReference(sampleSql)
                    .withSpelling("select ts, sum(v) v from ax_t sample by 1h")
                    .withBind("SELECT ts, sum(v) v FROM ax_t WHERE s != :b0 SAMPLE BY 1h", names, values));
            assertRunOk(result);
            Assert.assertEquals(1, runner.getStreamAxisRuns());
            Assert.assertEquals("[0,24,48,48,48,48,48,48,48]", runner.getRetainedRowsAtRuns().toString());
        });
    }

    @Test
    public void testRunnerReleasesResultsOnceCompared() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE rel_primary AS (SELECT x, x::STRING s FROM long_sequence(1_000))");
            execute("CREATE TABLE rel_shadow AS (SELECT x, x::STRING s FROM long_sequence(1_000))");
            final ObjList<FuzzTable> tables = new ObjList<>();
            tables.add(new FuzzTable("rel_primary", new ObjList<>(), null,
                    FuzzTableFactory.ParquetMode.NONE, null, null,
                    new FuzzTable("rel_shadow", new ObjList<>(), null)));
            final String sql = "SELECT x, s FROM rel_primary WHERE x > 0";
            final QueryRunner runner = new QueryRunner(engine, sqlExecutionContext, true, true, false, false, null, true, tables, null);

            // JIT and shadow: the shadow run starts with the JIT-off pivot alone.
            QueryRunner.Result result = runner.run(new GeneratedQuery(sql, true));
            assertRunOk(result);
            Assert.assertEquals("[0,1000,1000]", runner.getRetainedRowsAtRuns().toString());

            // JIT, shadow, spelling and bind: the JIT-on rows stay for the bind axis as well.
            final ObjList<String> names = new ObjList<>();
            names.add("b0");
            final ObjList<String> values = new ObjList<>();
            values.add("none");
            result = runner.run(new GeneratedQuery(sql, true)
                    .withSpelling(sql)
                    .withBind("SELECT x, s FROM rel_primary WHERE x > 0 AND s != :b0", names, values));
            assertRunOk(result);
            Assert.assertEquals("[0,1000,2000,2000,2000,2000]", runner.getRetainedRowsAtRuns().toString());
        });
    }

    @Test
    public void testRunnerReportsRowsOnlyOneSideReturned() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE div_primary AS (SELECT x, x / 3.0 v, (x / 3.0)::FLOAT4 f FROM long_sequence(1_000))");
            execute("""
                    CREATE TABLE div_shadow AS (
                        SELECT
                            x,
                            CASE WHEN x = 500 THEN -1.0 WHEN x = 700 THEN x / 3.0 ELSE x / 3.0 * (1 + 1e-13) END v,
                            CASE WHEN x = 500 THEN (x / 3.0)::FLOAT4 WHEN x = 700 THEN (-1.0)::FLOAT4 ELSE (x / 3.0 * 1.000001)::FLOAT4 END f
                        FROM long_sequence(1_000)
                    )""");
            final ObjList<FuzzTable> tables = new ObjList<>();
            tables.add(new FuzzTable("div_primary", new ObjList<>(), null,
                    FuzzTableFactory.ParquetMode.NONE, null, null,
                    new FuzzTable("div_shadow", new ObjList<>(), null)));
            final QueryRunner runner = new QueryRunner(engine, sqlExecutionContext, false, true, false, false, null, true, tables, null);
            final QueryRunner.Result result = runner.run(new GeneratedQuery("SELECT x, v, f FROM div_primary", true));
            Assert.assertTrue(result.isFailed());
            // every shadow row drifts within the tolerance but 500, in v, and 700, in f
            TestUtils.assertContains(result.getFailure().getMessage(), """
                    storage divergence:
                      rows only in primary (2):
                        500\t166.66666666666666\t166.66667\t
                        700\t233.33333333333334\t233.33333\t
                      rows only in shadow  (2):
                        500\t-1.0\t166.66667\t
                        700\t233.33333333333334\t-1.0\t
                      primary: ok, 1000 rows:
                    """);
        });
    }

    @Test
    public void testStorageSkipIsReported() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE skip_primary (i INT)");
            execute("CREATE TABLE skip_shadow (i INT)");
            ObjList<FuzzTable> tables = new ObjList<>();
            tables.add(new FuzzTable("skip_primary", new ObjList<>(), null,
                    FuzzTableFactory.ParquetMode.NONE, null, null,
                    new FuzzTable("skip_shadow", new ObjList<>(), null)));
            QueryRunner runner = new QueryRunner(engine, sqlExecutionContext,
                    false, true, false, false, null, true, tables, QUERY_POOL_NAME + '_');
            QueryRunner.Result result = runner.run(new GeneratedQuery(
                    "SELECT missing_column FROM skip_primary", true));
            Assert.assertTrue("rejected storage comparisons must not count as coverage", result.isSkipped());
        });
    }

    @Test
    public void testUnsatisfiableIndexedWhereReportsFilterOnlyOneSpellingCompiles() throws Exception {
        // Both spellings read the same table, so the contradiction on the indexed SYMBOL folds both WHEREs to an
        // Empty table. The keyword spelling still fails to compile its CASE, whose duplicate key switch() rejects,
        // while the plain spelling compiles it: a spelling divergence, not a filter one side never compiled.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE spell_short (sym SYMBOL INDEX, i INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO spell_short VALUES ('a', 1, '2024-01-01T00:00:00.000000Z'), ('b', 2, '2024-01-01T01:00:00.000000Z')");
            final String from = " FROM spell_short WHERE sym = 'a' AND sym = 'b'";
            final String keyword = "SELECT CASE abs(i) WHEN 1 THEN 1 WHEN 1 THEN 2 ELSE 0 END c" + from;
            final String plain = "SELECT CASE WHEN (abs(i)) = 1 THEN 1 WHEN (abs(i)) = 1 THEN 2 ELSE 0 END c" + from;

            assertException(keyword, keyword.indexOf("WHEN 1 THEN 2") + 5, "duplicate branch");
            assertQuery(plain)
                    .noLeakCheck()
                    .withPlanContaining("Empty table")
                    .returns("c\n");

            final QueryRunner runner = new QueryRunner(engine, sqlExecutionContext,
                    false, false, false, false, null, true, new ObjList<>(), QUERY_POOL_NAME + '_');
            final QueryRunner.Result result = runner.run(new GeneratedQuery(keyword, true).withSpelling(plain));
            Assert.assertTrue(result.getSkipReason(), result.isFailed());
            TestUtils.assertContains(result.getFailure().getMessage(), "keyword vs plain spelling divergence");

            // every other axis that reruns the query on the same tables reports the asymmetry as well
            final QueryRunner.Outcome erroring = QueryRunner.Outcome.error(SqlException.$(0, "rejected"), "rejected", false);
            final QueryRunner.Outcome folded = QueryRunner.Outcome.ok(0, true, -1, false, false, false, false, false, false, new boolean[0]);
            final RowSetDigest empty = new RowSetDigest();
            for (String diffName : new String[]{"JIT divergence", "fused hash join GROUP BY divergence", "map page divergence", "stream GROUP BY divergence"}) {
                Assert.assertTrue(diffName, runner.reconcilePair("q", folded, erroring, empty, empty, true, diffName, "a", "b").isFailed());
                Assert.assertTrue(diffName, runner.reconcilePair("q", erroring, folded, empty, empty, true, diffName, "a", "b").isFailed());
            }
        });
    }

    @Test
    public void testUnsatisfiableIndexedWhereToleratesFilterOnlyBindFormCompiles() throws Exception {
        // The literal contradiction on the indexed SYMBOL folds the WHERE to an Empty table, so its compiler never
        // instantiates regexp_replace(), which rejects its pattern only then. The bind variables keep the WHERE from
        // folding, and the bind form instantiates it and fails.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE bind_short (sym SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO bind_short VALUES ('a', '2024-01-01T00:00:00.000000Z'), ('b', '2024-01-01T01:00:00.000000Z')");
            final String literal = "SELECT * FROM bind_short WHERE sym = 'a' AND sym = 'b' AND regexp_replace(sym, '(', 'z') = 'q'";
            final String bind = "SELECT * FROM bind_short WHERE sym = :b0 AND sym = :b1 AND regexp_replace(sym, '(', 'z') = 'q'";

            assertQuery(literal)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlan("Empty table\n")
                    .returns("sym\tts\n");
            bindVariableService.clear();
            bindVariableService.setStr("b0", "a");
            bindVariableService.setStr("b1", "b");
            assertException(bind, bind.indexOf("'('") + 2, "Unclosed group near index 1");

            // a filter the binder rejects fails both forms alike, the folded one included
            final String unboundLiteral = "SELECT * FROM bind_short WHERE sym = 'a' AND sym = 'b' AND length() > 0";
            final String unboundBind = "SELECT * FROM bind_short WHERE sym = :b0 AND sym = :b1 AND length() > 0";
            assertException(unboundLiteral, unboundLiteral.indexOf("length"), "function `length` requires arguments");
            assertException(unboundBind, unboundBind.indexOf("length"), "function `length` requires arguments");

            final ObjList<String> names = new ObjList<>();
            names.add("b0");
            names.add("b1");
            final ObjList<String> values = new ObjList<>();
            values.add("a");
            values.add("b");
            final QueryRunner runner = new QueryRunner(engine, sqlExecutionContext,
                    false, false, false, false, null, true, new ObjList<>(), QUERY_POOL_NAME + '_');
            final QueryRunner.Result result = runner.run(new GeneratedQuery(literal, true).withBind(bind, names, values));
            Assert.assertTrue(result.getFailure() != null ? result.getFailure().getMessage() : "", result.isSkipped());
            Assert.assertEquals("unsatisfiable-shortcircuit SqlException", result.getSkipReason());

            // the literal form's count() of its Empty table returns one row
            final QueryRunner.Result aggregate = runner.run(new GeneratedQuery(literal.replace("*", "count()"), true)
                    .withBind(bind.replace("*", "count()"), names, values));
            Assert.assertTrue(aggregate.getFailure() != null ? aggregate.getFailure().getMessage() : "", aggregate.isSkipped());
            Assert.assertEquals("unsatisfiable-shortcircuit SqlException", aggregate.getSkipReason());
        });
    }

    @Test
    public void testUnsatisfiableIndexedWhereToleratesFilterOnlyShadowCompiles() throws Exception {
        // The contradiction on the indexed SYMBOL folds the primary's WHERE to an Empty table, so its compiler
        // never instantiates regexp_replace(), which the shadow, with no index, instantiates and fails on its pattern.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE short_primary (sym SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE short_shadow (sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE short_slave (sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final String rows = " VALUES ('a', '2024-01-01T00:00:00.000000Z'), ('b', '2024-01-01T01:00:00.000000Z')";
            execute("INSERT INTO short_primary" + rows);
            execute("INSERT INTO short_shadow" + rows);
            execute("INSERT INTO short_slave" + rows);
            final String where = " WHERE sym = 'a' AND sym = 'b' AND regexp_replace(sym, '(', 'z') = 'q'";

            assertQuery("SELECT * FROM short_primary" + where)
                    .noLeakCheck()
                    .timestamp("ts")
                    .withPlan("Empty table\n")
                    .returns("sym\tts\n");
            final String shadow = "SELECT * FROM short_shadow" + where;
            assertException(shadow, shadow.indexOf("'('") + 2, "Unclosed group near index 1");

            // a filter the binder rejects fails the primary as it fails the shadow
            final String unbound = " WHERE sym = 'a' AND sym = 'b' AND length() > 0";
            for (String table : new String[]{"short_primary", "short_shadow"}) {
                final String sql = "SELECT * FROM " + table + unbound;
                assertException(sql, sql.indexOf("length"), "function `length` requires arguments");
            }

            final ObjList<FuzzTable> tables = new ObjList<>();
            tables.add(new FuzzTable("short_primary", new ObjList<>(), "ts",
                    FuzzTableFactory.ParquetMode.NONE, null, null,
                    new FuzzTable("short_shadow", new ObjList<>(), "ts")));
            final QueryRunner runner = new QueryRunner(engine, sqlExecutionContext,
                    false, true, false, false, null, true, tables, QUERY_POOL_NAME + '_');
            final QueryRunner.Result result = runner.run(new GeneratedQuery("SELECT * FROM short_primary" + where, true));
            Assert.assertTrue(result.getFailure() != null ? result.getFailure().getMessage() : "", result.isSkipped());
            Assert.assertEquals("unsatisfiable-shortcircuit SqlException", result.getSkipReason());

            // a non-keyed aggregate of the Empty table returns one row, the aggregate of no rows
            assertQuery("SELECT count() FROM short_primary" + where)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("Count\n    Empty table\n")
                    .returns("count\n0\n");
            for (String sql : new String[]{
                    "SELECT count() FROM short_primary" + where,
                    "SELECT first(sym) a0 FROM short_primary" + where + " ORDER BY a0 DESC LIMIT 3",
                    "SELECT count_distinct(sym) a0 FROM short_primary" + where,
                    "SELECT count() a0 FROM (SELECT sym s0, ts FROM short_primary" + where + ")",
                    "SELECT sym, count() c FROM short_primary" + where + " GROUP BY ROLLUP(sym)",
                    "SELECT sym, count() c FROM short_primary" + where + " GROUP BY GROUPING SETS ((sym), (), ())",
                    "SELECT count(p.ts) a0 FROM short_primary t HORIZON JOIN short_slave p LIST (0s, 1s) AS h"
                            + " WHERE t.sym = 'a' AND t.sym = 'b' AND regexp_replace(t.sym, '(', 'z') = 'q'",
                    "SELECT first(cnt) a0 FROM (SELECT ts, sym k, count() cnt FROM short_primary" + where + " SAMPLE BY 1h ORDER BY ts, k)"
            }) {
                final QueryRunner.Result aggregate = runner.run(new GeneratedQuery(sql, true));
                Assert.assertEquals(
                        aggregate.getFailure() != null ? aggregate.getFailure().getMessage() : sql,
                        "unsatisfiable-shortcircuit SqlException",
                        aggregate.getSkipReason()
                );
            }

            // without an Empty table in the plan of the side that returned no rows, the asymmetry is a divergence
            final SqlException rejected = SqlException.$(0, "rejected");
            final QueryRunner.Outcome erroring = QueryRunner.Outcome.error(rejected, "rejected", false);
            final QueryRunner.Outcome scanned = QueryRunner.Outcome.ok(0, false, -1, false, false, false, false, false, false, new boolean[0]);
            final RowSetDigest empty = new RowSetDigest();
            Assert.assertTrue(runner.reconcilePair("q", scanned, erroring, empty, empty, true, "storage divergence", "primary", "shadow ").isFailed());
            Assert.assertTrue(runner.reconcilePair("q", erroring, scanned, empty, empty, true, "storage divergence", "primary", "shadow ").isFailed());

            // nor do rows prove it unless an aggregate of the Empty table yields them all: the CROSS JOIN's row joins
            // the aggregate's with one of another input, ROLLUP groups the row of count() rather than no rows, and
            // a run that returns a row more or fewer than the aggregate yields has rows from elsewhere
            try (RecordCursorFactory factory = select("SELECT * FROM (SELECT count() c FROM short_primary" + where + ") CROSS JOIN (SELECT 1 x)")) {
                Assert.assertEquals(-1, QueryRunner.factoryAggregateRowsOverEmptyTable(factory));
            }
            try (RecordCursorFactory factory = select("SELECT c, count() n FROM (SELECT count() c FROM short_primary" + where + ") GROUP BY ROLLUP(c)")) {
                Assert.assertEquals(-1, QueryRunner.factoryAggregateRowsOverEmptyTable(factory));
            }
            try (RecordCursorFactory factory = select("SELECT sym, count() c FROM short_primary" + where + " GROUP BY GROUPING SETS ((sym), (), ())")) {
                Assert.assertEquals(2, QueryRunner.factoryAggregateRowsOverEmptyTable(factory));
            }
            final QueryRunner.Outcome joined = QueryRunner.Outcome.ok(1, true, -1, false, false, false, false, false, false, new boolean[0]);
            final QueryRunner.Outcome oneOfTwo = QueryRunner.Outcome.ok(1, true, 2, false, false, false, false, false, false, new boolean[0]);
            final QueryRunner.Outcome twoOfOne = QueryRunner.Outcome.ok(2, true, 1, false, false, false, false, false, false, new boolean[0]);
            for (QueryRunner.Outcome succeeding : new QueryRunner.Outcome[]{joined, oneOfTwo, twoOfOne}) {
                Assert.assertTrue(runner.reconcilePair("q", succeeding, erroring, empty, empty, true, "storage divergence", "primary", "shadow ").isFailed());
                Assert.assertTrue(runner.reconcilePair("q", erroring, succeeding, empty, empty, true, "storage divergence", "primary", "shadow ").isFailed());
            }
        });
    }

    private static ObjList<FuzzTable> createTables(Rnd rnd, FuzzConfig config, SqlExecutionContext sqlExecutionContext) throws SqlException {
        final FuzzTableFactory factory = new FuzzTableFactory(config);
        final ObjList<FuzzTable> tables = new ObjList<>();
        for (int i = 0; i < config.getNumTables(); i++) {
            final FuzzTable t = factory.create(
                    rnd,
                    "fuzz_t" + i,
                    sql -> engine.execute(sql, sqlExecutionContext),
                    QueryFuzzTest::drainWalQueue
            );
            tables.add(t);
        }
        return tables;
    }

    private static void assertBinomialLowerTail(double expected, int k, int n) {
        Assert.assertEquals(expected, QueryFuzzDriver.binomialLowerTail(k, n, 0.4), expected * 1e-9);
    }

    /**
     * Returns the exact binomial lower tail: the chance that {@code n} independent draws, each a
     * success with probability {@code p}, yield at most {@code k} successes. The loop builds each
     * term from the one before in log space, because the first term, (1 - p)^n, underflows a double
     * at a few thousand draws, while the terms near {@code k} still carry the sum.
     */
    private static double binomialLowerTail(int k, int n, double p) {
        final double logOdds = Math.log(p) - Math.log1p(-p);
        double logTerm = n * Math.log1p(-p);
        double tail = Math.exp(logTerm);
        for (int i = 1; i <= k; i++) {
            logTerm += Math.log((double) (n - i + 1) / i) + logOdds;
            tail += Math.exp(logTerm);
        }
        return tail;
    }

    private static GeneratedQuery generateConcurrentQuery(Rnd rnd, ObjList<FuzzTable> tables, BindContext bindContext, FuzzConfig config) {
        return QueryGenerator.generate(
                rnd,
                tables,
                bindContext,
                false,
                false,
                config.isLatestOnEnabled(),
                config.isHorizonJoinEnabled(),
                config.isWindowJoinEnabled(),
                config.isHashJoinEnabled(),
                config.isSetOperationEnabled(),
                config.isGroupingSetsEnabled(),
                config
        );
    }

    private static boolean[] parallelFlags(SqlExecutionContext context) {
        return new boolean[]{
                context.isParallelFilterEnabled(),
                context.isParallelGroupByEnabled(),
                context.isParallelHashJoinGroupByEnabled(),
                context.isParallelHorizonJoinEnabled(),
                context.isParallelReadParquetEnabled(),
                context.isParallelTopKEnabled(),
                context.isParallelWindowJoinEnabled()
        };
    }

    private static String planOf(String sql) throws SqlException {
        try (RecordCursorFactory factory = engine.select(sql, sqlExecutionContext)) {
            TextPlanSink sink = new TextPlanSink();
            sink.of(factory, sqlExecutionContext);
            return sink.getSink().toString();
        }
    }

    private static void haltQuietly(WorkerPool pool) {
        try {
            pool.halt();
        } catch (Throwable t) {
            LOG.error().$("worker pool halt failed: ").$(t).$();
        }
    }

    private static void addRow(RowSetDigest digest, String... cells) {
        for (int i = 0; i < cells.length; i++) {
            if (digest.isFpColumn(i)) {
                digest.addDouble(fpValue(cells[i]));
            } else {
                digest.addCell(cells[i]);
            }
        }
        digest.endRow();
    }

    private static void assertRunOk(QueryRunner.Result result) {
        if (result.isFailed() || result.isSkipped()) {
            throw new AssertionError("run failed or skipped: " + result.getSkipReason(), result.getFailure());
        }
    }

    private static double fpValue(String cell) {
        try {
            return Double.parseDouble(cell);
        } catch (NumberFormatException e) {
            return Double.NaN;
        }
    }

    // Whether two rows of tab-separated cells match with the floating-point tolerance, the columns
    // of fpColumnMask typed FLOAT/DOUBLE on both sides.
    private static boolean isRowWithinFpTolerance(String a, String b, boolean[] fpColumnMask) {
        return RowSetDigest.rowsetEqualsWithFpTolerance(
                rows(fpColumnMask, a.split("\t", -1)),
                rows(fpColumnMask, b.split("\t", -1)),
                fpColumnMask
        );
    }

    // The text of one row, as RowSetDigest keeps it, without its newline.
    private static String line(String... cells) {
        final StringSink sink = new StringSink();
        for (String cell : cells) {
            RowSetDigest.appendCell(sink, cell);
            sink.put('\t');
        }
        return sink.toString();
    }

    private static SqlExecutionContextImpl newFuzzContext(int workerCount) {
        final SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, workerCount)
                .with(securityContext, new BindVariableServiceImpl(configuration), null, -1, null);
        context.initNow();
        return context;
    }

    private static void runFuzz(SqlExecutionContext sqlExecutionContext, WorkerPool writerPool, String queryWorkerNamePrefix) throws Exception {
        Long s0 = Long.getLong("questdb.fuzz.s0");
        Long s1 = Long.getLong("questdb.fuzz.s1");
        Rnd rnd = (s0 != null && s1 != null)
                ? TestUtils.generateRandom(LOG, s0, s1)
                : TestUtils.generateRandom(LOG);
        FuzzConfig config = new FuzzConfig(rnd);

        // Composite partitions ship OFF; the test defaults (Overrides) turn them ON. A per-run coin
        // here keeps both configurations fuzzed rather than pinning ON every run: on the runs that
        // draw false the suite exercises the shipped default write path - the OFF branches in
        // TableWriter and O3PartitionJob - and FuzzTableFactory's per-table backdate lands as an
        // ordinary O3 overlap rather than a composite one (its outcome feeds only diagnostics, so the
        // diff-shadow oracle holds either way). The draw comes from the same seed logged above, so a
        // red run replays it.
        boolean mergeAppendEnabled = rnd.nextBoolean();
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, mergeAppendEnabled);
        LOG.info().$("merge-append coin [mergeAppendEnabled=").$(mergeAppendEnabled).I$();

        // The tables hold too few rows to pass the default sharding threshold.
        if (rnd.nextBoolean()) {
            final int shardingThreshold = 1 + rnd.nextInt(8);
            node1.setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, shardingThreshold);
            LOG.info().$("sharding threshold coin [threshold=").$(shardingThreshold).I$();
        }

        // The VARCHAR pages of these tables are too small for the default window size. 0 decodes them whole.
        final int decodeWindowSize = rnd.nextInt(4) > 0 ? 1 + rnd.nextInt(1_000) : 0;
        node1.setProperty(PropertyKey.CAIRO_SQL_PARQUET_DECODE_WINDOW_SIZE, decodeWindowSize);
        LOG.info().$("parquet decode window [size=").$(decodeWindowSize).I$();

        if (config.getPageFrameMaxRows() > 0) {
            node1.setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 1);
            node1.setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, config.getPageFrameMaxRows());
        }

        LOG.info().$("fuzz config: tables=").$(config.getNumTables())
                .$(", rows=").$(config.getRowsPerTable())
                .$(", pageFrameMaxRows=").$(config.getPageFrameMaxRows())
                .$(", queries=").$(config.getNumQueries())
                .$(", diffJit=").$(config.isDiffJitEnabled())
                .$(", diffShadow=").$(config.isDiffShadowEnabled())
                .$(", verifyCursor=").$(config.isVerifyCursorEnabled())
                .$(", faults=").$(config.isFaultInjectionEnabled())
                .$(", faultPct=").$(config.getFaultProbabilityPct())
                .$(", parallelFaults=").$(config.isParallelFaultEnabled())
                .$(", window=").$(config.isWindowEnabled())
                .$(", latestOn=").$(config.isLatestOnEnabled())
                .$(", horizonJoin=").$(config.isHorizonJoinEnabled())
                .$(", windowJoin=").$(config.isWindowJoinEnabled())
                .$(", hashJoin=").$(config.isHashJoinEnabled())
                .$(", setOperation=").$(config.isSetOperationEnabled())
                .$(", diffFused=").$(config.isDiffFusedEnabled())
                .$(", diffStream=").$(config.isDiffStreamEnabled())
                .$(", diffMapPage=").$(config.isDiffMapPageEnabled())
                .$(", hashJoinPayload=").$(config.getHashJoinPayloadLayout() != null ? config.getHashJoinPayloadLayout().name() : "rule")
                .$(", hashJoinBuild=").$(config.getHashJoinBuildMode().name())
                .$();
        if (config.getHashJoinPayloadLayout() != null) {
            config.getHashJoinPayloadLayout().apply(node1.getConfigurationOverrides());
        }
        config.getHashJoinBuildMode().applyProperties(node1.getConfigurationOverrides());

        ObjList<FuzzTable> tables = createTables(rnd, config, sqlExecutionContext);

        // Writes are done: close the build-phase writers and halt the writer pool
        // so the query loop runs background-silent (see testQueryFuzz). A column
        // purge scheduled by the writer close is abandoned -- it only touches
        // on-disk files, which the leak oracle does not measure.
        engine.releaseInactive();
        writerPool.halt();

        QueryFuzzDriver.run(engine, sqlExecutionContext, config, rnd, tables, queryWorkerNamePrefix,
                QueryFuzzDriver.Phase.MIXED,
                queryRnd -> setProperty(PropertyKey.CAIRO_SQL_LATEST_BY_JIT_ENABLED, Boolean.toString(queryRnd.nextBoolean())));
    }

    private static String[] row(String... cells) {
        return cells;
    }

    // A result of these rows, each FLOAT/DOUBLE cell valued as its text parses.
    private static RowSetDigest rows(boolean[] fpColumnMask, String[]... rows) {
        final RowSetDigest digest = new RowSetDigest();
        digest.of(fpColumnMask);
        for (String[] row : rows) {
            addRow(digest, row);
        }
        return digest;
    }

    private static void setParallelFlags(SqlExecutionContext context, boolean[] flags) {
        context.setParallelFilterEnabled(flags[0]);
        context.setParallelGroupByEnabled(flags[1]);
        context.setParallelHashJoinGroupByEnabled(flags[2]);
        context.setParallelHorizonJoinEnabled(flags[3]);
        context.setParallelReadParquetEnabled(flags[4]);
        context.setParallelTopKEnabled(flags[5]);
        context.setParallelWindowJoinEnabled(flags[6]);
    }
}
