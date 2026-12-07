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

package io.questdb.test.griffin.model;

import io.questdb.DefaultFactoryProvider;
import io.questdb.FactoryProvider;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TickCalendarServiceFactory;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.lv.LiveViewRefreshSqlExecutionContext;
import io.questdb.cairo.mv.MatViewRefreshSqlExecutionContext;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.ExpiryPolicyFunction;
import io.questdb.griffin.engine.functions.NegatableBooleanFunction;
import io.questdb.griffin.engine.functions.StrFunction;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.griffin.engine.functions.bind.CompiledFilterTickBounds;
import io.questdb.griffin.engine.functions.bool.InTimestampTimestampFunctionFactory;
import io.questdb.griffin.model.CompiledTickExpression;
import io.questdb.griffin.model.DateVariableExpr;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.griffin.model.RuntimeIntervalModelBuilder;
import io.questdb.griffin.model.RuntimeIntrinsicIntervalModel;
import io.questdb.griffin.model.TimestampMonotonicInverter;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.datetime.NanosecondClock;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.datetime.microtime.MicrosecondClockImpl;
import io.questdb.std.datetime.nanotime.NanosecondClockImpl;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.TestTickCalendarService;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.File;

import static io.questdb.test.griffin.GriffinParserTestUtils.intervalToString;

/**
 * The SQL that the engine runs on its own, such as WAL apply, has no caller to report a failure to,
 * see {@link io.questdb.griffin.SqlExecutionContext#isBackgroundJob()}. There a tick expression
 * evaluates without the checks that depend on "now": a range that starts after it ends adds no
 * interval and the interval limit does not apply. An expression that does not parse acts as a null
 * value. A query that a user runs keeps failing on all of these.
 */
public class TickExprEngineJobTest extends AbstractCairoTest {
    private static final String LIMIT_ERROR = "produces too many intervals (max ";
    private static final Log LOG = LogFactory.getLog(TickExprEngineJobTest.class);
    private static final String RANGE_ORDER_ERROR = "Invalid date range: start is after end";
    private static final TimestampDriver[] TIMESTAMP_DRIVERS = {MicrosTimestampDriver.INSTANCE, NanosTimestampDriver.INSTANCE};
    private final LongList compileProbeIntervals = new LongList();
    private final LongList intervals = new LongList();
    private final StringSink sink = new StringSink();
    // what the fuzz test met, so that it can tell that it reached the paths it is for
    private int fuzzMalformedElementZoneRangeOrderCount;
    private int fuzzMalformedElementZoneWithoutDayCount;
    private int fuzzNotParsedCount;
    private int fuzzRangeOrderCount;
    private int fuzzRejectedSuffixCount;
    private int fuzzUnknownDayFilterOnReversedRangeCount;
    private int fuzzUnknownOffsetUnitNotParsedCount;
    private int fuzzUnknownUnitNotParsedCount;
    // the pooled objects that the tick expressions of this thread held when the test started
    private int pooledObjectsInUse;

    /**
     * A context for SQL that the engine runs on its own, such as WAL apply: a tick expression
     * evaluates in it without the checks that depend on "now", see the class comment.
     */
    public static SqlExecutionContextImpl newEngineJobContext() {
        final SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1) {
            @Override
            public boolean isBackgroundJob() {
                return true;
            }
        };
        context.with(engine.getConfiguration().getFactoryProvider().getSecurityContextFactory().getRootContext(), new BindVariableServiceImpl(configuration));
        return context;
    }

    @After
    public void assertNoPooledObjectsKept() {
        // every evaluation of the test returned the pooled objects of the parser that it took, also
        // those that failed or that an engine job treated as null
        Assert.assertEquals("pooled objects in use", pooledObjectsInUse, IntervalUtils.getPooledObjectsInUseCountForTesting());
    }

    @Before
    public void capturePooledObjectsInUse() {
        pooledObjectsInUse = IntervalUtils.getPooledObjectsInUseCountForTesting();
    }

    @Test
    public void testCompileTimeValidationRespectsCustomConfigurationClock() throws Exception {
        // Embedded Java engines with custom CairoConfiguration clocks must validate date-variable
        // TICK literals against those clocks rather than the host OS wall clock on the singleton
        // timestamp drivers.
        assertMemoryLeak(() -> {
            final String[] dowTags = {"MON", "TUE", "WED", "THU", "FRI", "SAT", "SUN"};
            ((MicrosTimestampDriver) MicrosTimestampDriver.INSTANCE).setTicker(MicrosecondClockImpl.INSTANCE);
            ((NanosTimestampDriver) NanosTimestampDriver.INSTANCE).setTicker(NanosecondClockImpl.INSTANCE);
            try {
                final long hostNowMicros = MicrosecondClockImpl.INSTANCE.getTicks();
                final int hostDow = Micros.getDayOfWeek(hostNowMicros);
                final String hostDowTag = dowTags[hostDow - 1];
                // One day earlier than the host OS clock yields 1,024 matches for #hostDowTag
                // instead of 1,025 at hostNowMicros.
                final long customMicros = hostNowMicros - Micros.DAY_MICROS;
                final long customDayStart = Micros.floorDD(customMicros);
                final long matchingWedMicros = customDayStart + Micros.DAY_MICROS + 12 * Micros.HOUR_MICROS;
                final long nonMatchingMicros = customDayStart + 12 * Micros.HOUR_MICROS;
                final String matchingWedIso = Micros.toUSecString(matchingWedMicros);
                final String nonMatchingIso = Micros.toUSecString(nonMatchingMicros);
                final String tickDow = "[$today..$today + 7168d]#" + hostDowTag;

                // 2020-01-01 + 240y = 2260 (within TIMESTAMP_NS range), whereas the current host
                // year + 240y overflows 2262-04-11.
                final long customNanos = NanosTimestampDriver.INSTANCE.parseFloorLiteral("2020-01-01T00:00:00.000000000Z");

                final File dbDir = temp.newFolder("custom_tick_clock_db");
                final DefaultCairoConfiguration customConf = new DefaultCairoConfiguration(dbDir.getAbsolutePath()) {
                    @Override
                    public MicrosecondClock getMicrosecondClock() {
                        return () -> customMicros;
                    }

                    @Override
                    public NanosecondClock getNanosecondClock() {
                        return () -> customNanos;
                    }
                };

                try (
                        CairoEngine customEngine = new CairoEngine(customConf);
                        SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(customEngine, 1)
                ) {
                    ctx.with(AllowAllSecurityContext.INSTANCE);
                    ctx.initNow();
                    customEngine.execute("CREATE TABLE t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                    customEngine.execute(
                            "INSERT INTO t VALUES ('" + nonMatchingIso + "', 1), ('" + matchingWedIso + "', 2)",
                            ctx
                    );
                    customEngine.execute("CREATE TABLE t_nond (ts TIMESTAMP, v INT)", ctx);
                    customEngine.execute(
                            "INSERT INTO t_nond VALUES ('" + nonMatchingIso + "', 1), ('" + matchingWedIso + "', 2)",
                            ctx
                    );
                    customEngine.execute("CREATE TABLE t_ns (ts TIMESTAMP_NS, v INT) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                    customEngine.execute(
                            "INSERT INTO t_ns VALUES ('2259-12-31T12:00:00.000000000Z', 1), ('2260-01-01T12:00:00.000000000Z', 2)",
                            ctx
                    );
                    customEngine.execute("CREATE TABLE t_ns_nond (ts TIMESTAMP_NS, v INT)", ctx);
                    customEngine.execute(
                            "INSERT INTO t_ns_nond VALUES ('2259-12-31T12:00:00.000000000Z', 1), ('2260-01-01T12:00:00.000000000Z', 2)",
                            ctx
                    );

                    final String expectedMatch = "v\n2\n";
                    final String expectedExclude = "v\n1\n";

                    // Designated timestamp: IN, NOT IN, !=, OR, constant function IN/NOT IN, monotonic inversion.
                    assertQuery("SELECT v FROM t WHERE ts IN '" + tickDow + "'")
                            .withEngine(customEngine).withContext(ctx).noLeakCheck().returns(expectedMatch);
                    assertQuery("SELECT v FROM t WHERE ts NOT IN '" + tickDow + "'")
                            .withEngine(customEngine).withContext(ctx).noLeakCheck().returns(expectedExclude);
                    assertQuery("SELECT v FROM t WHERE ts != '" + tickDow + "'")
                            .withEngine(customEngine).withContext(ctx).noLeakCheck().returns(expectedExclude);
                    assertQuery("SELECT v FROM t WHERE ts IN '2010-01-01' OR ts IN '" + tickDow + "'")
                            .withEngine(customEngine).withContext(ctx).noLeakCheck().returns(expectedMatch);
                    assertQuery("SELECT v FROM t WHERE ts IN concat('[', '$today..$today + 7168d]#" + hostDowTag + "')")
                            .withEngine(customEngine).withContext(ctx).noLeakCheck().returns(expectedMatch);
                    assertQuery("SELECT v FROM t WHERE ts NOT IN concat('[', '$today..$today + 7168d]#" + hostDowTag + "')")
                            .withEngine(customEngine).withContext(ctx).noLeakCheck().returns(expectedExclude);
                    assertQuery("SELECT v FROM t WHERE dateadd('h', 1, ts) IN '" + tickDow + "'")
                            .withEngine(customEngine).withContext(ctx).noLeakCheck().returns(expectedMatch);

                    // Non-designated timestamp (InTimestampTimestampFunctionFactory).
                    assertQuery("SELECT v FROM t_nond WHERE ts IN '" + tickDow + "'")
                            .withEngine(customEngine).withContext(ctx).noLeakCheck().returns(expectedMatch);

                    // TIMESTAMP_NS year-2262 boundary on designated and non-designated columns.
                    assertQuery("SELECT v FROM t_ns WHERE ts IN '$today + 240y'")
                            .withEngine(customEngine).withContext(ctx).noLeakCheck().returns(expectedMatch);
                    assertQuery("SELECT v FROM t_ns_nond WHERE ts IN '$today + 240y'")
                            .withEngine(customEngine).withContext(ctx).noLeakCheck().returns(expectedMatch);
                }
            } finally {
                ((MicrosTimestampDriver) MicrosTimestampDriver.INSTANCE).setTicker(testMicrosClock);
                ((NanosTimestampDriver) NanosTimestampDriver.INSTANCE).setTicker(testNanoClock);
            }
        });
    }

    @Test
    public void testCompileTimeValidationRespectsSetNowAndFixClock() throws Exception {
        // Compile-time validation obeys setNowAndFixClock() in both directions: accepting queries
        // that are valid at the pinned clock when the wall clock has moved past the boundary, and
        // rejecting queries that exceed the limit at the pinned clock when the wall clock has not.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('2026-06-16T12:00:00.000000Z', 1),
                        ('2026-06-17T12:00:00.000000Z', 2)
                    """);
            execute("CREATE TABLE t_nond (ts TIMESTAMP, v INT)");
            execute("""
                    INSERT INTO t_nond VALUES
                        ('2026-06-16T12:00:00.000000Z', 1),
                        ('2026-06-17T12:00:00.000000Z', 2)
                    """);

            final long tuesday = MicrosFormatUtils.parseTimestamp("2026-06-16T23:59:59.000000Z");
            final long wednesday = MicrosFormatUtils.parseTimestamp("2026-06-17T00:00:00.000000Z");
            final String tickWed = "[$today..$today + 7168d]#WED";
            final String limitError = "Date range expansion produces too many intervals (max 1024)";

            try (SqlExecutionContextImpl fixedCtx = new SqlExecutionContextImpl(engine, 1)) {
                fixedCtx.with(securityContext, bindVariableService, null);

                // Wall clock on Wednesday (1,025 Wednesdays), pinned clock on Tuesday (1,024).
                setCurrentMicros(wednesday);
                fixedCtx.setNowAndFixClock(tuesday, ColumnType.TIMESTAMP_MICRO);
                assertQuery("SELECT v FROM t WHERE ts IN '" + tickWed + "'")
                        .withContext(fixedCtx).noLeakCheck().returns("v\n2\n");
                assertQuery("SELECT v FROM t_nond WHERE ts IN '" + tickWed + "'")
                        .withContext(fixedCtx).noLeakCheck().returns("v\n2\n");
                assertQuery("SELECT v FROM t WHERE ts != '" + tickWed + "'")
                        .withContext(fixedCtx).noLeakCheck().returns("v\n1\n");
                assertQuery("SELECT v FROM t WHERE dateadd('h', 1, ts) IN '" + tickWed + "'")
                        .withContext(fixedCtx).noLeakCheck().returns("v\n2\n");

                // Wall clock on Tuesday (1,024 Wednesdays), pinned clock on Wednesday (1,025).
                setCurrentMicros(tuesday);
                fixedCtx.setNowAndFixClock(wednesday, ColumnType.TIMESTAMP_MICRO);
                assertQuery("SELECT v FROM t WHERE ts IN '" + tickWed + "'")
                        .withContext(fixedCtx).noLeakCheck().fails(28, limitError);
                assertQuery("SELECT v FROM t_nond WHERE ts IN '" + tickWed + "'")
                        .withContext(fixedCtx).noLeakCheck().fails(33, limitError);
                assertQuery("SELECT v FROM t WHERE ts != '" + tickWed + "'")
                        .withContext(fixedCtx).noLeakCheck().fails(28, limitError);
                assertQuery("SELECT v FROM t WHERE dateadd('h', 1, ts) IN '" + tickWed + "'")
                        .withContext(fixedCtx).noLeakCheck().fails(45, limitError);

                // Empty interval set + non-deterministic view rejection also validates against the pinned clock.
                // WhereClauseParser processes AND conjuncts right-to-left, so the trailing disjoint
                // intervals empty the builder before the leading TICK predicate runs.
                fixedCtx.setAllowNonDeterministicFunction(false);
                try {
                    assertQuery("SELECT v FROM t WHERE ts IN '" + tickWed + "' AND ts IN '2024-01-01' AND ts IN '2024-01-02'")
                            .withContext(fixedCtx).noLeakCheck().fails(28, limitError);
                    assertQuery("SELECT v FROM t WHERE ts NOT IN '" + tickWed + "' AND ts IN '2024-01-01' AND ts IN '2024-01-02'")
                            .withContext(fixedCtx).noLeakCheck().fails(32, limitError);

                    // At Tuesday's pinned clock, validation succeeds and the non-deterministic check fires instead.
                    setCurrentMicros(wednesday);
                    fixedCtx.setNowAndFixClock(tuesday, ColumnType.TIMESTAMP_MICRO);
                    assertQuery("SELECT v FROM t WHERE ts IN '" + tickWed + "' AND ts IN '2024-01-01' AND ts IN '2024-01-02'")
                            .withContext(fixedCtx).noLeakCheck().fails(28, "non-deterministic");
                    assertQuery("SELECT v FROM t WHERE ts NOT IN '" + tickWed + "' AND ts IN '2024-01-01' AND ts IN '2024-01-02'")
                            .withContext(fixedCtx).noLeakCheck().fails(32, "non-deterministic");
                } finally {
                    fixedCtx.setAllowNonDeterministicFunction(true);
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testCompiledFilterTickBoundsMemoizationRespectsLeniency() throws Exception {
        assertMemoryLeak(() -> {
            try (
                    SqlExecutionContextImpl user = new SqlExecutionContextImpl(engine, 1);
                    SqlExecutionContextImpl engineJob = newEngineJobContext()
            ) {
                user.with(securityContext, bindVariableService, null);
                for (TimestampDriver driver : TIMESTAMP_DRIVERS) {
                    final int tsType = driver.getTimestampType();
                    final long reversedNow = driver.parseFloorLiteral("2025-05-01T06:00:00.000000Z");
                    final long validNow = driver.parseFloorLiteral("2025-05-01T18:00:00.000000Z");
                    for (boolean isDate : new boolean[]{false, true}) {
                        if (isDate && ColumnType.isTimestampNano(tsType)) {
                            continue;
                        }
                        try (CompiledTickExpression compiled = compile(driver, "$today+12h..$now")) {
                            final CompiledFilterTickBounds bounds = new CompiledFilterTickBounds(compiled, tsType, 1, isDate);

                            // Compile-probe lenient evaluation populates the cache at reversedNow.
                            user.setNowAndFixClock(reversedNow, tsType);
                            user.setCompileProbe(true);
                            final long evalsBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
                            bounds.init(user);
                            Assert.assertEquals(0, bounds.getIntervalCount());
                            Assert.assertEquals(Long.MAX_VALUE, bounds.getBound(0));
                            Assert.assertEquals(Long.MIN_VALUE, bounds.getBound(1));
                            Assert.assertEquals(evalsBefore + 1, CompiledTickExpression.getEvaluateCallCountForTesting());

                            // A second lenient call at the same (now, isLenient) hits the cache.
                            bounds.init(user);
                            Assert.assertEquals(evalsBefore + 1, CompiledTickExpression.getEvaluateCallCountForTesting());

                            // Switching to strict mode at the exact same now must re-evaluate and fail.
                            user.setCompileProbe(false);
                            for (int attempt = 0; attempt < 2; attempt++) {
                                try {
                                    bounds.init(user);
                                    Assert.fail("strict init must reject reversed range");
                                } catch (CairoException e) {
                                    TestUtils.assertContains(e.getFlyweightMessage(), RANGE_ORDER_ERROR);
                                }
                            }

                            // Background-job lenient -> user strict at the exact same now must also fail.
                            engineJob.setNowAndFixClock(reversedNow, tsType);
                            bounds.init(engineJob);
                            Assert.assertEquals(0, bounds.getIntervalCount());
                            try {
                                bounds.init(user);
                                Assert.fail("user init after engine-job lenient init must reject reversed range");
                            } catch (CairoException e) {
                                TestUtils.assertContains(e.getFlyweightMessage(), RANGE_ORDER_ERROR);
                            }

                            // TICK_EVAL_DEFER_RANGE_ORDER (non-lenient, range-order deferred) caches
                            // empty bounds at reversedNow, hits on repeat, and re-evaluates to fail
                            // when switched to strict or default at the exact same now.
                            user.setTickEvaluationMode(IntervalUtils.TICK_EVAL_DEFER_RANGE_ORDER);
                            final long evalsBeforeDefer = CompiledTickExpression.getEvaluateCallCountForTesting();
                            bounds.init(user);
                            Assert.assertEquals(0, bounds.getIntervalCount());
                            Assert.assertEquals(evalsBeforeDefer + 1, CompiledTickExpression.getEvaluateCallCountForTesting());
                            bounds.init(user);
                            Assert.assertEquals(evalsBeforeDefer + 1, CompiledTickExpression.getEvaluateCallCountForTesting());
                            user.setTickEvaluationMode(IntervalUtils.TICK_EVAL_STRICT);
                            try {
                                bounds.init(user);
                                Assert.fail("strict mode after deferred range-order init must reject reversed range");
                            } catch (CairoException e) {
                                TestUtils.assertContains(e.getFlyweightMessage(), RANGE_ORDER_ERROR);
                            }
                            user.setTickEvaluationMode(IntervalUtils.TICK_EVAL_DEFAULT);

                            // Valid strict -> lenient -> strict at the same now preserves exact bounds and caches matching pairs.
                            user.setNowAndFixClock(validNow, tsType);
                            bounds.init(user);
                            Assert.assertEquals(1, bounds.getIntervalCount());
                            final long strictLo = bounds.getBound(0);
                            final long strictHi = bounds.getBound(1);
                            final long evalsAfterStrict = CompiledTickExpression.getEvaluateCallCountForTesting();
                            bounds.init(user);
                            Assert.assertEquals(evalsAfterStrict, CompiledTickExpression.getEvaluateCallCountForTesting());

                            user.setCompileProbe(true);
                            bounds.init(user);
                            Assert.assertEquals(evalsAfterStrict + 1, CompiledTickExpression.getEvaluateCallCountForTesting());
                            Assert.assertEquals(1, bounds.getIntervalCount());
                            Assert.assertEquals(strictLo, bounds.getBound(0));
                            Assert.assertEquals(strictHi, bounds.getBound(1));

                            // Advancing now while cached must re-evaluate even when leniency is unchanged.
                            user.setNowAndFixClock(validNow + driver.fromMillis(1), tsType);
                            bounds.init(user);
                            Assert.assertEquals(evalsAfterStrict + 2, CompiledTickExpression.getEvaluateCallCountForTesting());
                            Assert.assertEquals(1, bounds.getIntervalCount());
                            Assert.assertEquals(strictLo, bounds.getBound(0));
                            Assert.assertEquals(strictHi + (isDate ? 1L : driver.fromMillis(1)), bounds.getBound(1));
                            user.setCompileProbe(false);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testCompileProbeIsLenientAndMetadataProbeIsNot() throws Exception {
        // A cursor that the compiler holds to inspect a query evaluates a tick expression as an
        // engine job does: at 03:00 the range from 09:30 to "now" adds no interval. A metadata
        // probe, which view auditing reads, does not change the checks of a user's context.
        assertMemoryLeak(() -> {
            try (SqlExecutionContextImpl user = new SqlExecutionContextImpl(engine, 1)) {
                user.with(securityContext, bindVariableService, null);
                for (TimestampDriver driver : TIMESTAMP_DRIVERS) {
                    user.setNowAndFixClock(driver.parseFloorLiteral("2024-01-02T03:00:00.000000Z"), driver.getTimestampType());
                    try (CompiledTickExpression compiled = compile(driver, "$today + 570m..$now")) {
                        user.setCompileProbe(true);
                        compiled.init(null, user);
                        intervals.clear();
                        // it appends no interval, and what the caller appended before stays
                        intervals.add(1L, 2L);
                        compiled.evaluate(intervals);
                        Assert.assertEquals(2, intervals.size());
                        Assert.assertEquals(1, intervals.getQuick(0));
                        Assert.assertEquals(2, intervals.getQuick(1));
                        user.setCompileProbe(false);

                        for (boolean isMetadataProbe : new boolean[]{true, false}) {
                            user.setMetadataProbe(isMetadataProbe);
                            compiled.init(null, user);
                            intervals.clear();
                            try {
                                compiled.evaluate(intervals);
                                Assert.fail("metadata probe: " + isMetadataProbe);
                            } catch (CairoException e) {
                                TestUtils.assertEquals(RANGE_ORDER_ERROR, e.getFlyweightMessage());
                                Assert.assertEquals(0, e.getPosition());
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testEngineContextsTreatRowValueThatDoesNotParseAsNull() throws Exception {
        // The live view refresh and the view compiler run SQL on the engine's behalf too, as WAL
        // apply and the materialized view refresh do, which WalTickExprTest and MatViewTickExprTest
        // cover
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, s STRING) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-02T08:00:00.000000Z', '2024-01-02'),
                    ('2024-01-02T09:00:00.000000Z', 'garbage')
                    """);
            drainWalQueue();
            try (
                    SqlExecutionContextImpl liveViewRefresh = new LiveViewRefreshSqlExecutionContext(engine, 1);
                    SqlExecutionContextImpl viewCompiler = engine.createViewCompilerContext(1)
            ) {
                for (SqlExecutionContextImpl context : new SqlExecutionContextImpl[]{liveViewRefresh, viewCompiler}) {
                    // IN matches the row whose value parses, NOT IN the row whose value does not
                    for (String query : new String[]{"SELECT ts FROM base WHERE ts IN s", "SELECT ts FROM base WHERE ts NOT IN s"}) {
                        try (RecordCursorFactory factory = select(query, context)) {
                            assertFactory(factory)
                                    .withContext(context)
                                    .timestamp("ts")
                                    .returns(query.contains("NOT")
                                            ? "ts\n2024-01-02T09:00:00.000000Z\n"
                                            : "ts\n2024-01-02T08:00:00.000000Z\n");
                        }
                    }
                }
            }
            // a user's query fails on the value
            assertExceptionNoLeakCheck("SELECT ts FROM base WHERE ts IN s", 32, "Invalid date: garbage");
        });
    }

    @Test
    public void testEngineJobCompilesWithoutValidating() throws Exception {
        // The engine compiles SQL on its own that the statement of a user validated as it compiled,
        // against another "now" possibly, so it does not validate it again: a literal that does not
        // parse, or that has too many intervals, compiles there, and evaluates as the class comment
        // describes
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT timestamp_sequence('2024-01-01T00:00:00.000000Z', 3_600_000_000L) ts
                        FROM long_sequence(96)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z"));
            try (SqlExecutionContextImpl engineJob = newEngineJobContext()) {
                engineJob.setNowAndFixClock(MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z"), ColumnType.TIMESTAMP_MICRO);
                final String malformed = "'[$today,garbage]T[09:00,10:00]'";
                final String overLimit = "'[$today..$today + 2000d]T09:00'";
                // a duration unit and an offset unit that the timestamp drivers do not add
                final String unknownUnit = "'$today;1x'";
                final String unknownOffsetUnit = "'$now - 1H'";
                final String[][] queries = {
                        // a null value: IN matches nothing, NOT IN everything
                        {"SELECT count() FROM t WHERE ts IN " + malformed, "0"},
                        {"SELECT count() FROM t WHERE ts NOT IN " + malformed, "96"},
                        {"SELECT count() FROM t WHERE ts IN " + malformed + " OR ts = '2024-01-03T09:00:00.000000Z'", "1"},
                        // 09:00 on each day from 2024-01-02 on
                        {"SELECT count() FROM t WHERE ts IN " + overLimit, "3"},
                        // the same, pushed below the dateadd(): 10:00 on each day from 2024-01-02 on
                        {"SELECT count() FROM (SELECT dateadd('h', -1, ts) tt FROM t) WHERE tt IN " + overLimit, "3"},
                        // and the offset of the scan that the optimiser writes for a constant bound,
                        // written by hand around the date variable: the same rows
                        {"SELECT count() FROM t WHERE and_offset(ts IN " + overLimit + ", 'h', 1)", "3"},
                        // a null value, the same as the malformed expression
                        {"SELECT count() FROM t WHERE ts IN " + unknownUnit, "0"},
                        {"SELECT count() FROM t WHERE ts NOT IN " + unknownUnit, "96"},
                        {
                                "SELECT count() FROM t WHERE ts IN " + unknownUnit
                                        + " OR ts = '2024-01-03T09:00:00.000000Z'",
                                "1"
                        },
                        {"SELECT count() FROM t WHERE ts IN " + unknownOffsetUnit, "0"},
                        {"SELECT count() FROM t WHERE ts NOT IN " + unknownOffsetUnit, "96"},
                        {
                                "SELECT count() FROM t WHERE ts IN " + unknownOffsetUnit
                                        + " OR ts = '2024-01-03T09:00:00.000000Z'",
                                "1"
                        }
                };
                for (String[] query : queries) {
                    try (RecordCursorFactory factory = select(query[0], engineJob)) {
                        assertFactory(factory)
                                .withContext(engineJob)
                                .noRandomAccess()
                                .expectSize()
                                .returns("count\n" + query[1] + "\n");
                    }
                }
                // a user's query does not compile
                for (String query : new String[]{queries[0][0], queries[3][0], queries[4][0], queries[5][0]}) {
                    try (RecordCursorFactory ignore = select(query)) {
                        Assert.fail(query);
                    } catch (SqlException e) {
                        Assert.assertEquals(query, query.indexOf("'["), e.getPosition());
                    }
                }
                for (String query : new String[]{queries[6][0], queries[7][0], queries[8][0]}) {
                    try (RecordCursorFactory ignore = select(query)) {
                        Assert.fail(query);
                    } catch (SqlException e) {
                        TestUtils.assertEquals(query, "Invalid duration unit: x", e.getFlyweightMessage());
                        Assert.assertEquals(query, query.indexOf(unknownUnit), e.getPosition());
                    }
                }
                for (String query : new String[]{queries[9][0], queries[10][0], queries[11][0]}) {
                    try (RecordCursorFactory ignore = select(query)) {
                        Assert.fail(query);
                    } catch (SqlException e) {
                        TestUtils.assertEquals(query, "Invalid time unit: H", e.getFlyweightMessage());
                        Assert.assertEquals(query, query.indexOf(unknownOffsetUnit) + 8, e.getPosition());
                    }
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testEngineJobFuzz() throws Exception {
        // Relaxing a check changes the result only where that check fires, an engine job
        // evaluates the compiled form of a literal the way the parser does without the checks,
        // and a cursor that the compiler holds to inspect a query evaluates it as the engine job
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            final StringSink expression = new StringSink();
            try (
                    SqlExecutionContextImpl engineJob = newEngineJobContext();
                    SqlExecutionContextImpl compileProbe = new SqlExecutionContextImpl(engine, 1)
            ) {
                compileProbe.with(securityContext, bindVariableService, null);
                compileProbe.setCompileProbe(true);
                for (TimestampDriver driver : TIMESTAMP_DRIVERS) {
                    // enough expressions for each kind that the assertions below count to come up
                    // in every run, the rarest, a range of business days without a day with a
                    // timezone that does not parse, some 40 times
                    for (int i = 0; i < 6_000; i++) {
                        expression.clear();
                        final boolean isMalformed = TickExprTest.appendRandomTickExpr(rnd, expression);
                        for (String now : TickExprTest.FUZZ_NOWS) {
                            assertChecksAgree(driver, engineJob, compileProbe, expression.toString(), isMalformed, driver.parseFloorLiteral(now));
                        }
                    }
                }
            }
            // the generator makes ranges that start after they end, malformed expressions that
            // only the form parsing on every evaluation lets through, durations with a unit that
            // the timestamp drivers do not add, texts after the first ';' that do not parse, and
            // timezones of an element that do not parse on ranges that start after they end and
            // on ranges of business days that hold no business day, and day filters of an element
            // that do not parse on ranges between two points in time that start after they end
            LOG.info().$("engine job fuzz done [rangeOrder=").$(fuzzRangeOrderCount)
                    .$(", notParsed=").$(fuzzNotParsedCount)
                    .$(", unknownUnitNotParsed=").$(fuzzUnknownUnitNotParsedCount)
                    .$(", unknownOffsetUnitNotParsed=").$(fuzzUnknownOffsetUnitNotParsedCount)
                    .$(", rejectedSuffix=").$(fuzzRejectedSuffixCount)
                    .$(", malformedElementZoneRangeOrder=").$(fuzzMalformedElementZoneRangeOrderCount)
                    .$(", malformedElementZoneWithoutDay=").$(fuzzMalformedElementZoneWithoutDayCount)
                    .$(", unknownDayFilterOnReversedRange=").$(fuzzUnknownDayFilterOnReversedRangeCount)
                    .I$();
            Assert.assertTrue(fuzzRangeOrderCount > 0);
            Assert.assertTrue(fuzzNotParsedCount > 0);
            Assert.assertTrue(fuzzUnknownUnitNotParsedCount > 0);
            Assert.assertTrue(fuzzUnknownOffsetUnitNotParsedCount > 0);
            Assert.assertTrue(fuzzRejectedSuffixCount > 0);
            Assert.assertTrue(fuzzMalformedElementZoneRangeOrderCount > 0);
            Assert.assertTrue(fuzzMalformedElementZoneWithoutDayCount > 0);
            Assert.assertTrue(fuzzUnknownDayFilterOnReversedRangeCount > 0);
        });
    }

    @Test
    public void testExpressionThatDoesNotParseActsAsNull() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlExecutionContextImpl engineJob = newEngineJobContext()) {
                for (TimestampDriver driver : TIMESTAMP_DRIVERS) {
                    // forms that parse on every evaluation, which a WAL may hold from before SQL
                    // validated them as it compiled
                    for (String expression : new String[]{
                            "[$today,garbage]T[09:00,10:00]",
                            "$todayT[09,14]:[00,99]",
                            "[$today]T[09:00@Bogus/Zone]",
                            "[$today]T[25:00@Europe/London]",
                            "[$today, 2024-01-03]T[09:00@Bogus/Zone]",
                            // a range between two points in time, with a duration that does not parse
                            "[$now - 1h..$now@+00:00];1h#Tue",
                            "[$now - 1h..$now@+00:00];1h;1d",
                            // a static element with a time part of its own that starts with a
                            // bracket, under a time of the list
                            "[2024-01T[09:00,10:00], $today]T10:00",
                            "[2024-01-05T[09:00], $today]T10:00",
                            // a range that starts after it ends at 03:00, with a timezone or day
                            // filter of its element that does not parse, whatever the other
                            // elements
                            "[$tomorrow..$today@Bogus/Zone]",
                            "[$tomorrow..$today@Bogus/Zone, $tomorrow]",
                            "[$today + 570m..$now@Bogus/Zone]",
                            "[$today..$now - 4h#Xyz]",
                            "[$today + 570m..$now#Xyz]",
                            // a range between two points in time that adds an interval, with a day
                            // filter of its element that does not parse, and with a timezone that
                            // does not parse before a day filter that does
                            "[$now - 2h..$now#Xyz]",
                            "[$now - 2h..$now@Bogus/Zone#Mon]"
                    }) {
                        try (CompiledTickExpression compiled = compile(driver, expression)) {
                            engineJob.setNowAndFixClock(driver.parseFloorLiteral("2024-01-02T03:00:00.000000Z"), driver.getTimestampType());
                            compiled.init(null, engineJob);
                            intervals.clear();
                            // it appends no interval, and what the caller appended before stays
                            intervals.add(1L, 2L);
                            compiled.evaluate(intervals);
                            Assert.assertEquals(expression, 2, intervals.size());
                            Assert.assertEquals(1, intervals.getQuick(0));
                            Assert.assertEquals(2, intervals.getQuick(1));
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testIntervalLimitDoesNotApply() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlExecutionContextImpl engineJob = newEngineJobContext()) {
                for (TimestampDriver driver : TIMESTAMP_DRIVERS) {
                    final long now = driver.parseFloorLiteral("2024-01-02T03:00:00.000000Z");
                    // the compiled form: 2,001 days
                    assertEngineJobIntervalCount(driver, engineJob, now, "[$today..$today + 2000d]T09:00", 2001);
                    // a time list on each of 601 days: 1,202 intervals
                    assertEngineJobIntervalCount(driver, engineJob, now, "$today..$today + 600dT[09:00,15:00]", 1202);
                    // the form that parses on every evaluation: 601 days and one more, of 2 slots
                    assertEngineJobIntervalCount(driver, engineJob, now, "[$today..$today + 600d, 2024-01-01]T[09:00,10:00]", 1204);
                }
            }
        });
    }

    @Test
    public void testIntervalLimitDoesNotApplyToDateRangeMerges() throws Exception {
        // A user's query merges a date range on the days where the merged and the new intervals
        // together exceed the limit, to fail where the parser does. Without the limit, the range
        // merges only once the new intervals are as many as the merged ones.
        assertMemoryLeak(() -> {
            final CairoConfiguration limit300 = tickCalendarConfiguration(256, 300);
            final String expression = "[$today-300d..$today]T09:00;1h";
            try (SqlExecutionContextImpl engineJob = newEngineJobContext()) {
                for (TimestampDriver driver : TIMESTAMP_DRIVERS) {
                    final long now = driver.parseFloorLiteral("2025-01-24T12:00:00.000000Z");
                    try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, limit300, expression, 0, expression.length(), 0)) {
                        engineJob.setNowAndFixClock(now, driver.getTimestampType());
                        compiled.init(null, engineJob);
                        final long countBefore = compiled.getRangeMergeIntervalCountForTesting();
                        intervals.clear();
                        compiled.evaluate(intervals);
                        // 301 days from 2024-03-30: a union of the first 256, and the other 45 meet
                        // only in the final union
                        Assert.assertEquals(256, compiled.getRangeMergeIntervalCountForTesting() - countBefore);
                        Assert.assertEquals(2 * 301, intervals.size());
                        Assert.assertEquals(driver.parseFloorLiteral("2024-03-30T09:00:00.000000Z"), intervals.getQuick(0));
                        Assert.assertEquals(driver.parseFloorLiteral("2025-01-24T10:00:00.000000Z") - 1, intervals.getLast());
                    }
                }
            }
        });
    }

    @Test
    public void testIntervalScanOfExpressionThatDoesNotParse() throws Exception {
        // A WAL written before SQL validated literals as it compiled can hold one that does not
        // parse. An engine job evaluates it as a null value in the interval scan: an intersection
        // with it is empty, a subtraction of it leaves every timestamp, and a union with it keeps
        // the other side. The inverter of a monotonic function of the timestamp adds no interval.
        assertMemoryLeak(() -> {
            final String malformed = "[$today,garbage]T[09:00,10:00]";
            final TimestampDriver driver = MicrosTimestampDriver.INSTANCE;
            final RuntimeIntervalModelBuilder builder = new RuntimeIntervalModelBuilder();
            try (SqlExecutionContextImpl engineJob = newEngineJobContext()) {
                engineJob.setNowAndFixClock(driver.parseFloorLiteral("2024-01-02T03:00:00.000000Z"), driver.getTimestampType());

                builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration, false);
                builder.intersectIntervals(malformed, 0, malformed.length(), 0, false);
                assertIntervalModel(builder, engineJob);

                builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration, false);
                builder.intersectIntervals("$today", 0, 6, 0, false);
                builder.subtractIntervals(malformed, 0, malformed.length(), 0, false);
                assertIntervalModel(builder, engineJob, driver.parseFloorLiteral("2024-01-02T00:00:00.000000Z"), driver.parseFloorLiteral("2024-01-02T23:59:59.999999Z"));

                builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration, false);
                builder.subtractIntervals(malformed, 0, malformed.length(), 0, false);
                assertIntervalModel(builder, engineJob, Long.MIN_VALUE, Long.MAX_VALUE);

                builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration, false);
                builder.unionIntervals("$tomorrow", 0, 9, 0, false);
                builder.unionIntervals(malformed, 0, malformed.length(), 0, false);
                assertIntervalModel(builder, engineJob, driver.parseFloorLiteral("2024-01-03T00:00:00.000000Z"), driver.parseFloorLiteral("2024-01-03T23:59:59.999999Z"));

                // an OR intersects with its first branch, and unions the others
                builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration, false);
                builder.intersectIntervals(malformed, 0, malformed.length(), 0, false);
                builder.unionIntervals("$tomorrow", 0, 9, 0, false);
                assertIntervalModel(builder, engineJob, driver.parseFloorLiteral("2024-01-03T00:00:00.000000Z"), driver.parseFloorLiteral("2024-01-03T23:59:59.999999Z"));

                final TimestampFunction head = new TimestampFunction(ColumnType.TIMESTAMP) {
                    @Override
                    public long getTimestamp(Record rec) {
                        return 0;
                    }
                };
                try (TimestampMonotonicInverter inverter = new TimestampMonotonicInverter(head, compile(driver, malformed), driver, false, 0)) {
                    inverter.init(null, engineJob);
                    intervals.clear();
                    inverter.evaluate(intervals);
                    Assert.assertEquals(0, intervals.size());
                }
            } finally {
                builder.clear();
            }
        });
    }

    @Test
    public void testInvertedRangeAddsNoInterval() throws Exception {
        // At 03:00 a range from 09:30 to now starts after it ends. In an engine job it adds no
        // interval, and the other elements of the expression keep theirs.
        assertMemoryLeak(() -> {
            try (SqlExecutionContextImpl engineJob = newEngineJobContext()) {
                for (TimestampDriver driver : TIMESTAMP_DRIVERS) {
                    final long now = driver.parseFloorLiteral("2024-01-02T03:00:00.000000Z");
                    final long tomorrow = driver.parseFloorLiteral("2024-01-03T00:00:00.000000Z");
                    final long nineAm = driver.parseFloorLiteral("2024-01-03T09:00:00.000000Z");
                    final long tenAm = driver.parseFloorLiteral("2024-01-03T10:00:00.000000Z");
                    final long minute = driver.fromMinutes(1) - 1;
                    // the compiled form
                    assertEngineJobIntervals(driver, engineJob, now, "$today + 570m..$now");
                    assertEngineJobIntervals(driver, engineJob, now, "[$tomorrow..$today]");
                    assertEngineJobIntervals(driver, engineJob, now, "[$now..$now - 1h]");
                    assertEngineJobIntervals(driver, engineJob, now, "[$tomorrow..$today, $tomorrow]", tomorrow, driver.endOfDay(tomorrow));
                    assertEngineJobIntervals(driver, engineJob, now, "[$today + 570m..$now, $tomorrow]T09:00", nineAm, nineAm + minute);
                    // with a timezone of the element that parses, which SQL parses on every
                    // evaluation
                    assertEngineJobIntervals(driver, engineJob, now, "[$tomorrow..$today@+02:00, $tomorrow]", tomorrow, driver.endOfDay(tomorrow));
                    assertEngineJobIntervals(driver, engineJob, now, "[$today + 570m..$now@+00:00, $tomorrow]T09:00", nineAm, nineAm + minute);
                    // the intervals that the caller appended before stay, as when an interval scan
                    // evaluates the expression after another condition
                    try (CompiledTickExpression compiled = compile(driver, "$now..$now-1h")) {
                        engineJob.setNowAndFixClock(now, driver.getTimestampType());
                        compiled.init(null, engineJob);
                        intervals.clear();
                        intervals.add(1L, 2L);
                        compiled.evaluate(intervals);
                        Assert.assertEquals(2, intervals.size());
                        Assert.assertEquals(1, intervals.getQuick(0));
                        Assert.assertEquals(2, intervals.getQuick(1));
                    }
                    // the form that parses on every evaluation
                    assertEngineJobIntervals(
                            driver,
                            engineJob,
                            now,
                            "[$tomorrow..$today, 2024-01-03]T[09:00,10:00]",
                            nineAm, nineAm + minute, tenAm, tenAm + minute
                    );
                }
            }
        });
    }

    @Test
    public void testParseTickExprDisallowsDateVariablesWhenFlagged() {
        // Contexts that disallow non-deterministic functions (materialized/live view refresh) pass
        // TICK_CHECK_NO_DATE_VARIABLES: every date-variable form fails with the canonical variable
        // name, static expressions keep parsing, and malformed '$bogus' keeps its own error.
        final int disallowChecks = IntervalUtils.TICK_CHECK_INTERVAL_LIMIT | IntervalUtils.TICK_CHECK_NO_DATE_VARIABLES;
        for (TimestampDriver driver : TIMESTAMP_DRIVERS) {
            final long now = driver.parseFloorLiteral("2024-01-02T12:00:00.000000Z");
            final String[][] rejected = {
                    {"$today", "$today"},
                    {"$TODAY", "$today"},
                    {"$now - 1h..$now", "$now"},
                    {"[$yesterday, 2024-01-02]", "$yesterday"},
                    {"[2024-01-02, $tomorrow]", "$tomorrow"},
                    {"[$today..$today + 1d]", "$today"}
            };
            for (String[] c : rejected) {
                TestUtils.assertEquals(
                        c[0],
                        "error: non-deterministic date variable cannot be used here: " + c[1],
                        parse(driver, c[0], now, disallowChecks)
                );
            }
            TestUtils.assertEquals(
                    "static date",
                    parse(driver, "2024-01-02", now, IntervalUtils.TICK_CHECK_ALL),
                    parse(driver, "2024-01-02", now, disallowChecks)
            );
            TestUtils.assertEquals(
                    "static list",
                    parse(driver, "[2024-01-01, 2024-01-02]T09:00;1h", now, IntervalUtils.TICK_CHECK_ALL),
                    parse(driver, "[2024-01-01, 2024-01-02]T09:00;1h", now, disallowChecks)
            );
            TestUtils.assertEquals(
                    "malformed $bogus keeps its own error",
                    "error: Unknown date variable: $bogus",
                    parse(driver, "$bogus", now, disallowChecks)
            );
        }
    }

    @Test
    public void testRuntimeConstDateVariableDisallowedInViewRefresh() throws Exception {
        // Both RuntimeIntervalModel.parseStrInterval (ts IN :p) and
        // InTimestampRuntimeConstIntervalFunction enforce TICK_CHECK_NO_DATE_VARIABLES whenever
        // allowNonDeterministicFunctions() is false: lenient refresh contexts treat a date-variable
        // runtime constant as NULL (never matching 1970-01-01), non-lenient contexts fail with
        // SqlException, and static dates, EXPIRE ROWS policies, or user contexts keep working.
        assertMemoryLeak(() -> {
            final long jan2Noon = MicrosFormatUtils.parseTimestamp("2024-01-02T12:00:00.000000Z");
            final long epochRow = MicrosFormatUtils.parseTimestamp("1970-01-01T01:00:00.000000Z");
            final long jan2Row = MicrosFormatUtils.parseTimestamp("2024-01-02T01:00:00.000000Z");
            setCurrentMicros(jan2Noon);
            try {
                execute("CREATE TABLE t (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("CREATE TABLE other (ts TIMESTAMP) TIMESTAMP(ts)");
                execute("""
                        INSERT INTO t VALUES
                        ('1970-01-01T01:00:00.000000Z'),
                        ('2024-01-02T01:00:00.000000Z')
                        """);

                try (
                        TableReader otherReader = getReader("other");
                        MatViewRefreshSqlExecutionContext mvRefresh = new MatViewRefreshSqlExecutionContext(engine, 1);
                        LiveViewRefreshSqlExecutionContext lvRefresh = new LiveViewRefreshSqlExecutionContext(engine, 1);
                        SqlExecutionContextImpl strictDisallowed = new SqlExecutionContextImpl(engine, 1);
                        SqlExecutionContextImpl userContext = new SqlExecutionContextImpl(engine, 1)
                ) {
                    mvRefresh.of(otherReader);
                    strictDisallowed.with(securityContext, new BindVariableServiceImpl(configuration));
                    strictDisallowed.setAllowNonDeterministicFunction(false);
                    userContext.with(securityContext, new BindVariableServiceImpl(configuration));
                    userContext.initNow();

                    // 1. RuntimeIntervalModel.parseStrInterval via SQL bind variable on designated ts.
                    final String inQuery = "SELECT count() FROM t WHERE ts IN :p";
                    final String notInQuery = "SELECT count() FROM t WHERE ts NOT IN :p";
                    for (SqlExecutionContextImpl refreshCtx : new SqlExecutionContextImpl[]{mvRefresh, lvRefresh}) {
                        refreshCtx.getBindVariableService().clear();
                        refreshCtx.getBindVariableService().setStr("p", "$today");
                        try (RecordCursorFactory factory = select(inQuery, refreshCtx)) {
                            assertFactory(factory).withContext(refreshCtx).noRandomAccess().expectSize().returns("count\n0\n");
                        }
                        try (RecordCursorFactory factory = select(notInQuery, refreshCtx)) {
                            assertFactory(factory).withContext(refreshCtx).noRandomAccess().expectSize().returns("count\n2\n");
                        }

                        refreshCtx.getBindVariableService().clear();
                        refreshCtx.getBindVariableService().setStr("p", "2024-01-02");
                        try (RecordCursorFactory factory = select(inQuery, refreshCtx)) {
                            assertFactory(factory).withContext(refreshCtx).noRandomAccess().expectSize().returns("count\n1\n");
                        }
                        try (RecordCursorFactory factory = select(notInQuery, refreshCtx)) {
                            assertFactory(factory).withContext(refreshCtx).noRandomAccess().expectSize().returns("count\n1\n");
                        }
                    }

                    strictDisallowed.getBindVariableService().setStr("p", "$today");
                    try (RecordCursorFactory factory = select(inQuery, strictDisallowed)) {
                        try (RecordCursor ignore = factory.getCursor(strictDisallowed)) {
                            Assert.fail(inQuery);
                        } catch (SqlException e) {
                            TestUtils.assertEquals("non-deterministic date variable cannot be used here: $today", e.getFlyweightMessage());
                            Assert.assertEquals(inQuery.indexOf(":p"), e.getPosition());
                        }
                    }

                    userContext.getBindVariableService().setStr("p", "$today");
                    try (RecordCursorFactory factory = select(inQuery, userContext)) {
                        assertFactory(factory).withContext(userContext).noRandomAccess().expectSize().returns("count\n1\n");
                    }

                    // 2. InTimestampRuntimeConstIntervalFunction via deterministic runtime-constant StrFunction.
                    final long[] currentTs = new long[1];
                    final String[] currentExpr = new String[1];
                    final TimestampFunction tsArg = new TimestampFunction(ColumnType.TIMESTAMP_MICRO) {
                        @Override
                        public long getTimestamp(Record rec) {
                            return currentTs[0];
                        }
                    };
                    final StrFunction runtimeConstArg = new StrFunction() {
                        @Override
                        public CharSequence getStrA(Record rec) {
                            return currentExpr[0];
                        }

                        @Override
                        public CharSequence getStrB(Record rec) {
                            return currentExpr[0];
                        }

                        @Override
                        public boolean isRuntimeConstant() {
                            return true;
                        }
                    };
                    final ObjList<Function> args = new ObjList<>();
                    args.add(tsArg);
                    args.add(runtimeConstArg);
                    final IntList argPositions = new IntList();
                    argPositions.add(0);
                    argPositions.add(17);

                    final InTimestampTimestampFunctionFactory factory = new InTimestampTimestampFunctionFactory();
                    try (
                            Function inFn = factory.newInstance(0, args, argPositions, configuration, userContext);
                            Function notInFn = factory.newInstance(0, args, argPositions, configuration, userContext)
                    ) {
                        ((NegatableBooleanFunction) notInFn).setNegated();
                        for (SqlExecutionContextImpl refreshCtx : new SqlExecutionContextImpl[]{mvRefresh, lvRefresh}) {
                            currentExpr[0] = "$today";
                            inFn.init(null, refreshCtx);
                            notInFn.init(null, refreshCtx);
                            currentTs[0] = epochRow;
                            Assert.assertFalse(inFn.getBool(null));
                            Assert.assertTrue(notInFn.getBool(null));
                            currentTs[0] = jan2Row;
                            Assert.assertFalse(inFn.getBool(null));
                            Assert.assertTrue(notInFn.getBool(null));

                            currentExpr[0] = "2024-01-02";
                            inFn.init(null, refreshCtx);
                            notInFn.init(null, refreshCtx);
                            currentTs[0] = epochRow;
                            Assert.assertFalse(inFn.getBool(null));
                            Assert.assertTrue(notInFn.getBool(null));
                            currentTs[0] = jan2Row;
                            Assert.assertTrue(inFn.getBool(null));
                            Assert.assertFalse(notInFn.getBool(null));
                        }

                        currentExpr[0] = "$today";
                        try {
                            inFn.init(null, strictDisallowed);
                            Assert.fail("expected SqlException for strict disallowed context");
                        } catch (SqlException e) {
                            TestUtils.assertEquals("non-deterministic date variable cannot be used here: $today", e.getFlyweightMessage());
                            Assert.assertEquals(17, e.getPosition());
                        }

                        inFn.init(null, userContext);
                        currentTs[0] = epochRow;
                        Assert.assertFalse(inFn.getBool(null));
                        currentTs[0] = jan2Row;
                        Assert.assertTrue(inFn.getBool(null));

                        // EXPIRE ROWS policies remain exempt even if allowNonDeterministicFunctions() is false.
                        ((ExpiryPolicyFunction) inFn).setExpiryPolicy(true);
                        strictDisallowed.initNow();
                        inFn.init(null, strictDisallowed);
                        currentTs[0] = epochRow;
                        Assert.assertFalse(inFn.getBool(null));
                        currentTs[0] = jan2Row;
                        Assert.assertTrue(inFn.getBool(null));
                    }
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testStaticDateTickCalendarLenientOverflowMergesLocally() throws Exception {
        // A list whose fixed date alone has more own extents than the interval limit parses as its bind
        // variable on each evaluation, with the limit where the evaluation is lenient. The parse merges the
        // intervals of each date into those merged so far once the merge range grew by the merge
        // threshold, rather than all of them again. At the default threshold of 256 and limit of 1,024, on
        // Monday 2025-01-27, nothing holds the 1,440 seconds at the minutes of 2025-01-24, which lie before
        // today and apart. The first merge, at the 255th second, unites all 256 intervals. The merges at
        // the 511th, 767th, 1,023rd and 1,279th seconds sort the 256 new ones, find with 9, 10, 10 and 11
        // comparisons that they land right before today, after the second before them, which they read,
        // and move today after them: 258 plus the comparisons each, the last of which leaves 1,280
        // intervals, past the limit: 256 + 267 + 268 + 268 + 269 = 1,328. A merge of every interval so far
        // each time would sort and merge 3,840. The list then evaluates as it always has, see
        // testStaticDateTickCalendarOverflowInBackgroundJob.
        final String expression = "[$today, 2025-01-24T[00..23]:[00..59]:00]#XNYS;1m";
        final CairoConfiguration defaultLimits = tickCalendarConfiguration(256, 1024);
        assertMemoryLeak(() -> {
            try (SqlExecutionContextImpl engineJob = newEngineJobContext()) {
                for (TimestampDriver driver : TIMESTAMP_DRIVERS) {
                    final String context = expression + " [" + ColumnType.nameOf(driver.getTimestampType()) + ']';
                    try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, defaultLimits, expression, 0, expression.length(), 0)) {
                        Assert.assertTrue(context, compiled.isParsedOnEvaluation());
                        engineJob.setNowAndFixClock(driver.parseFloorLiteral("2025-01-27T12:00:00.000000Z"), driver.getTimestampType());
                        compiled.init(null, engineJob);
                        final String expected = intervalToString(driver, expectedIntervals(
                                driver,
                                "2025-01-24T14:30:00.000000Z", "2025-01-24T21:01:00.000000Z",
                                "2025-01-27T14:30:00.000000Z", "2025-01-27T21:01:00.000000Z"
                        ));
                        for (int i = 0; i < 2; i++) {
                            intervals.clear();
                            final long before = IntervalUtils.getStaticOwnExtentMergeIntervalCountForTesting();
                            compiled.evaluate(intervals);
                            Assert.assertEquals(context, 1_328, IntervalUtils.getStaticOwnExtentMergeIntervalCountForTesting() - before);
                            TestUtils.assertEquals(context, expected, intervalToString(driver, intervals));
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testStaticDateTickCalendarLenientOverflowStopsAtLimit() throws Exception {
        // A list whose fixed date alone has more own extents than the interval limit parses as its bind
        // variable on each evaluation. SQL that the engine runs on its own parses it with the limit
        // too, so the parse stops once its intervals exceed the limit, and then evaluates the list as it
        // always has. At a merge threshold of 8 and a limit of 16, on Monday 2025-01-27, nothing holds
        // the 1,440 seconds at the minutes of 2025-01-24; their windows of a minute join into the day, and
        // the sessions of the Friday and of the Monday keep 14:30 to 21:00Z of them, a minute longer. With
        // the limit, the parse holds at most 17 intervals, 34 longs, and a sort of them takes 128 more
        // longs of the list as its stack, so the list, which doubles as it grows, never exceeds 324 longs;
        // a parse without the limit would hold 1,441 intervals, 2,882 longs.
        final String expression = "[$today, 2025-01-24T[00..23]:[00..59]:00]#XNYS;1m";
        final CairoConfiguration smallLimits = tickCalendarConfiguration(8, 16);
        assertMemoryLeak(() -> {
            try (SqlExecutionContextImpl engineJob = newEngineJobContext()) {
                for (TimestampDriver driver : TIMESTAMP_DRIVERS) {
                    try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, smallLimits, expression, 0, expression.length(), 0)) {
                        Assert.assertTrue(expression, compiled.isParsedOnEvaluation());
                        engineJob.setNowAndFixClock(driver.parseFloorLiteral("2025-01-27T12:00:00.000000Z"), driver.getTimestampType());
                        compiled.init(null, engineJob);
                        final LongList out = new LongList();
                        compiled.evaluate(out);
                        final String expected = intervalToString(driver, expectedIntervals(
                                driver,
                                "2025-01-24T14:30:00.000000Z", "2025-01-24T21:01:00.000000Z",
                                "2025-01-27T14:30:00.000000Z", "2025-01-27T21:01:00.000000Z"
                        ));
                        TestUtils.assertEquals(expression, expected, intervalToString(driver, out));
                        Assert.assertTrue(expression + ": capacity " + out.capacity(), out.capacity() <= 2 * (2 * 17 + 128));
                    }
                    // Multi-segment static own-extent overflow across a range sets HDR_PARSE_FIRST_BIT
                    // while Phase 4 unions overlapping windows before the range into the fallback IR.
                    final String multiSegment = "[2025-01-24T[14..18]:[00,30], $today..$today, 2025-01-27T[14..18]:[00,30]]#XNYS;24h";
                    try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, smallLimits, multiSegment, 0, multiSegment.length(), 0)) {
                        Assert.assertTrue(multiSegment, compiled.isParsedOnEvaluation());
                        // On 2025-01-27, $today absorbs the 10 trailing minutes so parseFirst fits (11 <= 16).
                        engineJob.setNowAndFixClock(driver.parseFloorLiteral("2025-01-27T12:00:00.000000Z"), driver.getTimestampType());
                        compiled.init(null, engineJob);
                        final LongList out = new LongList();
                        compiled.evaluate(out);
                        final String expectedFit = intervalToString(driver, expectedIntervals(
                                driver,
                                "2025-01-24T14:30:00.000000Z", "2025-01-25T18:31:00.000000Z",
                                "2025-01-27T14:30:00.000000Z", "2025-01-28T21:00:00.000000Z"
                        ));
                        TestUtils.assertEquals(multiSegment + " (fit)", expectedFit, intervalToString(driver, out));

                        // On 2025-01-23, $today absorbs neither static segment so parseFirst exceeds max 16
                        // and lenient evaluation falls back to the Phase 4 window IR: Jan 27 18:30;24h spills
                        // into Tue Jan 28's session up to 18:30, which +24h extends to Jan 29 18:30.
                        engineJob.setNowAndFixClock(driver.parseFloorLiteral("2025-01-23T12:00:00.000000Z"), driver.getTimestampType());
                        compiled.init(null, engineJob);
                        out.clear();
                        compiled.evaluate(out);
                        final String expectedFallback = intervalToString(driver, expectedIntervals(
                                driver,
                                "2025-01-23T14:30:00.000000Z", "2025-01-25T21:00:00.000000Z",
                                "2025-01-27T14:30:00.000000Z", "2025-01-29T18:30:00.000000Z"
                        ));
                        TestUtils.assertEquals(multiSegment + " (fallback)", expectedFallback, intervalToString(driver, out));
                    }
                }
            }
        });
    }

    @Test
    public void testStaticDateTickCalendarOverflowFuzzInBackgroundJob() throws Exception {
        // Random lists whose fixed date alone has more own extents than the interval limit, which SQL
        // that the engine runs on its own and a compile probe evaluate without an error. Where the
        // parse with the limit fits, as the bind variable with the limit shows, they evaluate to the
        // documented semantics: the own extents of the elements, united, cut by the sessions, each piece
        // extended by the duration, and merged. Where it does not, as no element before the fixed date
        // holds its day, they evaluate as the list always has, with the fixed date as windows as long as
        // the duration from each of its slots. The same list with the duration on its fixed date
        // instead has no duration of its own, so it compiles as it always has, its fixed date to the same
        // windows, and evaluates to what the list does before the duration extends each piece. The tick
        // calendar unites those intervals before it cuts them, so the windows united, cut by the
        // sessions, each piece extended by the duration, and merged, give the same; the test compares
        // them where no element holds the day of the fixed date. The windows are at least as long as the
        // time between the slots, so that they
        // join, as windows that stay apart fail the list as it compiles. questdb.fuzz.tickExpressions
        // sets the number of lists, a tenth of it.
        final String[] variables = {"$today", "$yesterday", "$today-3d..$today", "$yesterday..$tomorrow"};
        final int[][] variableDays = {{0, 0}, {-1, -1}, {-3, 0}, {-1, 1}};
        final String[] days = {"2025-01-23", "2025-01-24", "2025-01-27", "2025-01-28"};
        // the durations at the default limit, of which those from an hour on at a limit of 16
        final String[] durations = {"1m", "10m", "30m", "1h", "4h", "1d"};
        final long[] durationSeconds = {60, 600, 1_800, 3_600, 14_400, 86_400};
        final String[] zones = {"", "@+08:00", "@-05:00"};
        final int[] zoneMinutes = {0, 480, -300};
        final String[] nows = {"2025-01-27T12:00:00.000000Z", "2025-01-27T15:30:00.000000Z", "2025-01-24T03:00:00.000000Z", "2025-01-28T12:00:00.000000Z"};
        final int listCount = Math.max(100, Integer.getInteger("questdb.fuzz.tickExpressions", 1_000) / 10);
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final CairoConfiguration smallLimits = tickCalendarConfiguration(8, 16);
        final CairoConfiguration defaultLimits = tickCalendarConfiguration(256, 1024);
        assertMemoryLeak(() -> {
            int fittingCount = 0;
            int fallbackCount = 0;
            int laterHolderFallbackCount = 0;
            final LongList ownExtents = new LongList();
            final LongList windows = new LongList();
            final LongList durationOnDateIntervals = new LongList();
            final StringBuilder sb = new StringBuilder();
            // the same list with the duration on its fixed date instead
            final StringBuilder durationOnDateSb = new StringBuilder();
            try (
                    SqlExecutionContextImpl engineJob = newEngineJobContext();
                    SqlExecutionContextImpl compileProbe = new SqlExecutionContextImpl(engine, 1)
            ) {
                compileProbe.with(securityContext, bindVariableService, null);
                compileProbe.setCompileProbe(true);
                for (int i = 0; i < listCount; i++) {
                    final TimestampDriver driver = TIMESTAMP_DRIVERS[rnd.nextInt(TIMESTAMP_DRIVERS.length)];
                    final String nowText = nows[rnd.nextInt(nows.length)];
                    final long now = driver.parseFloorLiteral(nowText);
                    final long today = driver.startOfDay(now, 0);
                    final String calendar = rnd.nextBoolean() ? "XNYS" : "XHKG";
                    // the seconds at the hours of a day at a limit of 16, or at the minutes at the default limit
                    final boolean isSmallLimit = rnd.nextInt(10) != 0;
                    final int zoneIndex = rnd.nextInt(zones.length);
                    final long zoneOffset = driver.fromMinutes(zoneMinutes[zoneIndex]);
                    final int durationIndex = isSmallLimit ? 3 + rnd.nextInt(3) : rnd.nextInt(durations.length);
                    final long duration = driver.fromSeconds(durationSeconds[durationIndex]);
                    ownExtents.clear();
                    windows.clear();
                    sb.setLength(0);
                    sb.append('[');
                    durationOnDateSb.setLength(0);
                    durationOnDateSb.append('[');
                    final int variableCount = rnd.nextInt(3);
                    final int fixedDatePlace = rnd.nextInt(variableCount + 1);
                    // the day of the fixed date, which the elements after it compare their days with
                    long fixedDay = Long.MIN_VALUE;
                    boolean hasLaterHolder = false;
                    for (int e = 0; e <= variableCount; e++) {
                        if (e > 0) {
                            sb.append(", ");
                            durationOnDateSb.append(", ");
                        }
                        if (e == fixedDatePlace) {
                            final String dayText = days[rnd.nextInt(days.length)];
                            fixedDay = driver.parseFloorLiteral(dayText + "T00:00:00.000000Z");
                            final String fixedDate = dayText + (isSmallLimit ? "T[00..23]:00:00" : "T[00..23]:[00..59]:00");
                            sb.append(fixedDate);
                            durationOnDateSb.append(fixedDate).append(';').append(durations[durationIndex]);
                            for (int hour = 0; hour < 24; hour++) {
                                for (int minute = 0, n = isSmallLimit ? 1 : 60; minute < n; minute++) {
                                    final long lo = fixedDay + driver.fromHours(hour) + driver.fromMinutes(minute) - zoneOffset;
                                    ownExtents.add(lo, lo + driver.fromSeconds(1) - 1);
                                    windows.add(lo, lo + duration - 1);
                                }
                            }
                        } else {
                            final int v = rnd.nextInt(variables.length);
                            sb.append(variables[v]);
                            durationOnDateSb.append(variables[v]);
                            hasLaterHolder |= e > fixedDatePlace
                                    && fixedDay >= today + driver.fromDays(variableDays[v][0])
                                    && fixedDay <= today + driver.fromDays(variableDays[v][1]);
                            for (int d = variableDays[v][0]; d <= variableDays[v][1]; d++) {
                                final long lo = today + driver.fromDays(d) - zoneOffset;
                                ownExtents.add(lo, lo + driver.fromDays(1) - 1);
                                windows.add(lo, lo + driver.fromDays(1) - 1);
                            }
                        }
                    }
                    sb.append(']').append(zones[zoneIndex]).append('#').append(calendar).append(';').append(durations[durationIndex]);
                    durationOnDateSb.append(']').append(zones[zoneIndex]).append('#').append(calendar);
                    final String text = sb.toString();
                    final CairoConfiguration limits = isSmallLimit ? smallLimits : defaultLimits;
                    final String message = text + " at " + nowText + " [" + ColumnType.nameOf(driver.getTimestampType()) + (isSmallLimit ? ", limit 16]" : "]");
                    boolean isFit = true;
                    try {
                        IntervalUtils.parseTickExpr(driver, limits, text, 0, text.length(), 0, new LongList(), sink, now, IntervalUtils.TICK_CHECK_INTERVAL_LIMIT);
                    } catch (SqlException e) {
                        TestUtils.assertContains(message, e.getFlyweightMessage(), LIMIT_ERROR);
                        isFit = false;
                    }
                    final String expected;
                    if (isFit) {
                        fittingCount++;
                        expected = cutBySessionsAndExtend(driver, ownExtents, calendar, duration);
                    } else {
                        fallbackCount++;
                        final String durationOnDateText = durationOnDateSb.toString();
                        try (CompiledTickExpression durationOnDate = IntervalUtils.compileTickExpr(driver, limits, durationOnDateText, 0, durationOnDateText.length(), 0)) {
                            Assert.assertFalse(durationOnDateText, durationOnDate.isParsedOnEvaluation());
                            engineJob.setNowAndFixClock(now, driver.getTimestampType());
                            durationOnDate.init(null, engineJob);
                            durationOnDateIntervals.clear();
                            durationOnDate.evaluate(durationOnDateIntervals);
                        }
                        expected = extendAndMerge(driver, durationOnDateIntervals, duration);
                        if (hasLaterHolder) {
                            laterHolderFallbackCount++;
                        } else {
                            TestUtils.assertEquals(message + " as windows", cutBySessionsAndExtend(driver, windows, calendar, duration), expected);
                        }
                    }
                    try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, limits, text, 0, text.length(), 0)) {
                        Assert.assertTrue(message, compiled.isParsedOnEvaluation());
                        for (SqlExecutionContextImpl context : new SqlExecutionContextImpl[]{engineJob, compileProbe}) {
                            context.setNowAndFixClock(now, driver.getTimestampType());
                            compiled.init(null, context);
                            intervals.clear();
                            compiled.evaluate(intervals);
                            TestUtils.assertEquals(message, expected, intervalToString(driver, intervals));
                        }
                    }
                }
            }
            LOG.info().$("static date overflow fuzz in background jobs [fitting=").$(fittingCount)
                    .$(", fallback=").$(fallbackCount)
                    .$(", fallbackWithLaterHolder=").$(laterHolderFallbackCount)
                    .I$();
            Assert.assertTrue("a parse that fits", fittingCount > 0);
            Assert.assertTrue("a parse that does not fit, where no element holds the day of the fixed date", fallbackCount > laterHolderFallbackCount);
            Assert.assertTrue("a parse that does not fit, where an element after the fixed date holds its day", laterHolderFallbackCount > 0);
        });
    }

    @Test
    public void testStaticDateTickCalendarOverflowInBackgroundJob() throws Exception {
        // A list whose fixed date alone has more own extents than the interval limit parses as its bind
        // variable on each evaluation. SQL that the engine runs on its own, and a cursor that the compiler
        // holds to inspect a query, parse it with the limit, and where the parse fails, they evaluate the
        // list as it always has, without an error: the windows of the fixed date as long as the duration,
        // which join into its day, cut by the sessions, and extended by the duration again. On Monday
        // 2025-01-27, nothing holds the 1,440 seconds at the minutes of 2025-01-24, nor at a limit of 16
        // its 24 seconds at the hours. At 03:30Z, the range from today to now holds the seconds every ten
        // minutes from 01:00 up to now, and the parse keeps those at 03:40 and 03:50, the last of which
        // ends the session of XHKG at 04:00Z, ten minutes later; the windows of ten minutes used to end it
        // at 04:10.
        // At +08:00 on Monday, each element merges its intervals in a range of its own, so the 24 seconds
        // at the hours of Tuesday count against the limit alone, and the parse fails there too. The list
        // keeps the windows of four hours, from 16:00Z on Monday to 19:00Z on Tuesday, which join the days
        // of the ranges, from 16:00Z on Thursday, into one interval. The tick calendar unites the intervals
        // before it cuts them, so it keeps the sessions of Thursday from 16:00Z, of Friday and Monday, and
        // of Tuesday to 19:00Z, the end of the last window, and the duration ends each four hours later.
        final CairoConfiguration defaultLimits = tickCalendarConfiguration(256, 1024);
        final CairoConfiguration smallLimits = tickCalendarConfiguration(8, 16);
        assertMemoryLeak(() -> {
            try (
                    SqlExecutionContextImpl engineJob = newEngineJobContext();
                    SqlExecutionContextImpl compileProbe = new SqlExecutionContextImpl(engine, 1)
            ) {
                compileProbe.with(securityContext, bindVariableService, null);
                compileProbe.setCompileProbe(true);
                for (TimestampDriver driver : TIMESTAMP_DRIVERS) {
                    final long monday = driver.parseFloorLiteral("2025-01-27T12:00:00.000000Z");
                    final long mondayMorning = driver.parseFloorLiteral("2025-01-27T03:30:00.000000Z");
                    for (SqlExecutionContextImpl context : new SqlExecutionContextImpl[]{engineJob, compileProbe}) {
                        assertLenientIntervals(
                                driver, defaultLimits, context, monday,
                                "[$today, 2025-01-24T[00..23]:[00..59]:00]#XNYS;1m",
                                "2025-01-24T14:30:00.000000Z", "2025-01-24T21:01:00.000000Z",
                                "2025-01-27T14:30:00.000000Z", "2025-01-27T21:01:00.000000Z"
                        );
                        assertLenientIntervals(
                                driver, smallLimits, context, monday,
                                "[$today, 2025-01-24T[00..23]:00:00]#XNYS;1h",
                                "2025-01-24T14:30:00.000000Z", "2025-01-24T22:00:00.000000Z",
                                "2025-01-27T14:30:00.000000Z", "2025-01-27T22:00:00.000000Z"
                        );
                        assertLenientIntervals(
                                driver, smallLimits, context, mondayMorning,
                                "[$today..$now, 2025-01-27T[01..03]:[00,10,20,30,40,50]:00]#XHKG;10m",
                                "2025-01-27T01:30:00.000000Z", "2025-01-27T04:00:01.000000Z"
                        );
                        assertLenientIntervals(
                                driver, smallLimits, context, monday,
                                "[$today-3d..$today, 2025-01-28T[00..23]:00:00, $yesterday..$tomorrow]@+08:00#XNYS;4h",
                                "2025-01-23T16:00:00.000000Z", "2025-01-24T01:00:00.000000Z",
                                "2025-01-24T14:30:00.000000Z", "2025-01-25T01:00:00.000000Z",
                                "2025-01-27T14:30:00.000000Z", "2025-01-28T01:00:00.000000Z",
                                "2025-01-28T14:30:00.000000Z", "2025-01-28T23:00:00.000000Z"
                        );
                    }
                }
            }
        });
    }

    @Test
    public void testTickEvaluationModeHelpersAndWalPartitionExceptions() throws Exception {
        assertMemoryLeak(() -> {
            final byte[] modes = {
                    IntervalUtils.TICK_EVAL_DEFAULT,
                    IntervalUtils.TICK_EVAL_STRICT,
                    IntervalUtils.TICK_EVAL_DEFER_RANGE_ORDER
            };
            for (boolean bg : new boolean[]{false, true}) {
                for (boolean walApp : new boolean[]{false, true}) {
                    try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1) {
                        @Override
                        public boolean isBackgroundJob() {
                            return bg;
                        }

                        @Override
                        public boolean isWalApplication() {
                            return walApp;
                        }
                    }) {
                        ctx.with(AllowAllSecurityContext.INSTANCE, new BindVariableServiceImpl(configuration), null);
                        for (boolean probe : new boolean[]{false, true}) {
                            ctx.setCompileProbe(probe);
                            for (byte mode : modes) {
                                ctx.setTickEvaluationMode(mode);
                                final boolean expectedLenient = mode == IntervalUtils.TICK_EVAL_DEFAULT && (bg || probe);
                                final boolean expectedRangeOrder = mode == IntervalUtils.TICK_EVAL_STRICT
                                        || (mode == IntervalUtils.TICK_EVAL_DEFAULT && !bg && !probe);
                                final int expectedFlag = walApp && mode == IntervalUtils.TICK_EVAL_STRICT
                                        ? IntervalUtils.TICK_CHECK_WAL_RECOVERABLE_RANGE_ORDER
                                        : 0;
                                Assert.assertEquals(expectedLenient, IntervalUtils.isTickEvaluationLenient(ctx));
                                Assert.assertEquals(expectedRangeOrder, IntervalUtils.isTickRangeOrderChecked(ctx));
                                Assert.assertEquals(expectedFlag, IntervalUtils.tickWalRecoverableRangeOrderFlag(ctx));
                            }
                        }
                    }
                }
            }

            // WAL strict partition filter turns clock- and limit-dependent CompiledTickExpression
            // failures (range order, dropped-interval cap, full-day/timestamp overflow, merged cap,
            // expanded-leaves cap across IR, parse, and parseFirst) into WAL-tolerable
            // partitionManipulationRecoverable, while legacy malformed literals and non-WAL strict
            // executions stay non-tolerable.
            final CairoConfiguration smallCapCfg = tickCalendarConfiguration(8, 16);
            try (SqlExecutionContextImpl walStrict = new SqlExecutionContextImpl(engine, 1) {
                @Override
                public boolean isBackgroundJob() {
                    return true;
                }

                @Override
                public boolean isWalApplication() {
                    return true;
                }
            }) {
                walStrict.with(AllowAllSecurityContext.INSTANCE, new BindVariableServiceImpl(configuration), null);
                walStrict.setTickEvaluationMode(IntervalUtils.TICK_EVAL_STRICT);

                final TimestampDriver micro = MicrosTimestampDriver.INSTANCE;
                final TimestampDriver nano = NanosTimestampDriver.INSTANCE;
                final long at0300 = micro.parseFloorLiteral("2024-01-02T03:00:00.000000Z");
                final long monday = micro.parseFloorLiteral("2024-01-08T12:00:00.000000Z");

                // 1. IR reversed range -> WAL-tolerable
                walStrict.setNowAndFixClock(at0300, ColumnType.TIMESTAMP_MICRO);
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(micro, smallCapCfg, "$today + 570m..$now", 0, 19, 0)) {
                    compiled.init(null, walStrict);
                    intervals.clear();
                    try {
                        compiled.evaluate(intervals);
                        Assert.fail("expected reversed range failure");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isWALTolerable());
                        TestUtils.assertContains(e.getFlyweightMessage(), RANGE_ORDER_ERROR);
                    }
                }

                // 2. IR dropped-interval cap -> WAL-tolerable
                walStrict.setNowAndFixClock(monday, ColumnType.TIMESTAMP_MICRO);
                final String droppedCapExpr = "[$today..$today + 250bd]T09:00#sat";
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(micro, smallCapCfg, droppedCapExpr, 0, droppedCapExpr.length(), 0)) {
                    Assert.assertFalse(compiled.isParsedOnEvaluation());
                    compiled.init(null, walStrict);
                    intervals.clear();
                    try {
                        compiled.evaluate(intervals);
                        Assert.fail("expected dropped-interval cap failure");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isWALTolerable());
                        TestUtils.assertContains(e.getFlyweightMessage(), LIMIT_ERROR);
                    }
                }

                // 3. IR merged-interval cap and expanded-leaves cap -> WAL-tolerable
                final String mergedCapExpr = "[$today..$today + 30d]T09:00";
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(micro, smallCapCfg, mergedCapExpr, 0, mergedCapExpr.length(), 0)) {
                    compiled.init(null, walStrict);
                    intervals.clear();
                    try {
                        compiled.evaluate(intervals);
                        Assert.fail("expected merged-interval cap failure");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isWALTolerable());
                        TestUtils.assertContains(e.getFlyweightMessage(), LIMIT_ERROR);
                    }
                }
                final FactoryProvider tickCalFactory = new DefaultFactoryProvider() {
                    @Override
                    public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                        return () -> TestTickCalendarService.INSTANCE;
                    }
                };
                final CairoConfiguration smallLeavesCfg = new DefaultCairoConfiguration(root) {
                    @Override
                    public @NotNull FactoryProvider getFactoryProvider() {
                        return tickCalFactory;
                    }

                    @Override
                    public int getSqlIntervalIncrementalMergeThreshold() {
                        return 8;
                    }

                    @Override
                    public int getSqlIntervalMaxExpandedLeaves() {
                        return 16;
                    }

                    @Override
                    public int getSqlIntervalMaxIntervalsAfterMerge() {
                        return 16;
                    }
                };
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(micro, smallLeavesCfg, mergedCapExpr, 0, mergedCapExpr.length(), 0)) {
                    compiled.init(null, walStrict);
                    intervals.clear();
                    try {
                        compiled.evaluate(intervals);
                        Assert.fail("expected expanded-leaves cap failure");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isWALTolerable());
                        TestUtils.assertContains(e.getFlyweightMessage(), "Interval expansion exceeds maximum leaf count");
                    }
                }

                // 4. Full-day and timestamp overflow in TIMESTAMP_NS -> WAL-tolerable
                final long dec2Nano = nano.parseFloorLiteral("2026-12-02T12:00:00.000000000Z");
                walStrict.setNowAndFixClock(dec2Nano, ColumnType.TIMESTAMP_NANO);
                final String fullDayOverflow = "$today - 127541d";
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(nano, smallCapCfg, fullDayOverflow, 0, fullDayOverflow.length(), 0)) {
                    compiled.init(null, walStrict);
                    intervals.clear();
                    try {
                        compiled.evaluate(intervals);
                        Assert.fail("expected full-day overflow");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isWALTolerable());
                        TestUtils.assertContains(e.getFlyweightMessage(), "outside valid TIMESTAMP_NS range");
                    }
                }
                final String tsOverflow = "$today - 127540dT03:15@Australia/Sydney;-7d";
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(nano, smallCapCfg, tsOverflow, 0, tsOverflow.length(), 0)) {
                    compiled.init(null, walStrict);
                    intervals.clear();
                    try {
                        compiled.evaluate(intervals);
                        Assert.fail("expected timestamp overflow");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isWALTolerable());
                        TestUtils.assertContains(e.getFlyweightMessage(), "outside valid TIMESTAMP_NS range");
                    }
                }

                // 5. parse() path: reversed range, interval cap, dropped cap, expanded-leaves cap,
                // and full-day/timestamp overflows -> WAL-tolerable; malformed legacy literals
                // (invalid duration unit, unknown date-var unit, invalid timezone) -> non-tolerable
                walStrict.setNowAndFixClock(at0300, ColumnType.TIMESTAMP_MICRO);
                final String parseReversed = "[$today + 570m..$now@+00:00, 2024-01-03]T[09:00,10:00]";
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(micro, smallCapCfg, parseReversed, 0, parseReversed.length(), 0)) {
                    Assert.assertTrue(compiled.isParsedOnEvaluation());
                    compiled.init(null, walStrict);
                    intervals.clear();
                    try {
                        compiled.evaluate(intervals);
                        Assert.fail("expected parse() reversed range failure");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isWALTolerable());
                        TestUtils.assertContains(e.getFlyweightMessage(), RANGE_ORDER_ERROR);
                    }
                }
                walStrict.setNowAndFixClock(monday, ColumnType.TIMESTAMP_MICRO);
                final String parseOverCap = "[$today..$today + 10d]T[09..10]:00;1m";
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(micro, smallCapCfg, parseOverCap, 0, parseOverCap.length(), 0)) {
                    Assert.assertTrue(compiled.isParsedOnEvaluation());
                    compiled.init(null, walStrict);
                    intervals.clear();
                    try {
                        compiled.evaluate(intervals);
                        Assert.fail("expected parse() over-cap failure");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isWALTolerable());
                        TestUtils.assertContains(e.getFlyweightMessage(), LIMIT_ERROR);
                    }
                }
                final String parseDroppedCap = "[$today..$today + 250bd]T[09..09]:00#sat";
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(micro, smallCapCfg, parseDroppedCap, 0, parseDroppedCap.length(), 0)) {
                    Assert.assertTrue(compiled.isParsedOnEvaluation());
                    compiled.init(null, walStrict);
                    intervals.clear();
                    try {
                        compiled.evaluate(intervals);
                        Assert.fail("expected parse() dropped-interval cap failure");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isWALTolerable());
                        TestUtils.assertContains(e.getFlyweightMessage(), LIMIT_ERROR);
                    }
                }
                final String parseOverLeaves = "[$today..$today + 10d]T[09..10]:00;2h";
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(micro, smallLeavesCfg, parseOverLeaves, 0, parseOverLeaves.length(), 0)) {
                    Assert.assertTrue(compiled.isParsedOnEvaluation());
                    compiled.init(null, walStrict);
                    intervals.clear();
                    try {
                        compiled.evaluate(intervals);
                        Assert.fail("expected parse() expanded-leaves cap failure");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isWALTolerable());
                        TestUtils.assertContains(e.getFlyweightMessage(), "Interval expansion exceeds maximum leaf count");
                    }
                }
                walStrict.setNowAndFixClock(dec2Nano, ColumnType.TIMESTAMP_NANO);
                final String parseFullDayOverflow = "$today - 127541dT[00..01]:00";
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(nano, smallCapCfg, parseFullDayOverflow, 0, parseFullDayOverflow.length(), 0)) {
                    Assert.assertTrue(compiled.isParsedOnEvaluation());
                    compiled.init(null, walStrict);
                    intervals.clear();
                    try {
                        compiled.evaluate(intervals);
                        Assert.fail("expected parse() full-day overflow");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isWALTolerable());
                        TestUtils.assertContains(e.getFlyweightMessage(), "outside valid TIMESTAMP_NS range");
                    }
                }
                final String parseTsOverflow = "$today - 127535dT[03..04]:15;-7d";
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(nano, smallCapCfg, parseTsOverflow, 0, parseTsOverflow.length(), 0)) {
                    Assert.assertTrue(compiled.isParsedOnEvaluation());
                    compiled.init(null, walStrict);
                    intervals.clear();
                    try {
                        compiled.evaluate(intervals);
                        Assert.fail("expected parse() timestamp overflow");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isWALTolerable());
                        TestUtils.assertContains(e.getFlyweightMessage(), "outside valid TIMESTAMP_NS range");
                    }
                }
                // Additional parse() limit and overflow sites across non-bracket repeats,
                // calendar durations, lazy list-calendar flushes, and Cached/Folded duration apply.
                final long dstFallBackStart = micro.parseFloorLiteral("2024-10-25T12:00:00.000000Z");
                final long jan06_2025Micro = micro.parseFloorLiteral("2025-01-06T12:00:00.000000Z");
                final long jan13_2025Micro = micro.parseFloorLiteral("2025-01-13T12:00:00.000000Z");
                final long jan04_2025Micro = micro.parseFloorLiteral("2025-01-04T12:00:00.000000Z");
                final long jan06_2025Nano = nano.parseFloorLiteral("2025-01-06T12:00:00.000000000Z");
                final long jan04_2025Nano = nano.parseFloorLiteral("2025-01-04T12:00:00.000000000Z");
                final long minNanoPartialDay = nano.parseFloorLiteral("1677-09-21T12:00:00.000000000Z");
                final long dec10_2026Nano = nano.parseFloorLiteral("2026-12-10T12:00:00.000000000Z");
                final CairoConfiguration medLeavesCfg = new DefaultCairoConfiguration(root) {
                    @Override
                    public @NotNull FactoryProvider getFactoryProvider() {
                        return tickCalFactory;
                    }

                    @Override
                    public int getSqlIntervalIncrementalMergeThreshold() {
                        return 8;
                    }

                    @Override
                    public int getSqlIntervalMaxExpandedLeaves() {
                        return 2_000;
                    }

                    @Override
                    public int getSqlIntervalMaxIntervalsAfterMerge() {
                        return 16;
                    }
                };
                final String oversizedVarDuration = "1M1d".repeat(820);
                final Object[][] parseExtraCases = {
                        // DateExpressionEvaluator.evaluateEncodedError: evaluateVar() == LONG_NULL
                        {nano, smallCapCfg, minNanoPartialDay, "$todayT[00..01]:00", "outside valid TIMESTAMP_NS range"},
                        // Bare date-var interval cap after timezone DST fall-back split (16 -> 17 > 16)
                        {micro, smallCapCfg, dstFallBackStart, "$todayT01:30@America/New_York;1m;1d;16", LIMIT_ERROR},
                        // Bare date-var ISO Z duration overflow
                        {nano, smallCapCfg, dec10_2026Nano, "$today + 85953dT01:00:00Z;2d", "outside valid TIMESTAMP_NS range"},
                        // Repeating interval cap with month period (29d >= 28d minStep, gaps in 31d months)
                        {micro, smallCapCfg, jan06_2025Micro, "$todayT00:00:00Z;29d;1M;20", LIMIT_ERROR},
                        // Repeating interval expanded-leaves budget
                        {micro, smallLeavesCfg, jan06_2025Micro, "$todayT00:00:00Z;2d;1d;20", "Interval expansion exceeds maximum leaf count"},
                        // Oversized multi-part calendar duration across XHKG 2 sessions/day (2 * 1,640 = 3,280 > 2,000)
                        {micro, medLeavesCfg, jan06_2025Micro, "$today#XHKG;" + oversizedVarDuration, "Interval expansion exceeds maximum leaf count"},
                        // Oversized multi-part calendar duration work-unit cap (1,640 > 16)
                        {micro, smallLeavesCfg, jan06_2025Micro, "$today#XNYS;" + oversizedVarDuration, "Interval expansion exceeds maximum leaf count"},
                        // ParsedIntervalSuffix.applyDuration() fixed-delta overflow on 2nd slot (00:50 fits, 23:50 overflows)
                        {nano, smallCapCfg, dec10_2026Nano, "$today + 85953dT[00,23]:50;1d", "outside valid TIMESTAMP_NS range"},
                        // ParsedIntervalSuffix.applyDuration() variable-parts overflow on 2nd slot
                        {nano, smallCapCfg, dec10_2026Nano, "$today + 85923dT[00,23]:50;1M", "outside valid TIMESTAMP_NS range"},
                        // Lazy list-calendar flushListCalendarPrefix() interval cap (Mon Jan 13..Fri Jan 17: 5 trading days * 4 = 20 > 16)
                        {micro, smallCapCfg, jan13_2025Micro, "[$today..$today + 10d]T[15..18]:00#XNYS;1m", LIMIT_ERROR},
                        // Lazy list-calendar flushListCalendarPrefix() timestamp overflow
                        {nano, smallCapCfg, jan06_2025Nano, "[$today..$today + 10d]T[15..18]:00#XNYS;90000d", "outside valid TIMESTAMP_NS range"},
                        // Lazy list-calendar flushListCalendarTail() interval cap (Sat..Wed keeps 12 <= 16, Thu+Fri pushes to 20 > 16)
                        {micro, smallCapCfg, jan04_2025Micro, "[$today..$today + 12d]T[15..18]:00#XNYS;1m", LIMIT_ERROR},
                        // Lazy list-calendar flushListCalendarTail() timestamp overflow (Wed+86655d fits, Thu+86655d overflows)
                        {nano, smallCapCfg, jan04_2025Nano, "[$today..$today + 12d]T[15..18]:00#XNYS;86655d", "outside valid TIMESTAMP_NS range"},
                        // Lazy list-calendar finishListCalendarFilter() timestamp overflow on trailing static element
                        {nano, smallCapCfg, jan04_2025Nano, "[$today..$today + 4d, 2025-01-10]T[15..18]:00#XNYS;86655d", "outside valid TIMESTAMP_NS range"}
                };
                for (Object[] c : parseExtraCases) {
                    final TimestampDriver d = (TimestampDriver) c[0];
                    final CairoConfiguration cfg = (CairoConfiguration) c[1];
                    final long nowTs = (Long) c[2];
                    final String expr = (String) c[3];
                    final String expectedMsg = (String) c[4];
                    walStrict.setNowAndFixClock(nowTs, d.getTimestampType());
                    try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(d, cfg, expr, 0, expr.length(), 0)) {
                        Assert.assertTrue("expected parse-on-eval for " + expr, compiled.isParsedOnEvaluation());
                        compiled.init(null, walStrict);
                        intervals.clear();
                        try {
                            compiled.evaluate(intervals);
                            Assert.fail("expected WAL-tolerable failure for " + expr);
                        } catch (CairoException e) {
                            Assert.assertTrue("expected WAL-tolerable for " + expr, e.isWALTolerable());
                            TestUtils.assertContains(e.getFlyweightMessage(), expectedMsg);
                        }
                    }
                }
                walStrict.setNowAndFixClock(monday, ColumnType.TIMESTAMP_MICRO);
                for (String[] malformed : new String[][]{
                        {"$today;1x", "Invalid duration unit: x"},
                        {"$now - 1H", "Invalid time unit: H"},
                        {"[$today@Bogus/Zone]T[00..01]:00", "invalid timezone: Bogus/Zone"}
                }) {
                    try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(micro, smallCapCfg, malformed[0], 0, malformed[0].length(), 0)) {
                        Assert.assertTrue(compiled.isParsedOnEvaluation());
                        compiled.init(null, walStrict);
                        intervals.clear();
                        try {
                            compiled.evaluate(intervals);
                            Assert.fail("expected parse() malformed failure for " + malformed[0]);
                        } catch (CairoException e) {
                            Assert.assertFalse(e.isWALTolerable());
                            TestUtils.assertContains(e.getFlyweightMessage(), malformed[1]);
                        }
                    }
                }

                // 6. parseFirst() path: reversed range and clock-dependent over-cap -> WAL-tolerable
                // (on 2025-01-24 $today absorbs the 1,440 static slots into 1 interval, whereas on
                // another day parseFirst exceeds the cap).
                walStrict.setNowAndFixClock(at0300, ColumnType.TIMESTAMP_MICRO);
                final String parseFirstReversed = "[$today + 570m..$now, 2025-01-24T[00..23]:[00..59]:00]#XNYS;1m";
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(micro, smallCapCfg, parseFirstReversed, 0, parseFirstReversed.length(), 0)) {
                    Assert.assertTrue(compiled.isParsedOnEvaluation());
                    compiled.init(null, walStrict);
                    intervals.clear();
                    try {
                        compiled.evaluate(intervals);
                        Assert.fail("expected parseFirst() reversed range failure");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isWALTolerable());
                        TestUtils.assertContains(e.getFlyweightMessage(), RANGE_ORDER_ERROR);
                    }
                }
                walStrict.setNowAndFixClock(monday, ColumnType.TIMESTAMP_MICRO);
                final String parseFirstOverCap = "[$today, 2025-01-24T[00..23]:[00..59]:00]#XNYS;1m";
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(micro, smallCapCfg, parseFirstOverCap, 0, parseFirstOverCap.length(), 0)) {
                    Assert.assertTrue(compiled.isParsedOnEvaluation());
                    compiled.init(null, walStrict);
                    intervals.clear();
                    try {
                        compiled.evaluate(intervals);
                        Assert.fail("expected parseFirst() over-cap failure");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isWALTolerable());
                        TestUtils.assertContains(e.getFlyweightMessage(), LIMIT_ERROR);
                    }
                }

                // 7. Non-WAL strict execution keeps parse() and parseFirst() cap failures non-tolerable.
                try (SqlExecutionContextImpl nonWalStrict = new SqlExecutionContextImpl(engine, 1)) {
                    nonWalStrict.with(AllowAllSecurityContext.INSTANCE, new BindVariableServiceImpl(configuration), null);
                    nonWalStrict.setTickEvaluationMode(IntervalUtils.TICK_EVAL_STRICT);
                    nonWalStrict.setNowAndFixClock(monday, ColumnType.TIMESTAMP_MICRO);
                    for (String expr : new String[]{parseOverCap, parseFirstOverCap}) {
                        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(micro, smallCapCfg, expr, 0, expr.length(), 0)) {
                            Assert.assertTrue(compiled.isParsedOnEvaluation());
                            compiled.init(null, nonWalStrict);
                            intervals.clear();
                            try {
                                compiled.evaluate(intervals);
                                Assert.fail("expected non-WAL strict over-cap failure for " + expr);
                            } catch (CairoException e) {
                                Assert.assertFalse(e.isWALTolerable());
                                TestUtils.assertContains(e.getFlyweightMessage(), LIMIT_ERROR);
                            }
                        }
                    }

                    // 8. Row-varying EqTimestampStrFunction throws WAL-tolerable partition errors under
                    // strict WAL apply for every TICK parse/evaluation error, and non-tolerable errors
                    // under non-WAL strict execution.
                    final String[] currentExpr = new String[1];
                    final Function tsArg = new TimestampFunction(ColumnType.TIMESTAMP_MICRO) {
                        @Override
                        public long getTimestamp(Record rec) {
                            return monday;
                        }
                    };
                    final Function nonConstStrArg = new StrFunction() {
                        @Override
                        public CharSequence getStrA(Record rec) {
                            return currentExpr[0];
                        }

                        @Override
                        public CharSequence getStrB(Record rec) {
                            return currentExpr[0];
                        }
                    };
                    final ObjList<Function> fnArgs = new ObjList<>();
                    fnArgs.add(tsArg);
                    fnArgs.add(nonConstStrArg);
                    final IntList fnArgPositions = new IntList();
                    fnArgPositions.add(0);
                    fnArgPositions.add(23);
                    final InTimestampTimestampFunctionFactory factory = new InTimestampTimestampFunctionFactory();
                    final String[][] eqCases = {
                            {"2024/01/04", "Invalid date: 2024/01/04"},
                            {"", "Invalid date: "},
                            {"2024-01-02@Invalid/Zone", "invalid timezone: Invalid/Zone"},
                            {"[$today..$today + 30d]T09:00", LIMIT_ERROR},
                            {"$today + 100000y", "Invalid date: "},
                            {"$today + 570m..$now", RANGE_ORDER_ERROR}
                    };
                    try (Function eqFn = factory.newInstance(0, fnArgs, fnArgPositions, smallCapCfg, walStrict)) {
                        for (boolean isWalStrict : new boolean[]{true, false}) {
                            final SqlExecutionContextImpl ctx = isWalStrict ? walStrict : nonWalStrict;
                            for (String[] c : eqCases) {
                                ctx.setNowAndFixClock(RANGE_ORDER_ERROR.equals(c[1]) ? at0300 : monday, ColumnType.TIMESTAMP_MICRO);
                                currentExpr[0] = c[0];
                                eqFn.init(null, ctx);
                                try {
                                    eqFn.getBool(null);
                                    Assert.fail("expected failure for " + c[0]);
                                } catch (CairoException e) {
                                    Assert.assertEquals("isWALTolerable mismatch for " + c[0], isWalStrict, e.isWALTolerable());
                                    Assert.assertEquals(23, e.getPosition());
                                    TestUtils.assertContains(e.getFlyweightMessage(), c[1]);
                                }
                            }
                        }
                    }

                    // 9. Runtime-constant InTimestampRuntimeConstIntervalFunction marks reversed
                    // ranges and isTickEvalLimit() failures (including static-date addDuration
                    // overflow, bare encoded repeat leaf cap, and mergeRange==null calendar
                    // duration leaf caps) WAL-recoverable in place under strict WAL apply, while
                    // malformed values and non-WAL strict executions stay non-recoverable and
                    // WAL UPDATE stays lenient.
                    final Function runtimeConstStrArg = new StrFunction() {
                        @Override
                        public CharSequence getStrA(Record rec) {
                            return currentExpr[0];
                        }

                        @Override
                        public CharSequence getStrB(Record rec) {
                            return currentExpr[0];
                        }

                        @Override
                        public boolean isRuntimeConstant() {
                            return true;
                        }
                    };
                    final Function nsTsArg = new TimestampFunction(ColumnType.TIMESTAMP_NANO) {
                        @Override
                        public long getTimestamp(Record rec) {
                            return dec2Nano;
                        }
                    };
                    final ObjList<Function> rcMicroArgs = new ObjList<>();
                    rcMicroArgs.add(tsArg);
                    rcMicroArgs.add(runtimeConstStrArg);
                    final ObjList<Function> rcNanoArgs = new ObjList<>();
                    rcNanoArgs.add(nsTsArg);
                    rcNanoArgs.add(runtimeConstStrArg);

                    final Object[][] rcLimitCases = {
                            {micro, smallCapCfg, at0300, "$today + 570m..$now", RANGE_ORDER_ERROR, Boolean.FALSE},
                            {micro, smallCapCfg, monday, "[$today..$today + 30d]T09:00", LIMIT_ERROR, Boolean.TRUE},
                            {micro, smallLeavesCfg, monday, "[$today..$today + 10d]T[09..10]:00;2h", "Interval expansion exceeds maximum leaf count", Boolean.TRUE},
                            {micro, smallCapCfg, monday, "2025-01-10T09:00;292222y", "outside valid TIMESTAMP range", Boolean.TRUE},
                            {nano, smallCapCfg, dec2Nano, "$today - 127541d", "outside valid TIMESTAMP_NS range", Boolean.TRUE},
                            {nano, smallCapCfg, dec10_2026Nano, "$today + 85954d", "outside valid full-day TIMESTAMP_NS range", Boolean.TRUE},
                            {nano, smallCapCfg, dec2Nano, "$today - 127540dT03:15@Australia/Sydney;-7d", "outside valid TIMESTAMP_NS range", Boolean.TRUE},
                            {nano, smallCapCfg, dec2Nano, "2262-04-10T09:00;2d", "outside valid TIMESTAMP_NS range", Boolean.TRUE},
                            {micro, smallLeavesCfg, jan06_2025Micro, "2024-01-01;2d;1d;20", "Interval expansion exceeds maximum leaf count", Boolean.TRUE},
                            {micro, medLeavesCfg, jan06_2025Micro, "2025-01-24#XHKG;" + oversizedVarDuration, "Interval expansion exceeds maximum leaf count", Boolean.TRUE},
                            {micro, smallLeavesCfg, jan06_2025Micro, "2025-01-24#XNYS;" + oversizedVarDuration, "Interval expansion exceeds maximum leaf count", Boolean.TRUE}
                    };
                    int rcCaseIdx = 0;
                    for (Object[] c : rcLimitCases) {
                        final TimestampDriver d = (TimestampDriver) c[0];
                        final CairoConfiguration baseCfg = (CairoConfiguration) c[1];
                        final long nowTs = (Long) c[2];
                        final String expr = (String) c[3];
                        final String expectedMsg = (String) c[4];
                        final boolean expectedLimitFlag = (Boolean) c[5];
                        final ObjList<Function> args = ColumnType.isTimestampNano(d.getTimestampType()) ? rcNanoArgs : rcMicroArgs;
                        final CairoConfiguration cfg = new DefaultCairoConfiguration(temp.newFolder("rc_cfg_" + (++rcCaseIdx)).getAbsolutePath()) {
                            @Override
                            public @NotNull FactoryProvider getFactoryProvider() {
                                return tickCalFactory;
                            }

                            @Override
                            public int getSqlIntervalIncrementalMergeThreshold() {
                                return baseCfg.getSqlIntervalIncrementalMergeThreshold();
                            }

                            @Override
                            public int getSqlIntervalMaxExpandedLeaves() {
                                return baseCfg.getSqlIntervalMaxExpandedLeaves();
                            }

                            @Override
                            public int getSqlIntervalMaxIntervalsAfterMerge() {
                                return baseCfg.getSqlIntervalMaxIntervalsAfterMerge();
                            }
                        };
                        try (
                                CairoEngine customEng = new CairoEngine(cfg);
                                SqlExecutionContextImpl customWalStrict = new SqlExecutionContextImpl(customEng, 1) {
                                    @Override
                                    public boolean isBackgroundJob() {
                                        return true;
                                    }

                                    @Override
                                    public boolean isWalApplication() {
                                        return true;
                                    }
                                };
                                SqlExecutionContextImpl customNonWalStrict = new SqlExecutionContextImpl(customEng, 1);
                                SqlExecutionContextImpl customWalUpdate = new SqlExecutionContextImpl(customEng, 1) {
                                    @Override
                                    public boolean isBackgroundJob() {
                                        return true;
                                    }

                                    @Override
                                    public boolean isWalApplication() {
                                        return true;
                                    }
                                };
                                Function rcFn = factory.newInstance(0, args, fnArgPositions, cfg, customWalStrict)
                        ) {
                            customWalStrict.with(AllowAllSecurityContext.INSTANCE, new BindVariableServiceImpl(cfg), null);
                            customWalStrict.setTickEvaluationMode(IntervalUtils.TICK_EVAL_STRICT);
                            customWalStrict.setNowAndFixClock(nowTs, d.getTimestampType());
                            customNonWalStrict.with(AllowAllSecurityContext.INSTANCE, new BindVariableServiceImpl(cfg), null);
                            customNonWalStrict.setTickEvaluationMode(IntervalUtils.TICK_EVAL_STRICT);
                            customNonWalStrict.setNowAndFixClock(nowTs, d.getTimestampType());
                            customWalUpdate.with(AllowAllSecurityContext.INSTANCE, new BindVariableServiceImpl(cfg), null);
                            customWalUpdate.setNowAndFixClock(nowTs, d.getTimestampType());

                            currentExpr[0] = expr;
                            for (boolean isWalStrict : new boolean[]{true, false}) {
                                final SqlExecutionContextImpl ctx = isWalStrict ? customWalStrict : customNonWalStrict;
                                try {
                                    rcFn.init(null, ctx);
                                    Assert.fail("expected failure for " + expr);
                                } catch (SqlException e) {
                                    Assert.assertEquals("isWalRecoverable mismatch for " + expr, isWalStrict, e.isWalRecoverable());
                                    Assert.assertEquals("isTickEvalLimit mismatch for " + expr, expectedLimitFlag, e.isTickEvalLimit());
                                    Assert.assertEquals(23, e.getPosition());
                                    TestUtils.assertContains(e.getFlyweightMessage(), expectedMsg);
                                }
                            }
                            // WAL UPDATE context (TICK_EVAL_DEFAULT) stays lenient and does not throw.
                            rcFn.init(null, customWalUpdate);
                            Assert.assertFalse(rcFn.getBool(null));
                        }
                    }

                    // Malformed runtime-constant expressions stay non-recoverable even under strict WAL apply.
                    try (Function rcFn = factory.newInstance(0, rcMicroArgs, fnArgPositions, smallCapCfg, walStrict)) {
                        for (String[] bad : new String[][]{
                                {"2024/01/04", "Invalid date: 2024/01/04"},
                                {"", "Invalid date: "},
                                {"2024-01-02@Invalid/Zone", "invalid timezone: Invalid/Zone"},
                                {"$today;1x", "Invalid duration unit: x"}
                        }) {
                            currentExpr[0] = bad[0];
                            for (SqlExecutionContextImpl ctx : new SqlExecutionContextImpl[]{walStrict, nonWalStrict}) {
                                ctx.setNowAndFixClock(monday, ColumnType.TIMESTAMP_MICRO);
                                try {
                                    rcFn.init(null, ctx);
                                    Assert.fail("expected malformed failure for " + bad[0]);
                                } catch (SqlException e) {
                                    Assert.assertFalse("malformed must not be WAL-recoverable: " + bad[0], e.isWalRecoverable());
                                    Assert.assertFalse("malformed must not set isTickEvalLimit: " + bad[0], e.isTickEvalLimit());
                                    Assert.assertEquals(23, e.getPosition());
                                    TestUtils.assertContains(e.getFlyweightMessage(), bad[1]);
                                }
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testTimestampOverflowInEngineJobAndCompileProbe() throws Exception {
        // An expression that overflows timestamp bounds or reaches a partial boundary day fails in
        // user queries and metadata probes, while engine jobs (WAL apply) and compile probes treat
        // it leniently (no spin, no corrupted interval, no exception, preserving prior output).
        assertMemoryLeak(() -> {
            try (
                    SqlExecutionContextImpl engineJob = newEngineJobContext();
                    SqlExecutionContextImpl user = new SqlExecutionContextImpl(engine, 1)
            ) {
                user.with(securityContext, bindVariableService, null);
                for (TimestampDriver driver : TIMESTAMP_DRIVERS) {
                    final boolean isNano = ColumnType.isTimestampNano(driver.getTimestampType());
                    final long dayDuration = driver.fromDays(1);
                    final long maxDayStart = (Long.MAX_VALUE / dayDuration) * dayDuration;
                    final long now = driver.parseFloorLiteral("2026-06-28T01:00:00.000000Z");
                    final long today = driver.startOfDay(now, 0);
                    final long daysToPartialLastDay = (maxDayStart - today) / dayDuration;
                    final String a1Range = "$today + " + (daysToPartialLastDay - 1) + "d..$now + " + daysToPartialLastDay + "d";
                    final String expectedDayError = isNano
                            ? "Date expression day is outside valid full-day TIMESTAMP_NS range [1677-09-22, 2262-04-10]"
                            : "Date expression day is outside valid full-day TIMESTAMP range [-290308-12-22, 294247-01-09]";
                    final String expectedTsError = isNano
                            ? "Date expression timestamp is outside valid TIMESTAMP_NS range [1677-09-21T00:12:43.145224193Z, 2262-04-11T23:47:16.854775807Z]"
                            : "Date expression timestamp is outside valid TIMESTAMP range [-290308-12-21T19:59:05.224193Z, 294247-01-10T04:00:54.775807Z]";

                    engineJob.setNowAndFixClock(now, driver.getTimestampType());
                    user.setNowAndFixClock(now, driver.getTimestampType());

                    final CairoConfiguration calendarConfig = tickCalendarConfiguration(256, 1024);
                    final long tradingFriday = driver.parseFloorLiteral("2025-01-24T00:00:00.000000Z");
                    final long daysToTradingFriday = (today - tradingFriday) / dayDuration;
                    final long minFullDayStart = -maxDayStart;
                    final long daysToMinFull = (today / dayDuration) - (minFullDayStart / dayDuration);
                    final String[][] cases = isNano
                            ? new String[][]{
                            {a1Range, expectedDayError},
                            {"[$today, " + a1Range + "]", expectedDayError},
                            {"[" + a1Range + "@UTC]", expectedDayError},
                            {"$today + 2147483647bd", expectedTsError},
                            {"[$today, $today + 2147483647y]", expectedTsError},
                            {"$today - " + daysToMinFull + "dT03:15@Australia/Sydney;-7d", expectedTsError},
                            {"[$today - " + daysToMinFull + "d]T[03:15@Australia/Sydney,04:00@UTC];-7d", expectedTsError},
                            {"$today - " + daysToMinFull + "d..$today - " + (daysToMinFull - 1) + "d;-7d", expectedTsError},
                            {"$todayT00:30@America/New_York;3000M-3000M-3470M3470M", expectedTsError},
                            {"$now@Europe/London;213504d", expectedTsError},
                            {"$today - " + daysToTradingFriday + "d#XNYS;2147483647y", expectedTsError}
                    }
                            : new String[][]{
                            {a1Range, expectedDayError},
                            {"[$today, " + a1Range + "]", expectedDayError},
                            {"[" + a1Range + "@UTC]", expectedDayError},
                            {"$today + 2147483647bd", expectedTsError},
                            {"[$today, $today + 2147483647y]", expectedTsError},
                            {"$today - " + daysToMinFull + "dT18:00@Australia/Sydney;-281d", expectedTsError},
                            {"[$today]T[18:00@Australia/Sydney,04:00@UTC];-3600000M", expectedTsError},
                            {"$today - " + daysToMinFull + "d..$today - " + (daysToMinFull - 1) + "d;-7d", expectedTsError},
                            {"$now@Europe/London;2147483647d", expectedTsError},
                            {"$today - " + daysToTradingFriday + "d#XNYS;2147483647y", expectedTsError}
                    };
                    for (String[] tc : cases) {
                        assertTimestampOverflowRollback(driver, calendarConfig, engineJob, user, tc[0], tc[1], false);
                    }

                    // Compiled IR rollback paths: each case must stay on the IR evaluator and roll
                    // back already-emitted intervals without emitting trailing elements.
                    final String[][] irRollbackCases = {
                            // emitPreMergedStaticAndVars rollback: sorted disjoint statics (preMergedStatic == null)
                            {"[2025-01-01, 2025-01-03, $today + 2147483647y, $today]", expectedTsError},
                            // emitPreMergedStaticAndVars rollback: unsorted statics (preMergedStatic != null),
                            // preceding valid var, and partial-day single var
                            {"[2025-01-03, 2025-01-01, $today, $today + " + daysToPartialLastDay + "d, $tomorrow]", expectedDayError},
                            // emitSingleVar partial-day rollback in main loop
                            {"[$today, $today + " + daysToPartialLastDay + "d, $tomorrow]", expectedDayError},
                            // emitRange start/end timestamp overflow rollbacks
                            {"[$today, $today + 2147483647y..$today, $tomorrow]", expectedTsError},
                            {"[$today, $today..$today + 2147483647y, $tomorrow]", expectedTsError},
                            // emitRange day-level start/end partial-day rollbacks
                            {"[$today, $today + " + daysToPartialLastDay + "d..$today, $tomorrow]", expectedDayError},
                            {"[$today, $today + " + (daysToPartialLastDay - 1) + "d..$today + " + daysToPartialLastDay + "d, $tomorrow]", expectedDayError},
                            // validateEmptyDayRangeDuration lenient rollbacks (2026-06-28 is Sunday)
                            {"$today..$today + 0bd;2147483647y", expectedTsError},
                            {"[$today..$today + 0bd]T[09:00,17:00];2147483647y", expectedTsError},
                            {"[$today..$today + 0bd]T[00:00,23:59];" + daysToPartialLastDay + "d", expectedTsError}
                    };
                    for (String[] tc : irRollbackCases) {
                        assertTimestampOverflowRollback(driver, calendarConfig, engineJob, user, tc[0], tc[1], true);
                    }

                    // emitRange non-day start partial-first-day rollback: on TIMESTAMP_NS 01:00Z fits
                    // past 1677-09-21T00:12:43.145224193Z, while on TIMESTAMP 21:00Z fits past
                    // -290308-12-21T19:59:05.224193Z.
                    final long nowLowerPartial = isNano
                            ? now
                            : driver.parseFloorLiteral("2026-06-28T21:00:00.000000Z");
                    engineJob.setNowAndFixClock(nowLowerPartial, driver.getTimestampType());
                    user.setNowAndFixClock(nowLowerPartial, driver.getTimestampType());
                    assertTimestampOverflowRollback(
                            driver,
                            calendarConfig,
                            engineJob,
                            user,
                            "[$today, $now - " + (daysToMinFull + 1) + "d..$today - " + daysToMinFull + "d, $tomorrow]",
                            expectedDayError,
                            true
                    );
                }
            }
        });
    }

    @Test
    public void testUnknownDurationUnitActsAsNull() throws Exception {
        // A WAL may hold a literal with a duration unit that the timestamp drivers do not add from
        // before SQL rejected it as it compiled. An engine job evaluates it as a null value, and a
        // user's query fails on it.
        assertMemoryLeak(() -> {
            try (
                    SqlExecutionContextImpl engineJob = newEngineJobContext();
                    SqlExecutionContextImpl user = new SqlExecutionContextImpl(engine, 1)
            ) {
                for (TimestampDriver driver : TIMESTAMP_DRIVERS) {
                    final long now = driver.parseFloorLiteral("2024-01-02T03:00:00.000000Z");
                    engineJob.setNowAndFixClock(now, driver.getTimestampType());
                    user.setNowAndFixClock(now, driver.getTimestampType());
                    for (String[] expression : new String[][]{
                            {"$today;1x", "x"},
                            {"$now;1H", "H"},
                            {"[$today]T09:00;2D", "D"},
                            {"[$today, $tomorrow]T[09:00,10:00]@Europe/London;1h1S", "S"},
                            // ranges between two points in time, which ignore the duration
                            {"$now - 1h..$now;1x", "x"},
                            {"[$now - 1h..$now]@Europe/London;1H", "H"},
                            {"[$today + 1h..$now];2D", "D"}
                    }) {
                        try (CompiledTickExpression compiled = compile(driver, expression[0])) {
                            compiled.init(null, engineJob);
                            intervals.clear();
                            // it appends no interval, and what the caller appended before stays
                            intervals.add(1L, 2L);
                            compiled.evaluate(intervals);
                            Assert.assertEquals(expression[0], 2, intervals.size());
                            Assert.assertEquals(1, intervals.getQuick(0));
                            Assert.assertEquals(2, intervals.getQuick(1));
                            compiled.init(null, user);
                            intervals.clear();
                            try {
                                compiled.evaluate(intervals);
                                Assert.fail(expression[0]);
                            } catch (CairoException e) {
                                TestUtils.assertEquals(expression[0], "Invalid duration unit: " + expression[1], e.getFlyweightMessage());
                            }
                            Assert.assertEquals(expression[0], 0, intervals.size());
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testUnknownOffsetUnitActsAsNull() throws Exception {
        // A WAL may hold a literal with a date variable offset unit that the timestamp drivers do not
        // add from before SQL rejected it as it compiled. An engine job evaluates it as a null value,
        // and a user's query fails on it.
        assertMemoryLeak(() -> {
            try (
                    SqlExecutionContextImpl engineJob = newEngineJobContext();
                    SqlExecutionContextImpl user = new SqlExecutionContextImpl(engine, 1)
            ) {
                for (TimestampDriver driver : TIMESTAMP_DRIVERS) {
                    final long now = driver.parseFloorLiteral("2024-01-02T03:00:00.000000Z");
                    engineJob.setNowAndFixClock(now, driver.getTimestampType());
                    user.setNowAndFixClock(now, driver.getTimestampType());
                    for (String[] expression : new String[][]{
                            {"$now - 1H", "H"},
                            {"$today + 1x", "x"},
                            {"[$today + 2Y]T09:00", "Y"},
                            {"[$today, $tomorrow - 1S]T[09:00,10:00]@Europe/London;1h", "S"},
                            {"$now - 1W..$now", "W"},
                            {"[$today..$today + 1x]@Europe/London;1h", "x"},
                            {"[2024-01-01, $now - 1H]", "H"}
                    }) {
                        try (CompiledTickExpression compiled = compile(driver, expression[0])) {
                            compiled.init(null, engineJob);
                            intervals.clear();
                            intervals.add(1L, 2L);
                            compiled.evaluate(intervals);
                            Assert.assertEquals(expression[0], 2, intervals.size());
                            Assert.assertEquals(1, intervals.getQuick(0));
                            Assert.assertEquals(2, intervals.getQuick(1));
                            compiled.init(null, user);
                            intervals.clear();
                            try {
                                compiled.evaluate(intervals);
                                Assert.fail(expression[0]);
                            } catch (CairoException e) {
                                TestUtils.assertEquals(
                                        expression[0],
                                        "Invalid time unit: " + expression[1],
                                        e.getFlyweightMessage()
                                );
                            }
                            Assert.assertEquals(expression[0], 0, intervals.size());
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testUserQueryChecksAfterEngineJob() throws Exception {
        // a compiled expression that an engine job evaluated fails again when a user's query
        // evaluates it, as the context of each evaluation decides the checks
        assertMemoryLeak(() -> {
            try (
                    SqlExecutionContextImpl engineJob = newEngineJobContext();
                    SqlExecutionContextImpl user = new SqlExecutionContextImpl(engine, 1)
            ) {
                for (TimestampDriver driver : TIMESTAMP_DRIVERS) {
                    final long now = driver.parseFloorLiteral("2024-01-02T03:00:00.000000Z");
                    engineJob.setNowAndFixClock(now, driver.getTimestampType());
                    user.setNowAndFixClock(now, driver.getTimestampType());
                    for (String expression : new String[]{"$today + 570m..$now", "[$tomorrow..$today, 2024-01-03]T[09:00,10:00]"}) {
                        try (CompiledTickExpression compiled = compile(driver, expression)) {
                            compiled.init(null, engineJob);
                            intervals.clear();
                            compiled.evaluate(intervals);
                            compiled.init(null, user);
                            intervals.clear();
                            try {
                                compiled.evaluate(intervals);
                                Assert.fail(expression);
                            } catch (CairoException e) {
                                TestUtils.assertContains(e.getFlyweightMessage(), RANGE_ORDER_ERROR);
                            }
                        }
                    }
                    // a timezone of the element that does not parse: the engine job appends no
                    // interval, and the user's query fails on the order of the range first
                    try (CompiledTickExpression compiled = compile(driver, "[$tomorrow..$today@Bogus/Zone]")) {
                        compiled.init(null, engineJob);
                        intervals.clear();
                        intervals.add(1L, 2L);
                        compiled.evaluate(intervals);
                        Assert.assertEquals(2, intervals.size());
                        Assert.assertEquals(1, intervals.getQuick(0));
                        Assert.assertEquals(2, intervals.getQuick(1));
                        compiled.init(null, user);
                        intervals.clear();
                        try {
                            compiled.evaluate(intervals);
                            Assert.fail();
                        } catch (CairoException e) {
                            TestUtils.assertEquals(RANGE_ORDER_ERROR, e.getFlyweightMessage());
                        }
                        Assert.assertEquals(0, intervals.size());
                    }
                    try (CompiledTickExpression compiled = compile(driver, "[$today..$today + 2000d]T09:00")) {
                        compiled.init(null, engineJob);
                        intervals.clear();
                        compiled.evaluate(intervals);
                        Assert.assertEquals(2 * 2001, intervals.size());
                        compiled.init(null, user);
                        intervals.clear();
                        try {
                            compiled.evaluate(intervals);
                            Assert.fail();
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "Date range expansion produces too many intervals (max 1024)");
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testJitScalarSubqueryCompileProbeDoesNotPoisonTickBounds() throws Exception {
        assertMemoryLeak(() -> {
            final int prevJitMode = sqlExecutionContext.getJitMode();
            try {
                execute("CREATE TABLE t1 (a INT, ts1 TIMESTAMP) TIMESTAMP(ts1) PARTITION BY DAY;");
                execute("""
                        INSERT INTO t1 VALUES
                            (1, '2025-05-01T05:00:00.000000Z'),
                            (1, '2025-05-01T06:00:00.000000Z'),
                            (2, '2025-05-01T07:00:00.000000Z')""");
                execute("CREATE TABLE t2 (x INT, ts2 TIMESTAMP);");
                execute("""
                        INSERT INTO t2 VALUES
                            (1, '2025-05-01T04:00:00.000000Z'),
                            (2, '2025-05-01T05:30:00.000000Z')""");

                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                final long t0 = MicrosFormatUtils.parseTimestamp("2025-05-01T06:00:00.000000Z");
                setCurrentMicros(t0);
                sqlExecutionContext.initNow();

                final String sql = "SELECT * FROM t1 WHERE ts1 > (SELECT max(ts2) FROM t2 WHERE x = 1 OR (ts2 IN '2024-01-06#workday' AND ts2 IN '$today+12h..$now')) AND a = 1";
                try (
                        SqlCompiler compiler = engine.getSqlCompiler();
                        RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
                ) {
                    // Cold run at the identical frozen compile-time clock must fail strictly rather
                    // than reuse the lenient compile-probe memoization.
                    try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                        Assert.fail("cold execution must reject reversed TICK range");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), RANGE_ORDER_ERROR);
                    }

                    // Cached run at now + 1us must fail identically.
                    setCurrentMicros(t0 + 1);
                    sqlExecutionContext.initNow();
                    try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                        Assert.fail("warm execution must reject reversed TICK range");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), RANGE_ORDER_ERROR);
                    }

                    // Once the clock advances past 12:00Z, the cached factory succeeds cleanly.
                    setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-05-01T18:00:00.000000Z"));
                    sqlExecutionContext.initNow();
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertCursor("""
                                a\tts1
                                1\t2025-05-01T05:00:00.000000Z
                                1\t2025-05-01T06:00:00.000000Z
                                """, cursor, factory.getMetadata(), true);
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(prevJitMode);
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testLenientNonIrParseRespectsSafetyLimitAndMergesInNLogN() throws Exception {
        assertMemoryLeak(() -> {
            final CairoConfiguration cfg = tickCalendarConfiguration(8, 16);
            final CairoConfiguration maxIntCfg = tickCalendarConfiguration(256, Integer.MAX_VALUE);
            try (
                    SqlExecutionContextImpl engineJob = newEngineJobContext();
                    SqlExecutionContextImpl compileProbe = new SqlExecutionContextImpl(engine, 1)
            ) {
                compileProbe.with(AllowAllSecurityContext.INSTANCE, new BindVariableServiceImpl(configuration), null);
                compileProbe.setCompileProbe(true);

                for (TimestampDriver driver : TIMESTAMP_DRIVERS) {
                    final long monday = driver.parseFloorLiteral("2024-01-08T12:00:00.000000Z");
                    engineJob.setNowAndFixClock(monday, driver.getTimestampType());
                    compileProbe.setNowAndFixClock(monday, driver.getTimestampType());

                    // 1. Exact lenient safety cap (8 * 16 = 128 intervals): 63 days * 2 + 2 = 128 passes.
                    final String atCap = "[$today..$today + 62d, 2024-01-01]T[09:00,10:00]";
                    try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, cfg, atCap, 0, atCap.length(), 0)) {
                        Assert.assertTrue(atCap, compiled.isParsedOnEvaluation());
                        for (SqlExecutionContextImpl ctx : new SqlExecutionContextImpl[]{engineJob, compileProbe}) {
                            compiled.init(null, ctx);
                            intervals.clear();
                            compiled.evaluate(intervals);
                            Assert.assertEquals(atCap, 2 * 128, intervals.size());
                        }
                    }

                    // Lenient IR range with day filter skips dropped-interval tracking (dropTarget == null).
                    final String lenientIrDropped = "[$today..$today + 5bd]T09:00#sat";
                    try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, cfg, lenientIrDropped, 0, lenientIrDropped.length(), 0)) {
                        Assert.assertFalse(lenientIrDropped, compiled.isParsedOnEvaluation());
                        compiled.init(null, engineJob);
                        intervals.clear();
                        compiled.evaluate(intervals);
                        Assert.assertEquals(lenientIrDropped, 0, intervals.size());
                    }

                    // 2. Above 8 * 16 = 128 intervals: both engineJob and compileProbe stop early
                    // and return empty without growing the output list unboundedly.
                    for (String expr : new String[]{
                            "[$today..$today + 63d, 2024-01-01]T[09:00,10:00]",
                            "[$today..$today + 5000d, 2024-01-01]T[09:00,10:00]",
                            "[$today..$today + 0bd];1s;1m;2000",
                            "[$now..$today]T[00..23]:[00..59]:[00..09].000",
                            "[$today..$today]T[00..23]:[00..59]:[00..09].000#sun"
                    }) {
                        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, cfg, expr, 0, expr.length(), 0)) {
                            Assert.assertTrue(expr, compiled.isParsedOnEvaluation());
                            for (SqlExecutionContextImpl ctx : new SqlExecutionContextImpl[]{engineJob, compileProbe}) {
                                compiled.init(null, ctx);
                                final int[] peakCapacity = new int[1];
                                final LongList tracked = new LongList() {
                                    @Override
                                    public void checkCapacity(int capacity) {
                                        peakCapacity[0] = Math.max(peakCapacity[0], capacity);
                                        super.checkCapacity(capacity);
                                    }
                                };
                                tracked.add(1L, 2L);
                                compiled.evaluate(tracked);
                                Assert.assertEquals(expr, 2, tracked.size());
                                Assert.assertEquals(expr, 1L, tracked.getQuick(0));
                                Assert.assertEquals(expr, 2L, tracked.getQuick(1));
                                Assert.assertTrue(expr + " peakCapacity=" + peakCapacity[0], peakCapacity[0] <= 2 * 4096);
                            }
                        }
                    }

                    // 3. Descending non-IR bracket expansion within 8 * max still matches unchecked parse.
                    final StringBuilder descMin = new StringBuilder();
                    for (int m = 59; m >= 0; m--) {
                        if (m < 59) {
                            descMin.append(',');
                        }
                        if (m < 10) {
                            descMin.append('0');
                        }
                        descMin.append(m);
                    }
                    final String descExpr = "[$today..$today]T[23,22,21,20,19,18,17,16,15,14,13,12,11,10,09,08,07,06,05,04,03,02,01,00]:[" + descMin + "]:00";
                    try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, descExpr, 0, descExpr.length(), 0)) {
                        Assert.assertTrue(descExpr, compiled.isParsedOnEvaluation());
                        compiled.init(null, engineJob);
                        intervals.clear();
                        compiled.evaluate(intervals);
                        Assert.assertEquals(2 * 1_440, intervals.size());
                        final LongList expected = new LongList();
                        IntervalUtils.parseTickExpr(driver, configuration, descExpr, 0, descExpr.length(), 0, expected, new StringSink(), monday, 0);
                        Assert.assertEquals(expected, intervals);
                    }

                    // 4. max = Integer.MAX_VALUE must not overflow 8L * max in lenient mode.
                    try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, maxIntCfg, atCap, 0, atCap.length(), 0)) {
                        compiled.init(null, engineJob);
                        intervals.clear();
                        compiled.evaluate(intervals);
                        Assert.assertEquals(2 * 128, intervals.size());
                    }

                    // 5. Lenient validateTimeSuffix() merges under the 8 * max safety cap
                    //    (enforcing merged interval count both mid-expansion and post-loop so
                    //    contiguous/coalescing > 8 * max-leaf suffixes succeed while disjoint
                    //    runaways stop early in linear work).
                    final String suffixWithinCap = "[$now, $now + 13h..$today]T[00..01]:[00..59]:00";
                    try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, cfg, suffixWithinCap, 0, suffixWithinCap.length(), 0)) {
                        Assert.assertTrue(suffixWithinCap, compiled.isParsedOnEvaluation());
                        compiled.init(null, engineJob);
                        final long mergesBefore = IntervalUtils.getUnionRangeMergeIntervalCountForTesting();
                        intervals.clear();
                        compiled.evaluate(intervals);
                        Assert.assertEquals(suffixWithinCap, 2, intervals.size());
                        final long mergeOps = IntervalUtils.getUnionRangeMergeIntervalCountForTesting() - mergesBefore;
                        Assert.assertTrue(suffixWithinCap + " mergeOps=" + mergeOps, mergeOps > 0L && mergeOps <= 256L);
                        Assert.assertTrue(IntervalUtils.getTimeSuffixIntervalsCapacityForTesting() <= 4_096);
                    }
                    final String suffixOverCapMid = "[$now, $now + 13h..$today]T[00..23]:[00..59]:00";
                    try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, cfg, suffixOverCapMid, 0, suffixOverCapMid.length(), 0)) {
                        Assert.assertTrue(suffixOverCapMid, compiled.isParsedOnEvaluation());
                        for (SqlExecutionContextImpl ctx : new SqlExecutionContextImpl[]{engineJob, compileProbe}) {
                            compiled.init(null, ctx);
                            final long mergesBefore = IntervalUtils.getUnionRangeMergeIntervalCountForTesting();
                            intervals.clear();
                            compiled.evaluate(intervals);
                            Assert.assertEquals(suffixOverCapMid, 0, intervals.size());
                            final long mergeOps = IntervalUtils.getUnionRangeMergeIntervalCountForTesting() - mergesBefore;
                            Assert.assertTrue(suffixOverCapMid + " mergeOps=" + mergeOps, mergeOps > 0L && mergeOps <= 512L);
                            Assert.assertTrue(IntervalUtils.getTimeSuffixIntervalsCapacityForTesting() <= 4_096);
                        }
                    }
                    // 3 * 43 = 129 disjoint leaves with mergeThreshold=8, lenient cap=128: batches
                    // 1..16 merge 128 intervals cleanly and leaf 129 trips the post-loop unionRange().
                    final String suffixOverCapPost = "[$now, $now + 13h..$today]T[00..02]:[00..42]:00";
                    try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, cfg, suffixOverCapPost, 0, suffixOverCapPost.length(), 0)) {
                        Assert.assertTrue(suffixOverCapPost, compiled.isParsedOnEvaluation());
                        for (SqlExecutionContextImpl ctx : new SqlExecutionContextImpl[]{engineJob, compileProbe}) {
                            compiled.init(null, ctx);
                            intervals.clear();
                            compiled.evaluate(intervals);
                            Assert.assertEquals(suffixOverCapPost, 0, intervals.size());
                        }
                    }
                    // Contiguous, descending, interleaved, overlapping-duration, and duplicate
                    // suffixes with > 8 * max = 128 raw leaves merge within the cap and succeed.
                    for (String coalescingOverRawCap : new String[]{
                            "[$now]T[00..02]:[00..59]",
                            "[$now]T[02,01,00]:[00..59]",
                            "[$now]T00:00:[00..15].[0,2,4,6,8,1,3,5,7,9]",
                            "[$now, $now + 13h..$today]T[00..02]:[00..59]:00;2m",
                            "[$now]T[09:00,10:00,09:00,10:00,09:00,10:00]:[00..59]",
                            "[$now]T[09:00,10:00,09:00,10:00,09:00,10:00]:[00..59].0"
                    }) {
                        final long expectedHi = coalescingOverRawCap.endsWith(";2m")
                                ? driver.add(monday, 'm', 2) - 1
                                : monday;
                        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, cfg, coalescingOverRawCap, 0, coalescingOverRawCap.length(), 0)) {
                            Assert.assertTrue(coalescingOverRawCap, compiled.isParsedOnEvaluation());
                            for (SqlExecutionContextImpl ctx : new SqlExecutionContextImpl[]{engineJob, compileProbe}) {
                                compiled.init(null, ctx);
                                intervals.clear();
                                compiled.evaluate(intervals);
                                Assert.assertEquals(coalescingOverRawCap, 2, intervals.size());
                                Assert.assertEquals(coalescingOverRawCap, monday, intervals.getQuick(0));
                                Assert.assertEquals(coalescingOverRawCap, expectedHi, intervals.getQuick(1));
                                Assert.assertTrue(IntervalUtils.getTimeSuffixIntervalsCapacityForTesting() <= 4_096);
                            }
                        }
                    }
                    // Unchecked (checks=0) validateTimeSuffix() stays discard-only without cap (0 merge ops).
                    final long mergesBefore = IntervalUtils.getUnionRangeMergeIntervalCountForTesting();
                    intervals.clear();
                    IntervalUtils.parseTickExpr(driver, cfg, suffixOverCapMid, 0, suffixOverCapMid.length(), 0, intervals, new StringSink(), monday, 0);
                    Assert.assertEquals(2, intervals.size());
                    Assert.assertEquals(0L, IntervalUtils.getUnionRangeMergeIntervalCountForTesting() - mergesBefore);
                    // Strict validateTimeSuffix() with/without brackets and with/without duration.
                    for (String strictSuffix : new String[]{
                            "[$now]T00:[00..05]:00",
                            "[$now]T09:00",
                            "[$now]T09:00;1h"
                    }) {
                        intervals.clear();
                        IntervalUtils.parseTickExpr(driver, cfg, strictSuffix, 0, strictSuffix.length(), 0, intervals, new StringSink(), monday);
                        Assert.assertEquals(strictSuffix, 2, intervals.size());
                    }
                    // Unchecked zoneless date-variable range with numeric bracket exercises rangeMaxIntervals = Long.MAX_VALUE.
                    final String zonelessRangeBracket = "[$today..$today]T[00..01]:00";
                    intervals.clear();
                    IntervalUtils.parseTickExpr(driver, cfg, zonelessRangeBracket, 0, zonelessRangeBracket.length(), 0, intervals, new StringSink(), monday, 0);
                    Assert.assertEquals(4, intervals.size());
                }
            }
        });
    }

    /**
     * Returns the intervals united, cut by the sessions of the test calendar, each piece extended by the
     * duration, and merged, as the documented semantics of a tick calendar and a duration make them.
     */
    private static String cutBySessionsAndExtend(TimestampDriver driver, LongList intervals, String calendar, long duration) {
        return extendAndMerge(driver, TickCalendarTest.intersect(TickCalendarTest.union(intervals), TickCalendarTest.sessions(driver, calendar)), duration);
    }

    /**
     * Returns the intervals from each start to the instant before each end, given as pairs of
     * timestamps, at the precision of the driver.
     */
    private static LongList expectedIntervals(TimestampDriver driver, String... startsAndEnds) {
        final LongList intervals = new LongList();
        for (int i = 0; i < startsAndEnds.length; i += 2) {
            intervals.add(driver.parseFloorLiteral(startsAndEnds[i]), driver.parseFloorLiteral(startsAndEnds[i + 1]) - 1);
        }
        return intervals;
    }

    /**
     * Returns the intervals with the duration added to the end of each, and merged, as a tick calendar
     * with a duration extends the pieces it keeps.
     */
    private static String extendAndMerge(TimestampDriver driver, LongList intervals, long duration) {
        final LongList extended = new LongList(intervals.size());
        for (int i = 0, n = intervals.size(); i < n; i += 2) {
            extended.add(intervals.getQuick(i), intervals.getQuick(i + 1) + duration);
        }
        return intervalToString(driver, TickCalendarTest.union(extended));
    }

    private static boolean isError(String result) {
        return result.startsWith("error: ");
    }

    /**
     * Returns a configuration with the test tick calendars, XNYS and XHKG, the given number of
     * intervals after which an expansion merges them, and the given limit on the merged intervals.
     */
    private static CairoConfiguration tickCalendarConfiguration(int mergeThreshold, int maxIntervals) {
        final FactoryProvider factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> TestTickCalendarService.INSTANCE;
            }
        };
        return new DefaultCairoConfiguration(root) {
            @Override
            public @NotNull FactoryProvider getFactoryProvider() {
                return factoryProvider;
            }

            @Override
            public int getSqlIntervalIncrementalMergeThreshold() {
                return mergeThreshold;
            }

            @Override
            public int getSqlIntervalMaxIntervalsAfterMerge() {
                return maxIntervals;
            }
        };
    }

    /**
     * Checks one expression at one "now": the parser with fewer checks agrees with the parser with
     * all of them wherever those succeed or fail on a check that the others also run, an engine
     * job evaluates the compiled form to what the parser returns without any check, and a user's
     * context with {@link io.questdb.griffin.SqlExecutionContext#isCompileProbe()} up evaluates it
     * to what the engine job does.
     */
    private void assertChecksAgree(
            TimestampDriver driver,
            SqlExecutionContextImpl engineJob,
            SqlExecutionContextImpl compileProbe,
            String expression,
            boolean isMalformed,
            long now
    ) throws SqlException {
        final String strict = parse(driver, expression, now, IntervalUtils.TICK_CHECK_ALL);
        final String withoutRangeOrder = parse(driver, expression, now, IntervalUtils.TICK_CHECK_INTERVAL_LIMIT);
        final String unchecked = parse(driver, expression, now, 0);
        final String context = expression + " at " + now;
        if (!isMalformed && (TickExprTest.hasRejectedSuffix(expression) || TickExprTest.hasMisplacedDayFilter(expression))) {
            // a text after the first ';' that does not parse fails the expression after every
            // element, including ranges between two points in time and empty business-day ranges,
            // unless a range that starts after it ends fails first; a malformed time part that
            // takes that text in fails it too.
            fuzzRejectedSuffixCount++;
            Assert.assertTrue(context, isError(strict));
        }
        if (!isMalformed && TickExprTest.hasMalformedElementZone(expression) && !expression.contains("]T[10:30@+02:00]")) {
            // a timezone of an element that does not parse fails the expression whatever the
            // checks, on a range that adds no interval as well; a slot of a time list with a
            // timezone of its own takes that timezone rather than the one of the element
            Assert.assertTrue(context, isError(strict));
            Assert.assertTrue(context, isError(withoutRangeOrder));
            Assert.assertTrue(context, isError(unchecked));
            // count the expressions where only ranges that add no interval hold such a timezone,
            // and it fails them: ranges that start after they end, without the range order check,
            // and ranges of business days that hold no day, with all the checks
            if (strict.contains(RANGE_ORDER_ERROR)
                    && withoutRangeOrder.contains("invalid timezone: ")
                    && hasMalformedZoneOnlyOnReversedRanges(driver, expression, now)) {
                fuzzMalformedElementZoneRangeOrderCount++;
            } else if (strict.contains("invalid timezone: ") && hasMalformedZoneOnlyOnRangesWithoutDay(driver, expression, now)) {
                fuzzMalformedElementZoneWithoutDayCount++;
            }
        }
        if (!isMalformed && hasUnknownDayFilterOnReversedPointInTimeRange(driver, expression, now)) {
            // a day filter of its element that does not parse fails a range between two points in
            // time that starts after it ends, whatever the checks, as it fails one that adds an
            // interval
            Assert.assertTrue(context, isError(strict));
            Assert.assertTrue(context, isError(withoutRangeOrder));
            Assert.assertTrue(context, isError(unchecked));
            fuzzUnknownDayFilterOnReversedRangeCount++;
        }
        if (!isError(strict)) {
            Assert.assertEquals(context, strict, withoutRangeOrder);
            Assert.assertEquals(context, strict, unchecked);
        } else if (strict.contains(RANGE_ORDER_ERROR)) {
            fuzzRangeOrderCount++;
            Assert.assertFalse(context, withoutRangeOrder.contains(RANGE_ORDER_ERROR));
            Assert.assertFalse(context, unchecked.contains(RANGE_ORDER_ERROR));
        } else if (strict.contains(LIMIT_ERROR)) {
            Assert.assertEquals(context, strict, withoutRangeOrder);
            Assert.assertFalse(context, unchecked.contains(LIMIT_ERROR));
        } else {
            // an expression that does not parse fails whatever the checks
            Assert.assertEquals(context, strict, withoutRangeOrder);
            Assert.assertEquals(context, strict, unchecked);
        }

        final CompiledTickExpression compiled;
        try {
            compiled = IntervalUtils.compileTickExpr(driver, configuration, expression, 0, expression.length(), 0);
        } catch (SqlException | CairoException e) {
            // SQL rejects it as it compiles
            return;
        }
        try (compiled) {
            engineJob.setNowAndFixClock(now, driver.getTimestampType());
            compiled.init(null, engineJob);
            intervals.clear();
            // an engine job never fails on a tick expression
            compiled.evaluate(intervals);
            if (isError(unchecked)) {
                fuzzNotParsedCount++;
                if (!isMalformed) {
                    // a well-formed expression that does not parse, such as one with a duration unit
                    // that the timestamp drivers do not add, acts as a null value
                    Assert.assertEquals(context, 0, intervals.size());
                    if (TickExprTest.hasUnknownDurationUnit(expression)) {
                        fuzzUnknownUnitNotParsedCount++;
                    }
                    if (TickExprTest.hasUnknownOffsetUnit(expression)) {
                        fuzzUnknownOffsetUnitNotParsedCount++;
                    }
                }
            } else if (!isMalformed) {
                Assert.assertEquals(context, unchecked, intervalToString(driver, intervals));
            }
            // a cursor that the compiler holds to inspect a query never fails on a tick expression
            // either, and gets the intervals of the engine job
            compileProbe.setNowAndFixClock(now, driver.getTimestampType());
            compiled.init(null, compileProbe);
            compileProbeIntervals.clear();
            compiled.evaluate(compileProbeIntervals);
            Assert.assertEquals(context, intervals, compileProbeIntervals);
        }
    }

    private void assertEngineJobIntervalCount(TimestampDriver driver, SqlExecutionContextImpl engineJob, long now, String expression, int expectedCount) throws SqlException {
        try (CompiledTickExpression compiled = compile(driver, expression)) {
            engineJob.setNowAndFixClock(now, driver.getTimestampType());
            compiled.init(null, engineJob);
            intervals.clear();
            compiled.evaluate(intervals);
            Assert.assertEquals(expression, expectedCount, intervals.size() / 2);
        }
    }

    private void assertEngineJobIntervals(TimestampDriver driver, SqlExecutionContextImpl engineJob, long now, String expression, long... expected) throws SqlException {
        try (CompiledTickExpression compiled = compile(driver, expression)) {
            engineJob.setNowAndFixClock(now, driver.getTimestampType());
            compiled.init(null, engineJob);
            intervals.clear();
            compiled.evaluate(intervals);
            final LongList expectedIntervals = new LongList();
            for (long value : expected) {
                expectedIntervals.add(value);
            }
            TestUtils.assertEquals(expression, intervalToString(driver, expectedIntervals), intervalToString(driver, intervals));
        }
    }

    private void assertIntervalModel(RuntimeIntervalModelBuilder builder, SqlExecutionContextImpl engineJob, long... expected) throws SqlException {
        try (RuntimeIntrinsicIntervalModel model = builder.build()) {
            final LongList actual = model.calculateIntervals(engineJob);
            Assert.assertEquals(expected.length, actual.size());
            for (int i = 0; i < expected.length; i++) {
                Assert.assertEquals(expected[i], actual.getQuick(i));
            }
        } finally {
            builder.clear();
        }
    }

    /**
     * Asserts that the compiled form of the expression, which parses it on evaluation, evaluates it at
     * "now" in the lenient context to the intervals from each start to the instant before each end.
     */
    private void assertLenientIntervals(
            TimestampDriver driver,
            CairoConfiguration limitConfiguration,
            SqlExecutionContextImpl context,
            long now,
            String expression,
            String... startsAndEnds
    ) throws SqlException {
        final String message = expression + " [" + ColumnType.nameOf(driver.getTimestampType()) + (context.isCompileProbe() ? ", compile probe]" : ", engine job]");
        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, limitConfiguration, expression, 0, expression.length(), 0)) {
            Assert.assertTrue(message, compiled.isParsedOnEvaluation());
            context.setNowAndFixClock(now, driver.getTimestampType());
            compiled.init(null, context);
            intervals.clear();
            compiled.evaluate(intervals);
            final String expected = intervalToString(driver, expectedIntervals(driver, startsAndEnds));
            TestUtils.assertEquals(message, expected, intervalToString(driver, intervals));
        }
    }

    private void assertTimestampOverflowRollback(
            TimestampDriver driver,
            CairoConfiguration calendarConfig,
            SqlExecutionContextImpl engineJob,
            SqlExecutionContextImpl user,
            String expression,
            String expectedError,
            boolean isIrRequired
    ) throws SqlException {
        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(
                driver, calendarConfig, expression, 0, expression.length(), 0)) {
            if (isIrRequired) {
                Assert.assertFalse(expression, compiled.isParsedOnEvaluation());
            }

            // Engine job (background job): lenient, preserves prior intervals
            compiled.init(null, engineJob);
            intervals.clear();
            intervals.add(1L, 2L);
            compiled.evaluate(intervals);
            Assert.assertEquals(expression, 2, intervals.size());
            Assert.assertEquals(1L, intervals.getQuick(0));
            Assert.assertEquals(2L, intervals.getQuick(1));

            // Compile probe: lenient, preserves prior intervals
            user.setCompileProbe(true);
            compiled.init(null, user);
            intervals.clear();
            intervals.add(3L, 4L);
            compiled.evaluate(intervals);
            Assert.assertEquals(expression, 2, intervals.size());
            Assert.assertEquals(3L, intervals.getQuick(0));
            Assert.assertEquals(4L, intervals.getQuick(1));
            user.setCompileProbe(false);

            // User query and metadata probe: fails with exact actionable error
            for (boolean isMetadataProbe : new boolean[]{true, false}) {
                user.setMetadataProbe(isMetadataProbe);
                compiled.init(null, user);
                intervals.clear();
                intervals.add(5L, 6L);
                try {
                    compiled.evaluate(intervals);
                    Assert.fail(expression + " (metadataProbe=" + isMetadataProbe + ")");
                } catch (CairoException e) {
                    TestUtils.assertEquals(expression, expectedError, e.getFlyweightMessage());
                    Assert.assertEquals(0, e.getPosition());
                }
                Assert.assertEquals(expression, 2, intervals.size());
                Assert.assertEquals(5L, intervals.getQuick(0));
                Assert.assertEquals(6L, intervals.getQuick(1));
            }
            user.setMetadataProbe(false);
        }
    }

    private CompiledTickExpression compile(TimestampDriver driver, String expression) throws SqlException {
        return IntervalUtils.compileTickExpr(driver, configuration, expression, 0, expression.length(), 0);
    }

    /**
     * Returns whether every element of a generated expression with a timezone of
     * TickExprTest.FUZZ_MALFORMED_ELEMENT_ZONES is a range of business days that holds no day at
     * "now": the same range without the timezone parses to no interval, where one that starts
     * after it ends fails on its order.
     */
    private boolean hasMalformedZoneOnlyOnRangesWithoutDay(TimestampDriver driver, String expression, long now) {
        final String rangeEnd = ".." + TickExprTest.FUZZ_BUSINESS_DAY_RANGE_END;
        for (String zone : TickExprTest.FUZZ_MALFORMED_ELEMENT_ZONES) {
            for (int i = expression.indexOf(zone); i >= 0; i = expression.indexOf(zone, i + 1)) {
                if (!expression.startsWith(rangeEnd, i - rangeEnd.length())) {
                    return false;
                }
                // a generated range holds no ',' or '[', so the last one before the timezone
                // starts its element
                final int elementStart = Math.max(expression.lastIndexOf(',', i), expression.lastIndexOf('[', i)) + 1;
                if (!"[]".equals(parse(driver, "[" + expression.substring(elementStart, i) + "]", now, IntervalUtils.TICK_CHECK_ALL))) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * Returns whether every element of a generated expression with a timezone of
     * TickExprTest.FUZZ_MALFORMED_ELEMENT_ZONES is a range that starts after it ends at "now": the
     * same range without the timezone fails on its order with all the checks.
     */
    private boolean hasMalformedZoneOnlyOnReversedRanges(TimestampDriver driver, String expression, long now) {
        for (String zone : TickExprTest.FUZZ_MALFORMED_ELEMENT_ZONES) {
            for (int i = expression.indexOf(zone); i >= 0; i = expression.indexOf(zone, i + 1)) {
                // a generated range holds no ',' or '[', so the last one before the timezone
                // starts its element when that is a range, and only a range fails on its order
                final int elementStart = Math.max(expression.lastIndexOf(',', i), expression.lastIndexOf('[', i)) + 1;
                final String range = expression.substring(elementStart, i);
                if (!("error: " + RANGE_ORDER_ERROR).equals(parse(driver, "[" + range + "]", now, IntervalUtils.TICK_CHECK_ALL))) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * Returns whether a generated expression has a range between two points in time with the day
     * filter TickExprTest.FUZZ_UNKNOWN_DAY_FILTER of its element that starts after it ends at
     * "now": the same range without its suffix fails on its order with all the checks.
     */
    private boolean hasUnknownDayFilterOnReversedPointInTimeRange(TimestampDriver driver, String expression, long now) throws SqlException {
        for (int i = expression.indexOf(TickExprTest.FUZZ_UNKNOWN_DAY_FILTER); i >= 0; i = expression.indexOf(TickExprTest.FUZZ_UNKNOWN_DAY_FILTER, i + 1)) {
            // a generated element of a date variable holds no ',' or '[', so the last one before the
            // day filter starts it, and its expression ends at its timezone, if it has one
            final int elementStart = Math.max(expression.lastIndexOf(',', i), expression.lastIndexOf('[', i)) + 1;
            final int zone = expression.indexOf('@', elementStart);
            final String range = expression.substring(elementStart, zone >= 0 && zone < i ? zone : i).trim();
            final int dots = range.indexOf("..");
            if (!range.startsWith("$") || dots < 0) {
                continue;
            }
            final String start = range.substring(0, dots).trim();
            final String end = range.substring(dots + 2).trim();
            if (end.startsWith("$")
                    && !DateVariableExpr.isDayLevel(DateVariableExpr.parseEncoded(start, 0, start.length(), 0))
                    && !DateVariableExpr.isDayLevel(DateVariableExpr.parseEncoded(end, 0, end.length(), 0))
                    && ("error: " + RANGE_ORDER_ERROR).equals(parse(driver, "[" + range + "]", now, IntervalUtils.TICK_CHECK_ALL))) {
                return true;
            }
        }
        return false;
    }

    private String parse(TimestampDriver driver, String expression, long now, int checks) {
        final LongList out = new LongList();
        try {
            IntervalUtils.parseTickExpr(driver, configuration, expression, 0, expression.length(), 0, out, sink, now, checks);
            return intervalToString(driver, out);
        } catch (SqlException e) {
            return "error: " + e.getFlyweightMessage();
        }
    }
}
