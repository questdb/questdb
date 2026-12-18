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

package io.questdb.test.griffin;

import io.questdb.PropertyKey;
import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.sql.async.UnorderedPageFrameReduceJob;
import io.questdb.cairo.sql.async.UnorderedPageFrameSequence;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.FunctionParser;
import io.questdb.griffin.HashJoinGroupByCandidate;
import io.questdb.griffin.HashJoinGroupByFunctions;
import io.questdb.griffin.HashJoinGroupByMetadata;
import io.questdb.griffin.PostOrderTreeTraversalAlgo;
import io.questdb.griffin.PriorityMetadata;
import io.questdb.griffin.SqlCodeGenerator;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.QueryProgress;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.groupby.SumDoubleGroupByFunction;
import io.questdb.griffin.engine.groupby.GroupByMergeShardJob;
import io.questdb.griffin.engine.orderby.RecordComparatorCompiler;
import io.questdb.griffin.engine.orderby.SortedLightRecordCursorFactory;
import io.questdb.griffin.engine.join.HashJoinPayloadSource;
import io.questdb.griffin.engine.join.IntHashJoinBuild;
import io.questdb.griffin.engine.table.AsyncFilterContext;
import io.questdb.griffin.engine.table.AsyncHashJoinGroupByRecordCursorFactory;
import io.questdb.griffin.engine.table.HashJoinBuildFrames;
import io.questdb.griffin.engine.table.HashJoinBuildStage;
import io.questdb.griffin.engine.table.HashJoinGroupByBuildChoiceRecordCursorFactory;
import io.questdb.griffin.engine.table.VirtualRecordCursorFactory;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.IQueryModel;
import io.questdb.griffin.model.QueryColumn;
import io.questdb.griffin.model.QueryModel;
import io.questdb.jit.CompiledFilter;
import io.questdb.mp.Job;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.sql.async.SlotGatedWorkStealingStrategy;
import io.questdb.test.tools.CountingSqlExecutionCircuitBreaker;
import io.questdb.test.tools.LimitedMemoryTracker;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.Closeable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Runs every lifecycle case with INT, LONG or SYMBOL join keys, picked at random per test, so
 * that repeated runs cover all three. A SYMBOL key's probe translates its keys into the build's
 * symbol keys, and its build cursor stays open until close, both for its payload symbols and for
 * those translation lookups.
 */
public class AsyncHashJoinGroupByTest extends AbstractCairoTest {
    private static final String AGGREGATES = "select p.country, year(r.reading_ts) yr, month(r.reading_ts) mo, "
            + "sum(r.energy_kwh) energy, avg(r.irradiance_wm2) irradiance, sum(p.installed_kwp) capacity";
    private static final String SCALAR_AGGREGATES = "select sum(r.energy_kwh) energy, avg(r.irradiance_wm2) irradiance, "
            + "sum(p.installed_kwp) capacity, count(*) n, count(p.country) countries";
    private static final String INNER = " from r join p on r.plant_id=p.plant_id";
    private static final String OUTER = " from r left join p on r.plant_id=p.plant_id";
    private static final int WORKERS = 3;
    // A LONG key stages into MapHashJoinBuild's map; INT and SYMBOL keys take the INT layout.
    private boolean isLongKey;
    private boolean isSymbolKey;
    private int frameRows;
    // When set, fixtures give the build filter context a slot per worker, so that the build may run
    // on the workers; see useParallelBuild().
    private boolean isParallelBuild;
    private int factoryWorkerCount = WORKERS;
    // When set, the fixture hands this stub to the filter context as its JIT handle, so a test
    // can pin which frames the reducer takes the compiled path on.
    private CompiledFilter probeCompiledFilter;

    public AsyncHashJoinGroupByTest() {
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final int keyType = rnd.nextInt(3);
        this.isLongKey = keyType == 1;
        this.isSymbolKey = keyType == 2;
    }

    @After
    public void restorePageFrameSizes() {
        // Fixture cursors change page frame sizes on the shared execution context.
        sqlExecutionContext.restoreToDefaultPageFrameSizes();
    }

    @Before
    public void setUp() {
        factoryProvider = SlotGatedWorkStealingStrategy.newFactoryProvider();
        super.setUp();
    }

    @Test
    public void testUniqueOwnerLocalFrameCancellationAndReuse() throws Exception {
        final int normalStealingThreshold = configuration.getSqlParallelWorkStealingThreshold();
        circuitBreakerConfiguration = new DefaultSqlExecutionCircuitBreakerConfiguration() {
            @Override
            public int getCircuitBreakerThrottle() {
                return 0;
            }
        };
        assertMemoryLeak(() -> {
            frameRows = 16;
            createTables();
            execute("TRUNCATE TABLE r");
            execute("TRUNCATE TABLE p");
            execute("INSERT INTO p VALUES (" + key("1") + ", 'ES', 17)");
            execute("INSERT INTO r SELECT " + key("1") + ", timestamp_sequence('2020-01-01', 60000000), 1.0, 2.0 FROM long_sequence(100000)");
            Assert.assertNull(engine.getMessageBus().getPageFrameReduceDispatcher());
            Assert.assertTrue(100_000 > (long) frameRows * engine.getMessageBus().getUnorderedPageFrameReduceQueue().getCycle());
            SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine, 0);
            try {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                for (boolean isKeyed : new boolean[]{false, true}) {
                    setProperty(PropertyKey.CAIRO_SQL_PARALLEL_WORK_STEALING_THRESHOLD, 0);
                    Hook hook = new Hook();
                    AtomicBoolean isLocal = new AtomicBoolean();
                    hook.onLimit = () -> {
                        isLocal.set(StackWalker.getInstance().walk(frames -> frames.anyMatch(frame ->
                                frame.getClassName().equals(UnorderedPageFrameSequence.class.getName())
                                        && frame.getMethodName().equals("reduceLocally"))));
                        breaker.cancel();
                    };
                    String sql = (isKeyed ? AGGREGATES : SCALAR_AGGREGATES) + INNER + " WHERE r.energy_kwh > 0";
                    // With no workers and an adaptive threshold of zero, a full
                    // queue routes subsequent frames to the owner directly.
                    try (Fixture fixture = new Fixture(sql, "r", ints(0, 1, 2, 3), "p", ints(0, 1, 2), "energy_kwh > 0", hook)) {
                        breaker.reset();
                        try (RecordCursor cursor = fixture.getCursor()) {
                            cursor.hasNext();
                            Assert.fail("expected cancellation during local unique probing");
                        } catch (CairoException error) {
                            Assert.assertTrue(error.isCancellation());
                        }
                        Assert.assertTrue("the cancellation must originate inside local reduction", isLocal.get());
                        Assert.assertTrue("cancellation must stop within one native frame, rows=" + hook.calls.get(),
                                hook.calls.get() >= 32 && hook.calls.get() <= 32 + frameRows);
                        Assert.assertEquals(0, fixture.factory.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                        Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                        hook.onLimit = null;
                        breaker.reset();
                        // The ordinary oracle may use an ordered filter, which
                        // needs owner stealing while no filter workers are running.
                        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_WORK_STEALING_THRESHOLD, normalStealingThreshold);
                        fixture.assertResults(sql);
                    }
                }
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
        });
    }

    @Test
    public void testUniqueLateDuplicateAndEmptyBuildReuse() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String aggregate : new String[]{AGGREGATES, SCALAR_AGGREGATES}) {
                for (String join : new String[]{INNER, OUTER, " FROM p RIGHT JOIN r ON r.plant_id=p.plant_id"}) {
                    String[] filters = join.equals(INNER)
                            ? new String[]{""}
                            : new String[]{"", " WHERE p.installed_kwp > 6 OR p.installed_kwp IS NULL"};
                    for (String filter : filters) {
                        String sql = aggregate + join + filter;
                        // An empty p is the smaller INNER input, so the fixture's orientation holds.
                        execute("TRUNCATE TABLE p");
                        try (Fixture fixture = new Fixture(sql); Reducers reducers = new Reducers()) {
                            for (int execution = 0; execution < 2; execution++) {
                                execute("TRUNCATE TABLE p");
                                fixture.assertResults(sql);
                                execute("INSERT INTO p VALUES (" + key("1") + ", 'Aa', 17), (" + key("2") + ", 'BB', 3), (NULL, NULL, 11), (" + key("-1") + ", 'Aa', 5)");
                                fixture.assertResults(sql);
                                execute("INSERT INTO p VALUES (" + key("1") + ", 'BB', 19)");
                                fixture.assertResults(sql);
                                execute("INSERT INTO p VALUES (NULL, 'Aa', 13), (" + key("1") + ", NULL, 23)");
                                fixture.assertResults(sql);
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testInnerOuterAndNormalizedRight() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String join : new String[]{INNER, OUTER, " from p right join r on r.plant_id=p.plant_id"}) {
                String sql = AGGREGATES + join;
                try (Fixture f = new Fixture(sql)) {
                    f.assertResults(sql);
                    f.assertResults(sql);
                }
            }
        });
    }

    @Test
    public void testEmptyBuildProbeAndAllMisses() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            try (Fixture inner = new Fixture(AGGREGATES + INNER);
                 Fixture outer = new Fixture(AGGREGATES + OUTER)) {
                execute("truncate table p");
                inner.assertResults(AGGREGATES + INNER);
                outer.assertResults(AGGREGATES + OUTER);
                execute("insert into p values (" + key("9") + ", 'IT', 17)");
                inner.assertResults(AGGREGATES + INNER);
                outer.assertResults(AGGREGATES + OUTER);
                execute("truncate table r");
                // The fixtures compiled while both tables held five rows. With r empty, the row of p
                // is more than twice the rows of r: the INNER join would build the larger table, and
                // both joins would size the key table by its rows, so an execution throws
                // TableReferenceOutOfDateException, on which the holder of the factory compiles the
                // query again.
                inner.assertRecompile();
                outer.assertRecompile();
                // A LEFT join compiled now still builds p, without presizing, and probes the empty r.
                try (Fixture emptyProbe = new Fixture(AGGREGATES + OUTER)) {
                    emptyProbe.assertResults(AGGREGATES + OUTER);
                }
                execute("truncate table p");
                inner.assertResults(AGGREGATES + INNER);
                outer.assertResults(AGGREGATES + OUTER);
            }
        });
    }

    @Test
    public void testInnerJoinProbesEmptyIntervalUnderNonEmptyBuild() throws Exception {
        // INT and LONG keys over an interval compile both orientations, and each execution builds the
        // input with fewer rows in its intervals, which is the empty one here. A SYMBOL key keeps the
        // orientation that the table sizes picked.
        useSymbolKey();
        assertMemoryLeak(() -> {
            createTables();
            // r and p hold five rows each, so p builds. No partition of r falls in 2030, so the probe
            // reads no frame under a build of p's five rows.
            final String sql = AGGREGATES + INNER + " WHERE r.reading_ts IN '2030'";
            assertQuery(sql)
                    .noLeakCheck()
                    .withPlan("""
                            Async Hash Join Group By workers: 1
                              logicalJoinType: inner
                              physicalJoinType: inner
                              inputSwapped: false
                              condition: r.plant_id=p.plant_id
                              symbolKeyJoin: true
                              buildStrategy: shared
                              buildPayload: copied when the probe is large enough
                              keys: [country,yr,mo]
                              keyFunctions: [year(r.reading_ts),month(r.reading_ts)]
                              values: [sum(r.energy_kwh),avg(r.irradiance_wm2),sum(p.installed_kwp)]
                                Probe
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: r
                                          intervals: [("2030-01-01T00:00:00.000000Z","2030-12-31T23:59:59.999999Z")]
                                Build
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: p
                            """)
                    .returns("country\tyr\tmo\tenergy\tirradiance\tcapacity\n");
            try (RecordCursorFactory factory = select(sql)) {
                RecordCursorFactory fused = factory;
                while (!(fused instanceof AsyncHashJoinGroupByRecordCursorFactory)) {
                    fused = fused.getBaseFactory();
                    Assert.assertNotNull(sql, fused);
                }
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    // The first read builds, and finds no group.
                    Assert.assertFalse(cursor.hasNext());
                    Assert.assertEquals(5, ((AsyncHashJoinGroupByRecordCursorFactory) fused).getAtom().getFrozenBuild().getRowCount());
                }
            }
        });
    }

    @Test
    public void testBuildReadersUseZeroMaskFastPath() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String sql : new String[]{AGGREGATES + INNER, AGGREGATES + OUTER}) {
                try (Fixture f = new Fixture(sql)) {
                    f.assertResults(sql);
                    try (RecordCursor cursor = f.queryFactory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            cursor.getRecord();
                        }
                        final HashJoinBuildStage stage = f.factory.getAtom().getBuildingStage();
                        final int workerCount = sqlExecutionContext.getSharedQueryWorkerCount();
                        int readerCount = 0;
                        for (int slot = -1; slot < workerCount; slot++) {
                            final HashJoinPayloadSource.Reader reader = stage.getPayloadReader(slot);
                            if (reader != null) {
                                readerCount++;
                                Assert.assertFalse(sql + " slot=" + slot, HashJoinBuildFrames.hasReaderDecodeMask(reader));
                            }
                        }
                        Assert.assertTrue(sql + " expected non-null build payload readers", readerCount > 0);
                    }
                }
            }
        });
    }

    @Test
    public void testPostJoinFiltersDoNotManufactureMisses() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String predicate : new String[]{"p.country is null", "p.installed_kwp is null", "p.installed_kwp > 6", "p.country = 'ES'"}) {
                String sql = "select year(r.reading_ts) yr, count(*) pairs, count(p.plant_id) ids, "
                        + "sum(coalesce(p.installed_kwp, 0.0)) capacity" + OUTER + " where " + predicate;
                try (Fixture f = new Fixture(sql)) {
                    f.assertResults(sql);
                }
            }
        });
    }

    @Test
    public void testRowUpdaterClassPerFactory() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The JIT profiles a class's call sites once for all its instances, so two factories
            // of even the same query must not share the class that calls their generated classes.
            String sql = AGGREGATES + OUTER;
            try (Fixture first = new Fixture(sql); Fixture second = new Fixture(sql)) {
                Class<?> firstClass = first.factory.getAtom().getRowUpdaterClass();
                Class<?> secondClass = second.factory.getAtom().getRowUpdaterClass();
                Assert.assertTrue(firstClass.isHidden());
                Assert.assertTrue(secondClass.isHidden());
                Assert.assertNotSame(firstClass, secondClass);
                first.assertResults(sql);
                second.assertResults(sql);
            }
        });
    }

    @Test
    public void testInputFiltersAndIntervals() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            String sql = AGGREGATES + " from r left join p on r.plant_id=p.plant_id and p.country in ('ES','IT')"
                    + " where r.reading_ts >= '2020-01-01' and r.reading_ts < '2021-01-01' and r.energy_kwh >= 20";
            try (Fixture f = new Fixture(sql,
                    "r where reading_ts >= '2020-01-01' and reading_ts < '2021-01-01'", ints(0, 1, 2, 3),
                    "p where country in ('ES','IT')", ints(0, 1, 2), "energy_kwh >= 20", null)) {
                f.assertResults(sql);
            }
        });
    }

    @Test
    public void testNormalizedRightWithPrunedReorderedProjections() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            String probe = "select energy_kwh e, reading_ts ts, plant_id id, irradiance_wm2 irr from r";
            String build = "select installed_kwp cap, plant_id id, country c from p";
            String sql = "select p.c country, year(r.ts) yr, month(r.ts) mo, sum(r.e) energy, avg(r.irr) irradiance, sum(p.cap) capacity"
                    + " from (" + build + ") p right join (" + probe + ") r on r.id=p.id where p.cap is null";
            try (Fixture f = new Fixture(sql, probe, ints(2, 1, 0, 3), build, ints(2, 0, 1), null, null)) {
                f.assertResults(sql);
            }
        });
    }

    @Test
    public void testColumnTopsProbeSymbolsAndRebinding() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("alter table r add column tag symbol");
            execute("insert into r values (" + key("1") + ", '2022-01-01', 15, 150, 'left')");
            bindVariableService.setDouble(0, 2);
            bindVariableService.setStr(1, "ES");
            String sql = "select r.tag, p.country, sum(r.energy_kwh * $1) energy" + OUTER + " where p.country = $2";
            try (Fixture f = new Fixture(sql, "select tag, energy_kwh, plant_id, reading_ts, irradiance_wm2 from r",
                    ints(4, 2, 0, 1, 3), "p", ints(0, 1, 2), null, null)) {
                f.assertResults(sql);
                execute("truncate table p");
                execute("insert into p values (" + key("1") + ", 'IT', 17), (" + key("1") + ", 'IT', null)");
                bindVariableService.setDouble(0, 7);
                bindVariableService.setStr(1, "IT");
                f.assertResults(sql);
                execute("truncate table p");
                f.assertResults(sql);
            }
        });
    }

    @Test
    public void testCompileCloseEarlyCloseAndReuse() throws Exception {
        assertCompileCloseEarlyCloseAndReuse(true);
    }

    @Test
    public void testScalarCompileCloseEarlyCloseAndReuse() throws Exception {
        assertCompileCloseEarlyCloseAndReuse(false);
    }

    @Test
    public void testConcurrentProbeAndWorkerFailureReuse() throws Exception {
        assertConcurrentProbeAndWorkerFailureReuse(true);
    }

    @Test
    public void testScalarConcurrentProbeAndWorkerFailureReuse() throws Exception {
        assertConcurrentProbeAndWorkerFailureReuse(false);
    }

    @Test
    public void testCancellationInsideDuplicateChainAndReuse() throws Exception {
        assertCancellationInsideDuplicateChainAndReuse(true, 1, 100_000);
    }

    @Test
    public void testCancellationAcrossDuplicateChainsInOneFrameAndReuse() throws Exception {
        assertCancellationInsideDuplicateChainAndReuse(true, 1_000, 100);
    }

    @Test
    public void testScalarCancellationInsideDuplicateChainAndReuse() throws Exception {
        assertCancellationInsideDuplicateChainAndReuse(false, 1, 100_000);
    }

    @Test
    public void testScalarCancellationAcrossDuplicateChainsInOneFrameAndReuse() throws Exception {
        assertCancellationInsideDuplicateChainAndReuse(false, 1_000, 100);
    }

    @Test
    public void testInitializationFailureAndReuse() throws Exception {
        assertInitializationFailureAndReuse(true);
    }

    @Test
    public void testScalarInitializationFailureAndReuse() throws Exception {
        assertInitializationFailureAndReuse(false);
    }

    @Test
    public void testEmptyInnerSkipsProbeButOuterScans() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("truncate table p");
            Hook hook = new Hook();
            hook.isFailing = true;
            try (Fixture inner = new Fixture(AGGREGATES + INNER, "r", ints(0, 1, 2, 3), "p", ints(0, 1, 2), "energy_kwh > 0", hook);
                 Fixture outer = new Fixture(AGGREGATES + OUTER, "r", ints(0, 1, 2, 3), "p", ints(0, 1, 2), "energy_kwh > 0", hook)) {
                inner.assertResults(AGGREGATES + INNER);
                Assert.assertEquals(0, hook.calls.get());
                try (RecordCursor cursor = outer.getCursor()) {
                    cursor.hasNext();
                    Assert.fail();
                } catch (CairoException expected) {
                    Assert.assertTrue(expected.getFlyweightMessage().toString().contains("injected probe failure"));
                }
            }
        });
    }

    @Test
    public void testHighCardinalityMemoryLimitsAcrossStorageAndMergeModes() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("insert into r select " + key("(x%257)::int") + ", timestamp_sequence('2021-02-01', 1000000), 1.0, 2.0 from long_sequence(4096)");
            execute("insert into p select " + key("(x%257)::int") + ", ('country-' || x)::symbol, 3.0 from long_sequence(4096)");
            frameRows = 64;
            for (boolean isParquet : new boolean[]{false, true}) {
                if (isParquet) {
                    execute("alter table r convert partition to parquet where reading_ts >= '2021-02-01'");
                }
                for (int mode = 0; mode < 3; mode++) {
                    setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, mode == 1 ? 1 : Integer.MAX_VALUE);
                    String sql = (mode == 2 ? SCALAR_AGGREGATES
                            : "select p.country, r.plant_id, month(r.reading_ts) mo, sum(r.energy_kwh) energy") + OUTER;
                    try (Fixture f = new Fixture(sql); LimitedMemoryTracker tracker = new LimitedMemoryTracker(0)) {
                        MemoryTracker previous = sqlExecutionContext.getMemoryTracker();
                        try {
                            sqlExecutionContext.setMemoryTracker(tracker);
                            int failures = 0;
                            for (long limit : new long[]{65536, 262144, 1048576, 0}) {
                                tracker.setLimit(limit);
                                try (RecordCursor cursor = f.getRawCursor()) {
                                    while (cursor.hasNext()) {
                                        cursor.getRecord();
                                    }
                                    Assert.assertEquals(mode == 1, f.factory.getAtom().isSharded());
                                    Assert.assertTrue(tracker.getUsed() > 0);
                                } catch (CairoException ex) {
                                    Assert.assertTrue(ex.isOutOfMemory());
                                    Assert.assertNotEquals(0, limit);
                                    failures++;
                                }
                                Assert.assertEquals(0, tracker.getUsed());
                                Assert.assertEquals(0, f.factory.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                            }
                            Assert.assertTrue("must exercise a memory breach", failures > 0);
                        } finally {
                            sqlExecutionContext.setMemoryTracker(previous);
                        }
                        f.assertResults(sql);
                    }
                }
            }
        });
    }

    @Test
    public void testMemoryLimitInPayloadCopyAndReuse() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // Five probe rows over a five-row build: the default ratio copies the build's payload.
            String sql = AGGREGATES + OUTER;
            Hook hook = new Hook();
            hook.isProbeInstrumented = true;
            try (Fixture f = new Fixture(sql, "r", ints(0, 1, 2, 3), "p", ints(0, 1, 2), null, hook);
                 LimitedMemoryTracker tracker = new LimitedMemoryTracker(100_000_000)) {
                MemoryTracker previous = sqlExecutionContext.getMemoryTracker();
                sqlExecutionContext.setMemoryTracker(tracker);
                try {
                    CountDownLatch acquired = new CountDownLatch(1);
                    f.factory.getAtom().getPerWorkerLocks().setTestAcquireLatch(acquired);
                    AtomicLong buildBytes = new AtomicLong(-1);
                    // The first read builds, translates and then copies. The build is frozen and
                    // charged when the owner reaches the probe's frames; the SYMBOL key translation,
                    // which waits for the probe's row count, and the copy follow. The limit admits the
                    // translation, so that the breach stays the copy's.
                    hook.onProbeFrames = () -> {
                        Assert.assertNotNull(f.factory.getAtom().getFrozenBuild());
                        buildBytes.set(tracker.getUsed());
                        tracker.setLimit(tracker.getUsed() + translationBytes());
                    };
                    try (RecordCursor cursor = f.getRawCursor()) {
                        // Opening the cursor builds nothing and charges nothing.
                        Assert.assertNull(f.factory.getAtom().getFrozenBuild());
                        Assert.assertEquals(0, tracker.getUsed());
                        cursor.hasNext();
                        Assert.fail();
                    } catch (CairoException expected) {
                        Assert.assertTrue(expected.isOutOfMemory());
                        // The limit admitted the whole build, so the breach is the copy's allocation.
                        Assert.assertTrue(isThrownFrom(expected, "HashJoinBuildFrames", "beginCopy"));
                    } finally {
                        hook.onProbeFrames = null;
                    }
                    Assert.assertTrue("build must be charged before the copy", buildBytes.get() > 0);
                    // The copy failed on the owner before any probe was dispatched.
                    Assert.assertEquals(1, acquired.getCount());
                    Assert.assertEquals(0, tracker.getUsed());
                    Assert.assertFalse(f.factory.getAtom().isPayloadCopied());
                    tracker.setLimit(100_000_000);
                    // The gate still holds the owner until a worker takes a slot, so this execution
                    // needs reducers; a worker's slot shows that the probe ran after the copy.
                    try (RecordCursor cursor = f.getRawCursor(); Reducers reducers = new Reducers()) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertTrue(f.factory.getAtom().isPayloadCopied());
                    }
                    Assert.assertEquals(0, acquired.getCount());
                    Assert.assertEquals(0, tracker.getUsed());
                } finally {
                    sqlExecutionContext.setMemoryTracker(previous);
                }
                f.assertResults(sql);
            }
        });
    }

    @Test
    public void testMemoryLimitsDuringBuildAndReduceAndReuse() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // Row ids, so that the second limit trips in the reducers rather than in the payload copy,
            // which testMemoryLimitInPayloadCopyAndReuse covers.
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_PAYLOAD_COPY_MAX_SIZE, 0);
            String sql = AGGREGATES + OUTER;
            Hook hook = new Hook();
            hook.isProbeInstrumented = true;
            try (Fixture f = new Fixture(sql, "r", ints(0, 1, 2, 3), "p", ints(0, 1, 2), null, hook);
                 LimitedMemoryTracker tracker = new LimitedMemoryTracker(1)) {
                MemoryTracker previous = sqlExecutionContext.getMemoryTracker();
                sqlExecutionContext.setMemoryTracker(tracker);
                try {
                    // A limit of one byte admits the open cursor, which charges nothing, and fails
                    // the build that the first read starts.
                    try (RecordCursor cursor = f.getRawCursor()) {
                        Assert.assertEquals(0, tracker.getUsed());
                        try {
                            cursor.hasNext();
                            Assert.fail();
                        } catch (CairoException expected) {
                            Assert.assertTrue(expected.isOutOfMemory());
                            Assert.assertTrue(isThrownFrom(expected, "AsyncHashJoinGroupByAtom", "build"));
                        }
                    }
                    // The build failed before the owner reached the probe's frames.
                    Assert.assertEquals(0, hook.probeWalks.get());
                    Assert.assertEquals(0, tracker.getUsed());
                    tracker.setLimit(100_000_000);
                    CountDownLatch acquired = new CountDownLatch(1);
                    f.factory.getAtom().getPerWorkerLocks().setTestAcquireLatch(acquired);
                    AtomicLong buildBytes = new AtomicLong(-1);
                    // The limit tightens to what the frozen build charged and the SYMBOL key
                    // translation that follows charges, so the breach is a reducer's.
                    hook.onProbeFrames = () -> {
                        Assert.assertNotNull(f.factory.getAtom().getFrozenBuild());
                        buildBytes.set(tracker.getUsed());
                        tracker.setLimit(tracker.getUsed() + translationBytes());
                    };
                    try (RecordCursor cursor = f.getRawCursor(); Reducers reducers = new Reducers()) {
                        cursor.hasNext();
                        Assert.fail();
                    } catch (CairoException expected) {
                        Assert.assertTrue(expected.isOutOfMemory());
                    } finally {
                        hook.onProbeFrames = null;
                    }
                    Assert.assertTrue("build must be charged before probe", buildBytes.get() > 0);
                    Assert.assertEquals(0, tracker.getUsed());
                    Assert.assertEquals(0, acquired.getCount());
                    Assert.assertEquals(0, f.factory.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                    tracker.setLimit(100_000_000);
                    try (RecordCursor cursor = f.getRawCursor()) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertTrue(tracker.getUsed() > 0);
                    }
                    Assert.assertEquals(0, tracker.getUsed());
                } finally {
                    sqlExecutionContext.setMemoryTracker(previous);
                }
                f.assertResults(sql);
            }
        });
    }

    @Test
    public void testSlotModeBindChargesNothingAndReducerBreachReleases() throws Exception {
        // INT and LONG keys translate nothing.
        useSymbolKey();
        assertMemoryLeak(() -> {
            createTables();
            // 2,000 more texts in r's dictionary, of a month that r then drops: r's 5 rows read fewer
            // than ceil(2,003 / 256) = 8 rows, so the slots translate through caches of their own.
            execute("INSERT INTO r SELECT ('pad' || x)::symbol, timestamp_sequence('2019-06-01', 1_000_000), 1.0, 2.0 FROM long_sequence(2_000)");
            execute("ALTER TABLE r DROP PARTITION LIST '2019-06'");
            try (TableReader reader = getReader("r")) {
                Assert.assertEquals(2_003, reader.getSymbolMapReader(0).getSymbolCount());
                Assert.assertEquals(5, reader.size());
            }
            // Row ids, so that the breach is a reducer's rather than the payload copy's.
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_PAYLOAD_COPY_MAX_SIZE, 0);
            String sql = AGGREGATES + OUTER;
            Hook hook = new Hook();
            hook.isProbeInstrumented = true;
            try (Fixture f = new Fixture(sql, "r", ints(0, 1, 2, 3), "p", ints(0, 1, 2), null, hook);
                 LimitedMemoryTracker tracker = new LimitedMemoryTracker(100_000_000)) {
                MemoryTracker previous = sqlExecutionContext.getMemoryTracker();
                sqlExecutionContext.setMemoryTracker(tracker);
                try {
                    CountDownLatch acquired = new CountDownLatch(1);
                    f.factory.getAtom().getPerWorkerLocks().setTestAcquireLatch(acquired);
                    AtomicLong buildBytes = new AtomicLong(-1);
                    // The owner reaches the probe's frames before it binds the translation, which the
                    // limit, tightened to what the frozen build charged, then admits: it charges nothing.
                    hook.onProbeFrames = () -> {
                        Assert.assertNotNull(f.factory.getAtom().getFrozenBuild());
                        Assert.assertFalse(f.factory.getAtom().isSymbolKeySlotCached(0));
                        Assert.assertFalse(f.factory.getAtom().isSymbolKeyCacheFilledFromBuild(0));
                        buildBytes.set(tracker.getUsed());
                        tracker.setLimit(tracker.getUsed());
                    };
                    try (RecordCursor cursor = f.getRawCursor(); Reducers reducers = new Reducers()) {
                        cursor.hasNext();
                        Assert.fail();
                    } catch (CairoException expected) {
                        Assert.assertTrue(expected.isOutOfMemory());
                        TestUtils.assertContains(expected.getFlyweightMessage(), "query memory limit exceeded");
                        Assert.assertFalse(isThrownFrom(expected, "HashJoinBuildStage", "bindSymbolKeyTranslation"));
                    } finally {
                        hook.onProbeFrames = null;
                    }
                    Assert.assertTrue("build must be charged before probe", buildBytes.get() > 0);
                    // A worker took a slot, so the breach came after the dispatch, past the bind.
                    Assert.assertEquals(0, acquired.getCount());
                    Assert.assertEquals(0, tracker.getUsed());
                    Assert.assertEquals(0, f.factory.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                    tracker.setLimit(100_000_000);
                    try (RecordCursor cursor = f.getRawCursor()) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertTrue(f.factory.getAtom().isSymbolKeySlotCached(0));
                        Assert.assertEquals(0, f.factory.getAtom().getBuildingStage().getSymbolKeyCacheSizeInBytes(0));
                    }
                    Assert.assertEquals(0, tracker.getUsed());
                } finally {
                    sqlExecutionContext.setMemoryTracker(previous);
                }
                f.assertResults(sql);
            }
        });
    }

    @Test
    public void testTranslationCacheAndBuildMemoryLimitsCloseBuildCursorAndReuse() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The build is small and the probe dictionary is large, which separates the two
            // allocations: the build runs first, and the translation cache follows it once the
            // probe's frames are cut, whose rows the cache is opened for. The probe reads its
            // 200,005 rows, more than one per 256 of its texts, so the cache is the shared one.
            execute("insert into p select " + key("x::int") + ", 'ES', 1.0 from long_sequence(1_000)");
            execute("insert into r select " + key("x::int") + ", timestamp_sequence('2021-03-01', 1_000_000), 1.0, 2.0 from long_sequence(200_000)");
            // The probe holds 200,000 distinct keys, so SYMBOL keys translate through a cache
            // of 800,000 bytes. The build's rows and key table together stay under 64 KiB.
            final long cacheSize = 800_000;
            final long buildLimit = 8 * 1024;
            final long cacheLimit = 512 * 1024;
            MemoryTracker previous = sqlExecutionContext.getMemoryTracker();
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(0)) {
                for (boolean isKeyed : new boolean[]{true, false}) {
                    // A filtered build has no row count, so the build reads rows before it outgrows
                    // the limit. Otherwise the build sizes its rows up front, from its frames.
                    for (boolean isBuildFiltered : new boolean[]{false, true}) {
                        Hook hook = new Hook();
                        hook.isBuildInstrumented = true;
                        hook.isBuildFiltered = isBuildFiltered;
                        hook.isBuildAccepted = true;
                        AtomicLong usedWhileReading = new AtomicLong();
                        hook.onLimit = () -> usedWhileReading.set(tracker.getUsed());
                        String sql = (isKeyed ? AGGREGATES : SCALAR_AGGREGATES) + OUTER;
                        try (Fixture f = new Fixture(sql, "r", ints(0, 1, 2, 3), "p", ints(0, 1, 2), null, hook)) {
                            // INT and LONG keys translate nothing, so only the build limit fails them.
                            // The higher limit admits the build and rejects the cache after it.
                            for (long limit : isSymbolKey ? new long[]{buildLimit, cacheLimit} : new long[]{buildLimit}) {
                                final boolean isCacheFailure = limit == cacheLimit;
                                int opens = hook.buildOpens;
                                hook.calls.set(0);
                                usedWhileReading.set(-1);
                                tracker.setLimit(limit);
                                sqlExecutionContext.setMemoryTracker(tracker);
                                try (RecordCursor cursor = f.getRawCursor()) {
                                    // Opening the cursor opens the build scan and reads no frame of
                                    // it; the first read builds and then sizes the cache.
                                    Assert.assertEquals(opens + 1, hook.buildOpens);
                                    Assert.assertEquals(0, hook.buildReads);
                                    cursor.hasNext();
                                    Assert.fail("expected the query to exceed the memory limit");
                                } catch (CairoException ex) {
                                    Assert.assertTrue(ex.isOutOfMemory());
                                    boolean isInTranslator = false;
                                    boolean isInReserve = false;
                                    boolean isInAppend = false;
                                    for (StackTraceElement frame : ex.getStackTrace()) {
                                        isInTranslator |= frame.getClassName().endsWith("SymbolKeyTranslator");
                                        if (frame.getClassName().endsWith("IntHashJoinBuild") || frame.getClassName().endsWith("MapHashJoinBuild")) {
                                            isInReserve |= frame.getMethodName().equals("reserve");
                                            isInAppend |= frame.getMethodName().equals("appendFrame");
                                        }
                                    }
                                    Assert.assertEquals(isCacheFailure, isInTranslator);
                                    // The unfiltered build knows its row count from its frames and
                                    // sizes its rows before it reads one; the filtered one grows.
                                    Assert.assertEquals(!isCacheFailure && !isBuildFiltered, isInReserve);
                                    Assert.assertEquals(!isCacheFailure && isBuildFiltered, isInAppend);
                                } finally {
                                    sqlExecutionContext.setMemoryTracker(previous);
                                }
                                Assert.assertEquals(opens + 1, hook.buildOpens);
                                Assert.assertEquals(hook.buildOpens, hook.buildCloses);
                                // The build walks every frame before it reads a row, whichever allocation fails.
                                Assert.assertEquals(2, hook.buildReads);
                                if (isBuildFiltered) {
                                    // The cache is charged after the build, never while it reads.
                                    Assert.assertTrue(usedWhileReading.get() > 0);
                                    Assert.assertTrue("build read under a charged cache: " + usedWhileReading.get(),
                                            usedWhileReading.get() < cacheSize);
                                }
                                Assert.assertEquals(0, tracker.getUsed());
                                Assert.assertEquals(0, f.factory.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                                tracker.setLimit(0);
                                sqlExecutionContext.setMemoryTracker(tracker);
                                try (RecordCursor cursor = f.getRawCursor()) {
                                    Assert.assertTrue(cursor.hasNext());
                                    Assert.assertTrue(tracker.getUsed() > 0);
                                } finally {
                                    sqlExecutionContext.setMemoryTracker(previous);
                                }
                                Assert.assertEquals(0, tracker.getUsed());
                                Assert.assertEquals(hook.buildOpens, hook.buildCloses);
                                f.assertResults(sql);
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setMemoryTracker(previous);
            }
        });
    }

    @Test
    public void testMixedParquetNativeReuseAndDecoderFailure() throws Exception {
        assertMixedParquetNativeReuseAndDecoderFailure(true);
    }

    @Test
    public void testScalarMixedParquetNativeReuseAndDecoderFailure() throws Exception {
        assertMixedParquetNativeReuseAndDecoderFailure(false);
    }

    @Test
    public void testBuildCancellationAndReuseKeyedAndScalar() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("insert into p select " + key("x::int") + ", ('s'||x)::symbol, x*0.5 from long_sequence(1007)");
            SqlExecutionCircuitBreaker previousBreaker = sqlExecutionContext.getCircuitBreaker();
            MemoryTracker previousTracker = sqlExecutionContext.getMemoryTracker();
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(100_000_000)) {
                for (boolean isKeyed : new boolean[]{true, false}) {
                    String sql = (isKeyed ? AGGREGATES : SCALAR_AGGREGATES) + OUTER;
                    Hook hook = new Hook();
                    hook.isBuildInstrumented = true;
                    hook.isProbeInstrumented = true;
                    try (Fixture f = new Fixture(sql, "r", ints(0, 1, 2, 3), "p", ints(0, 1, 2), null, hook)) {
                        // Opening the cursor checks once, and the first read checks at the build
                        // cursor's frames, build phases and per MiB of growth, not per build row.
                        // Cancel at each of those checks in turn.
                        BuildCheckBreaker counting = new BuildCheckBreaker(previousBreaker, Long.MAX_VALUE);
                        // The owner reaches the probe's frames once the build is frozen, so the
                        // checks counted there are the ones up to the end of the build.
                        AtomicLong buildChecks = new AtomicLong(-1);
                        hook.onProbeFrames = () -> buildChecks.set(counting.checks);
                        ((SqlExecutionContextImpl) sqlExecutionContext).with(counting);
                        sqlExecutionContext.setMemoryTracker(tracker);
                        try (RecordCursor cursor = f.getRawCursor()) {
                            final long openChecks = counting.checks;
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertTrue("the build must check the breaker: " + buildChecks.get(), buildChecks.get() > openChecks);
                        } finally {
                            hook.onProbeFrames = null;
                            ((SqlExecutionContextImpl) sqlExecutionContext).with(previousBreaker);
                            sqlExecutionContext.setMemoryTracker(previousTracker);
                        }
                        Assert.assertEquals(0, tracker.getUsed());
                        Assert.assertTrue("build checks must not scale with 1,012 build rows: " + buildChecks.get(),
                                buildChecks.get() < 1_012);
                        for (long failAt = 1; failAt <= buildChecks.get(); failAt++) {
                            BuildCheckBreaker breaker = new BuildCheckBreaker(previousBreaker, failAt);
                            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                            sqlExecutionContext.setMemoryTracker(tracker);
                            final int probeWalks = hook.probeWalks.get();
                            try (RecordCursor cursor = f.getRawCursor()) {
                                cursor.hasNext();
                                Assert.fail("expected cancellation during build at " + failAt);
                            } catch (CairoException ex) {
                                Assert.assertTrue(ex.isCancellation());
                            }
                            // The cancellation landed before the owner reached the probe's frames.
                            Assert.assertEquals(probeWalks, hook.probeWalks.get());
                            Assert.assertEquals(hook.buildOpens, hook.buildCloses);
                            Assert.assertEquals(0, tracker.getUsed());
                            Assert.assertEquals(0, f.factory.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                            ((SqlExecutionContextImpl) sqlExecutionContext).with(previousBreaker);
                            sqlExecutionContext.setMemoryTracker(previousTracker);
                            f.assertResults(sql);
                        }
                    }
                }
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previousBreaker);
                sqlExecutionContext.setMemoryTracker(previousTracker);
            }
        });
    }

    @Test
    public void testCancellationDuringLargeKeyTranslationAndReuse() throws Exception {
        assertMemoryLeak(() -> {
            // A symbol capacity for the key count keeps each keyOf() lookup short.
            createTables(isSymbolKey ? "symbol capacity 524288" : "int");
            // With SYMBOL keys, the probe's 300,000 distinct keys size a translation cache that
            // clears in two MiB chunks, after the build has read every one of its rows.
            final int keyCount = 300_000;
            execute("insert into p select " + key("x::int") + ", ('c'||(x%64))::symbol, x*0.5 from long_sequence(" + keyCount + ")");
            execute("insert into r select " + key("x::int") + ", timestamp_sequence('2021-03-01', 1_000_000), 1.0, 2.0 from long_sequence(" + keyCount + ")");
            frameRows = 65_536;
            SqlExecutionCircuitBreaker previousBreaker = sqlExecutionContext.getCircuitBreaker();
            MemoryTracker previousTracker = sqlExecutionContext.getMemoryTracker();
            String sql = AGGREGATES + OUTER;
            Hook hook = new Hook();
            hook.isBuildInstrumented = true;
            hook.isProbeInstrumented = true;
            try (
                    LimitedMemoryTracker tracker = new LimitedMemoryTracker(0);
                    Fixture f = new Fixture(sql, "r", ints(0, 1, 2, 3), "p", ints(0, 1, 2), null, hook)
            ) {
                BuildCheckBreaker counting = new BuildCheckBreaker(previousBreaker, Long.MAX_VALUE);
                // The owner reaches the probe's frames once the build is frozen, so the checks
                // counted there are the ones up to the end of the build. The cache is cleared after
                // them, since the translation waits for the probe's row count.
                AtomicLong buildChecks = new AtomicLong(-1);
                hook.onProbeFrames = () -> buildChecks.set(counting.checks);
                ((SqlExecutionContextImpl) sqlExecutionContext).with(counting);
                sqlExecutionContext.setMemoryTracker(tracker);
                final long executionChecks;
                try (RecordCursor cursor = f.getRawCursor()) {
                    // Opening the cursor reads no build frame; the first read builds.
                    Assert.assertEquals(0, hook.buildReads);
                    Assert.assertTrue(cursor.hasNext());
                    // The first read builds, translates, probes and merges.
                    executionChecks = counting.checks;
                    // The build spans several frames of 65,536 rows.
                    Assert.assertTrue("build frames: " + hook.buildReads, hook.buildReads > 3);
                } finally {
                    hook.onProbeFrames = null;
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(previousBreaker);
                    sqlExecutionContext.setMemoryTracker(previousTracker);
                }
                // Checks follow the build cursor's frames, the build phases and MiB of build
                // memory, not the rows.
                Assert.assertTrue("build checks must not scale with " + keyCount + " keys: " + buildChecks.get(),
                        buildChecks.get() > 0 && buildChecks.get() < 128);
                int cacheCancellations = 0;
                int buildCancellations = 0;
                // Cancel at each check of the execution in turn: the build's, then those after the
                // owner reached the probe's frames, the translation's among them.
                for (long failAt = 1; failAt <= executionChecks; failAt++) {
                    BuildCheckBreaker breaker = new BuildCheckBreaker(previousBreaker, failAt);
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                    sqlExecutionContext.setMemoryTracker(tracker);
                    final int probeWalks = hook.probeWalks.get();
                    try (RecordCursor cursor = f.getRawCursor()) {
                        cursor.hasNext();
                        Assert.fail("expected cancellation at check " + failAt);
                    } catch (CairoException ex) {
                        Assert.assertTrue(ex.isCancellation());
                        boolean isInTranslator = false;
                        boolean isInBuildLoop = false;
                        for (StackTraceElement frame : ex.getStackTrace()) {
                            isInTranslator |= frame.getClassName().endsWith("SymbolKeyTranslator");
                            isInBuildLoop |= frame.getClassName().endsWith("AsyncHashJoinGroupByAtom")
                                    && frame.getMethodName().equals("build");
                        }
                        if (isInTranslator) {
                            cacheCancellations++;
                            // The translation waits for the probe's frames, which the owner reached.
                            Assert.assertTrue("translator check " + failAt + " of " + buildChecks.get(), failAt > buildChecks.get());
                        } else if (isInBuildLoop) {
                            buildCancellations++;
                        }
                    } finally {
                        ((SqlExecutionContextImpl) sqlExecutionContext).with(previousBreaker);
                        sqlExecutionContext.setMemoryTracker(previousTracker);
                    }
                    // A cancellation up to the build's last check landed before the owner reached the
                    // probe's frames, and any later one after.
                    Assert.assertEquals(failAt <= buildChecks.get() ? probeWalks : probeWalks + 1, hook.probeWalks.get());
                    // The cache clears after the build, so its cancellations are not row ones.
                    Assert.assertEquals(hook.buildOpens, hook.buildCloses);
                    Assert.assertEquals(0, tracker.getUsed());
                    Assert.assertEquals(0, f.factory.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                }
                Assert.assertEquals(isSymbolKey ? 2 : 0, cacheCancellations);
                // Frame boundaries and key table growth cancel while the build reads its rows.
                Assert.assertTrue("expected cancellations between build rows: " + buildCancellations, buildCancellations > 1);
                f.assertResults(sql);
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previousBreaker);
                sqlExecutionContext.setMemoryTracker(previousTracker);
            }
        });
    }

    @Test
    public void testSmallBuildDictionaryTranslatesFromTheBuildSide() throws Exception {
        // INT and LONG keys translate nothing.
        useSymbolKey();
        assertMemoryLeak(() -> {
            createTables();
            // p's dictionary holds the texts 1 and 2. r's holds 1, 3 and 2, and then every text up
            // to 2000, which the probe reads, almost all of them absent from p. Both sides hold NULL.
            execute("INSERT INTO r SELECT " + key("x::int") + ", timestamp_sequence('2021-03-01', 1_000_000), 1.0, 2.0 FROM long_sequence(2_000)");
            for (String sql : new String[]{AGGREGATES + INNER, AGGREGATES + OUTER}) {
                Hook hook = new Hook();
                hook.isBuildInstrumented = true;
                hook.isProbeInstrumented = true;
                hook.isSymbolLookupCounted = true;
                try (Fixture f = new Fixture(sql, "r", ints(0, 1, 2, 3), "p", ints(0, 1, 2), null, hook)) {
                    for (int run = 0; run < 2; run++) {
                        hook.buildKeyOfCalls.set(0);
                        hook.probeKeyOfCalls.set(0);
                        try (RecordCursor cursor = f.getRawCursor()) {
                            int rows = 0;
                            while (cursor.hasNext()) {
                                rows++;
                            }
                            Assert.assertTrue(sql, rows > 0);
                        }
                        // The build dictionary is a thousandth of the probe's, so every execution
                        // looks each of its two texts up in the probe dictionary once, and no probe
                        // key looks its text up in the build dictionary.
                        Assert.assertEquals(sql, 0, hook.buildKeyOfCalls.get());
                        Assert.assertEquals(sql, 2, hook.probeKeyOfCalls.get());
                    }
                    f.assertResults(sql);
                }
            }
        });
    }

    @Test
    public void testSmallBuildDictionaryTranslatesLazilyOverAnOverloadedProbeDictionary() throws Exception {
        // INT and LONG keys translate nothing.
        useSymbolKey();
        // Without auto-scaling, r's dictionary keeps its declared capacity while it grows far past
        // it, so a lookup in r's dictionary scans a long hash bucket.
        setProperty(PropertyKey.CAIRO_AUTO_SCALE_SYMBOL_CAPACITY, "false");
        assertMemoryLeak(() -> {
            Assert.assertFalse(configuration.autoScaleSymbolCapacity());
            createTables();
            // The same dictionaries as testSmallBuildDictionaryTranslatesFromTheBuildSide: p's
            // holds 2 texts and r's 2,000, but now at about sixteen texts per unit of r's capacity.
            execute("INSERT INTO r SELECT " + key("x::int") + ", timestamp_sequence('2021-03-01', 1_000_000), 1.0, 2.0 FROM long_sequence(2_000)");
            try (TableReader reader = getReader("r")) {
                Assert.assertEquals(128, reader.getSymbolMapReader(0).getSymbolCapacity());
                Assert.assertEquals(2_000, reader.getSymbolMapReader(0).getSymbolCount());
            }
            for (String sql : new String[]{AGGREGATES + INNER, AGGREGATES + OUTER}) {
                Hook hook = new Hook();
                hook.isBuildInstrumented = true;
                hook.isProbeInstrumented = true;
                hook.isSymbolLookupCounted = true;
                try (Fixture f = new Fixture(sql, "r", ints(0, 1, 2, 3), "p", ints(0, 1, 2), null, hook)) {
                    for (int run = 0; run < 2; run++) {
                        hook.buildKeyOfCalls.set(0);
                        hook.probeKeyOfCalls.set(0);
                        try (RecordCursor cursor = f.getRawCursor()) {
                            int rows = 0;
                            while (cursor.hasNext()) {
                                rows++;
                            }
                            Assert.assertTrue(sql, rows > 0);
                        }
                        // No build text is looked up in r's overloaded dictionary. Each of the
                        // 2,000 probe keys the execution reads looks its text up in p's instead.
                        Assert.assertEquals(sql, 0, hook.probeKeyOfCalls.get());
                        Assert.assertEquals(sql, 2_000, hook.buildKeyOfCalls.get());
                    }
                    f.assertResults(sql);
                }
            }
        });
    }

    @Test
    public void testBuildSourceFailureDoesNotReplayAndReusesKeyedAndScalar() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The build reads its input a page frame at a time, so one-row frames let the injected
            // failure land after one, three or five of the build's five rows.
            frameRows = 1;
            MemoryTracker previous = sqlExecutionContext.getMemoryTracker();
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(100_000_000)) {
                for (boolean isKeyed : new boolean[]{true, false}) {
                    Hook hook = new Hook();
                    hook.isBuildInstrumented = true;
                    String sql = (isKeyed ? AGGREGATES : SCALAR_AGGREGATES) + OUTER;
                    try (Fixture f = new Fixture(sql, "r", ints(0, 1, 2, 3), "p", ints(0, 1, 2), null, hook)) {
                        for (int failAt : new int[]{1, 3, 5}) {
                            hook.buildFailAt = failAt;
                            int opens = hook.buildOpens;
                            sqlExecutionContext.setMemoryTracker(tracker);
                            try (RecordCursor cursor = f.getRawCursor()) {
                                // Opening the cursor opens the build scan and reads no frame of it,
                                // so the frame walk fails in the first read.
                                Assert.assertEquals(opens + 1, hook.buildOpens);
                                Assert.assertEquals(0, hook.buildReads);
                                cursor.hasNext();
                                Assert.fail("expected source failure");
                            } catch (CairoException ex) {
                                Assert.assertEquals("injected build source failure", ex.getFlyweightMessage().toString());
                            }
                            Assert.assertEquals(opens + 1, hook.buildOpens);
                            Assert.assertEquals(hook.buildOpens, hook.buildCloses);
                            Assert.assertEquals(failAt, hook.buildReads);
                            Assert.assertEquals(0, tracker.getUsed());
                            Assert.assertEquals(0, f.factory.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                            hook.buildFailAt = 0;
                            sqlExecutionContext.setMemoryTracker(previous);
                            f.assertResults(sql);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setMemoryTracker(previous);
            }
        });
    }

    @Test
    public void testLogicalTypeConversion() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("alter table r convert partition to parquet where reading_ts < '2020-02-01'");
            execute("alter table r alter column energy_kwh type float");
            String sql = AGGREGATES.replace("sum(r.energy_kwh)", "sum(r.energy_kwh::double)") + OUTER;
            try (Fixture f = new Fixture(sql)) {
                f.assertResults(sql);
            }
        });
    }

    @Test
    public void testOuterMissFrameCancellationAndDuplicateTimeoutAndReuse() throws Exception {
        assertMemoryLeak(() -> {
            frameRows = 1024;
            createTables();
            SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            try {
                for (boolean isTimedOut : new boolean[]{false, true}) {
                    execute("truncate table r");
                    execute("truncate table p");
                    execute("insert into r select " + key("1") + ", timestamp_sequence('2020-01-01',1000000), 1.0, 2.0 from long_sequence("
                            + (isTimedOut ? 1 : 1000) + ")");
                    if (isTimedOut) {
                        execute("insert into p select " + key("1") + ",'ES',null::double from long_sequence(100000)");
                    }
                    for (boolean isKeyed : new boolean[]{false, true}) {
                        Hook hook = new Hook();
                        AtomicBoolean timedOut = new AtomicBoolean();
                        // Deterministically expire at a joined-pair boundary, without a wall-clock race.
                        AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine) {
                            @Override
                            public int getState() {
                                return timedOut.get() && hook.calls.get() >= 32 ? STATE_TIMEOUT : super.getState();
                            }

                            @Override
                            public void statefulThrowExceptionIfTrippedNoThrottle() {
                                if (getState() == STATE_TIMEOUT) {
                                    throw CairoException.queryTimedOut();
                                }
                                super.statefulThrowExceptionIfTrippedNoThrottle();
                            }
                        };
                        ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                        String sql = (isKeyed ? AGGREGATES : SCALAR_AGGREGATES) + OUTER + " where p.installed_kwp is null";
                        try (Fixture f = new Fixture(sql, "r", ints(0, 1, 2, 3), "p", ints(0, 1, 2), null, hook)) {
                            timedOut.set(isTimedOut);
                            hook.cancel = isTimedOut ? null : breaker;
                            try (RecordCursor cursor = f.getCursor()) {
                                cursor.hasNext();
                                Assert.fail("expected interruption inside probe");
                            } catch (CairoException ex) {
                                Assert.assertEquals(isTimedOut ? SqlExecutionCircuitBreaker.STATE_TIMEOUT
                                        : SqlExecutionCircuitBreaker.STATE_CANCELLED, ex.getInterruptionReason());
                            }
                            // Misses stop at the frame boundary; duplicate pairs stop at the next pair budget of one frame.
                            Assert.assertTrue("bounded probe work: " + hook.calls.get(),
                                    hook.calls.get() >= 32 && hook.calls.get() <= frameRows);
                            if (!isTimedOut) {
                                Assert.assertEquals("the single all-miss frame finishes before owner cancellation", 1000, hook.calls.get());
                            }
                            Assert.assertEquals(0, f.factory.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                            Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                            timedOut.set(false);
                            hook.cancel = null;
                            breaker.reset();
                            f.assertResults(sql);
                        }
                    }
                }
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
        });
    }

    @Test
    public void testRejectedProbeFrameCancellationAcrossStorageAndReuse() throws Exception {
        assertProbeFrameCancellationAcrossStorageAndReuse(false);
    }

    @Test
    public void testUniqueProbeFrameCancellationAcrossStorageAndReuse() throws Exception {
        assertProbeFrameCancellationAcrossStorageAndReuse(true);
    }

    @Test
    public void testNetworkDuplicateChecksArePeriodicAndBounded() throws Exception {
        assertNetworkProbeChecksArePeriodicAndBounded(true);
    }

    @Test
    public void testNetworkProbeChecksAtFrameBoundaries() throws Exception {
        assertNetworkProbeChecksArePeriodicAndBounded(false);
    }

    @Test
    public void testOutputCancellationAndReuseAllMapTypes() throws Exception {
        assertMemoryLeak(() -> {
            createMergeTables();
            SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine, 0);
            CountingSqlExecutionCircuitBreaker counting = new CountingSqlExecutionCircuitBreaker(breaker);
            try {
                for (int threshold : new int[]{1, Integer.MAX_VALUE}) {
                    setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, threshold);
                    for (String key : new String[]{"r.plant_id", "r.reading_ts", "r.plant_id, r.reading_ts"}) {
                        String sql = "select " + key + ", sum(r.energy_kwh)" + INNER;
                        try (Fixture f = new Fixture(sql)) {
                            ((SqlExecutionContextImpl) sqlExecutionContext).with(counting);
                            breaker.reset();
                            try (RecordCursor cursor = f.getCursor()) {
                                // As in AsyncGroupByRecordCursor, the result-building phase observes
                                // cancellation before the first group is exposed.
                                breaker.cancel();
                                cursor.hasNext();
                                Assert.fail("expected cancellation before output");
                            } catch (CairoException ex) {
                                Assert.assertTrue(ex.isCancellation());
                            }
                            Assert.assertEquals(0, f.factory.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                            Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                            breaker.reset();
                            try (RecordCursor cursor = f.getCursor()) {
                                Assert.assertTrue(cursor.hasNext());
                                final long checks = counting.getCheckCount();
                                int groups = 1;
                                while (cursor.hasNext()) {
                                    groups++;
                                }
                                Assert.assertTrue(groups > 1);
                                Assert.assertEquals("materialized groups must be returned without per-group breaker checks",
                                        checks, counting.getCheckCount());
                            }
                            f.assertResults(sql);
                        }
                    }
                }
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
        });
    }

    @Test
    public void testRejectedSerialBuildCancellationAndReuse() throws Exception {
        assertRejectedBuildCancellationAndReuse(0, false);
    }

    @Test
    public void testRejectedAsyncBuildCancellationAndReuse() throws Exception {
        assertRejectedBuildCancellationAndReuse(1, false);
    }

    @Test
    public void testRejectedJitBuildCancellationAndReuse() throws Exception {
        assertRejectedBuildCancellationAndReuse(2, false);
    }

    @Test
    public void testRejectedParallelBuildCancellationAndReuse() throws Exception {
        assertRejectedBuildCancellationAndReuse(1, true);
    }

    @Test
    public void testRejectedParallelJitBuildCancellationAndReuse() throws Exception {
        assertRejectedBuildCancellationAndReuse(2, true);
    }

    @Test
    public void testParallelBuildMemoryLimitsAtEveryStepAndReuse() throws Exception {
        assertMemoryLeak(() -> {
            useParallelBuild();
            // Every build copies its payload, so that the copy round runs on the workers as well.
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_PAYLOAD_COPY_PARALLEL_MIN_PROBE_RATIO, "0");
            frameRows = 8;
            createTables();
            execute("insert into p select " + key("(x % 50)::int") + ", ('s' || (x % 7))::symbol, x * 0.5 from long_sequence(200)");
            MemoryTracker previous = sqlExecutionContext.getMemoryTracker();
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(1); Reducers ignored = new Reducers()) {
                for (boolean isKeyed : new boolean[]{true, false}) {
                    String sql = (isKeyed ? AGGREGATES : SCALAR_AGGREGATES) + OUTER;
                    Hook hook = new Hook();
                    hook.isProbeInstrumented = true;
                    try (Fixture f = new Fixture(sql, "r", ints(0, 1, 2, 3), "p", ints(0, 1, 2), null, hook)) {
                        // The owner reaches the probe's frames once the rounds have frozen the build,
                        // which tells a failure of the build from one of the translation, the copy or
                        // the probe.
                        AtomicBoolean isBuilt = new AtomicBoolean();
                        hook.onProbeFrames = () -> {
                            isBuilt.set(true);
                            Assert.assertTrue(f.factory.getAtom().isBuiltInRounds());
                            Assert.assertTrue(f.factory.getAtom().getBuildPartitionCount() > 1);
                        };
                        // Raise the limit until the query fits, failing it on the way at every
                        // allocation of the rounds, the copy and the probe that a step lands on.
                        int buildFailures = 0;
                        for (long limit = 1; ; limit += 256) {
                            tracker.setLimit(limit);
                            sqlExecutionContext.setMemoryTracker(tracker);
                            isBuilt.set(false);
                            // Opening the cursor charges nothing, so no limit fails it.
                            try (RecordCursor cursor = f.getRawCursor()) {
                                Assert.assertEquals(0, tracker.getUsed());
                                try {
                                    while (cursor.hasNext()) {
                                        Assert.assertTrue(f.factory.getAtom().isPayloadCopied());
                                    }
                                    Assert.assertTrue(isBuilt.get());
                                    break;
                                } catch (CairoException e) {
                                    Assert.assertTrue(e.getFlyweightMessage().toString(), e.isOutOfMemory());
                                    if (!isBuilt.get()) {
                                        buildFailures++;
                                    }
                                }
                            } finally {
                                sqlExecutionContext.setMemoryTracker(previous);
                            }
                            Assert.assertEquals(0, tracker.getUsed());
                            Assert.assertEquals(0, f.factory.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                        }
                        hook.onProbeFrames = null;
                        Assert.assertTrue("build failures: " + buildFailures, buildFailures > 10);
                        Assert.assertEquals(0, tracker.getUsed());
                        f.assertResults(sql);
                    }
                }
            } finally {
                sqlExecutionContext.setMemoryTracker(previous);
            }
        });
    }

    @Test
    public void testParallelBuildFreesKeyScratchesAfterItsFrameTasks() throws Exception {
        assertMemoryLeak(() -> {
            useParallelBuild();
            frameRows = 8;
            createTables();
            execute("insert into p select " + key("(x % 50)::int") + ", ('s' || (x % 7))::symbol, x * 0.5 from long_sequence(200)");
            try (Reducers ignored = new Reducers()) {
                // Frames that keep every row, whose rows go to the heap, and frames that a filter thins.
                for (String buildSql : new String[]{"p", "p where installed_kwp > 10"}) {
                    Hook hook = new Hook();
                    hook.isProbeInstrumented = true;
                    try (Fixture f = new Fixture(AGGREGATES + OUTER, "r", ints(0, 1, 2, 3), buildSql, ints(0, 1, 2), null, hook);
                         RecordCursor cursor = f.getRawCursor()) {
                        // The first read builds, and the owner reaches the probe's frames once the
                        // build is frozen and before any probe runs.
                        hook.onProbeFrames = () -> {
                            Assert.assertTrue(f.factory.getAtom().isBuiltInRounds());
                            // A staged key's frame tasks keep their frames' keys in the stagers' scratches,
                            // which the build releases before its partitions take their memory.
                            Assert.assertEquals(0, f.factory.getAtom().getBuildKeyStagerSizeInBytes());
                        };
                        while (cursor.hasNext()) {
                            Assert.assertEquals(0, f.factory.getAtom().getBuildKeyStagerSizeInBytes());
                        }
                        Assert.assertEquals(1, hook.probeWalks.get());
                    }
                }
            }
        });
    }

    @Test
    public void testParallelBuildNeedsThreadSafeFiltersOrWorkerCopies() throws Exception {
        assertMemoryLeak(() -> {
            useParallelBuild();
            frameRows = 2;
            createTables();
            // The fixture steals the build scan's filter without worker copies, which the planner
            // gives every filter that is not thread safe. A thread-safe filter runs on the workers
            // as it is; a regex holds a matcher, so the build stays on the owner.
            final String[][] cases = {
                    {"p.installed_kwp > 6", "installed_kwp > 6", "true"},
                    {"p.country::VARCHAR ~ 'E.*'", "country::VARCHAR ~ 'E.*'", "false"}
            };
            for (String[] filter : cases) {
                for (String aggregates : new String[]{AGGREGATES, SCALAR_AGGREGATES}) {
                    final String sql = aggregates + INNER + " where " + filter[0];
                    try (Fixture f = new Fixture(sql, "r", ints(0, 1, 2, 3), "p where " + filter[1], ints(0, 1, 2), null, null)) {
                        assertBuiltInRounds(f, sql, Boolean.parseBoolean(filter[2]));
                        // Fixture leaves filterUsedColumnIndexes null, so build pools fall back to full projection.
                        try (RecordCursor cursor = f.getCursor()) {
                            Assert.assertTrue(sql, cursor.hasNext());
                            Assert.assertNull(sql, f.factory.getAtom().getBuildingStage().getBuildFilterContext().getOwnerMemoryPool().getProjection());
                        }
                    }
                }
            }
            // So does an outer join's ON condition on the build alone, which the fixture hands over
            // without worker copies and which its hook keeps from being thread safe.
            for (String aggregates : new String[]{AGGREGATES, SCALAR_AGGREGATES}) {
                final String sql = aggregates + OUTER + " and p.installed_kwp > 6";
                final Hook hook = new Hook();
                hook.buildOnFilterSql = "installed_kwp > 6";
                try (Fixture f = new Fixture(sql, "r", ints(0, 1, 2, 3), "p", ints(0, 1, 2), null, hook)) {
                    assertBuiltInRounds(f, sql, false);
                    // Fixture leaves buildOnFilterColumns null, so build pools fall back to full projection.
                    try (RecordCursor cursor = f.getCursor()) {
                        Assert.assertTrue(sql, cursor.hasNext());
                        Assert.assertNull(sql, f.factory.getAtom().getBuildingStage().getBuildFilterContext().getOwnerMemoryPool().getProjection());
                    }
                }
            }
        });
    }

    @Test
    public void testParallelBuildWorkerFailureAndReuse() throws Exception {
        assertMemoryLeak(() -> {
            useParallelBuild();
            frameRows = 16;
            createTables();
            execute("insert into p select " + key("x::int") + ", 'ES', 1.0 from long_sequence(1_000)");
            try (Reducers ignored = new Reducers()) {
                for (boolean isKeyed : new boolean[]{true, false}) {
                    String sql = (isKeyed ? AGGREGATES : SCALAR_AGGREGATES) + OUTER;
                    Hook hook = new Hook();
                    // The build filter accepts every row and calls the hook, which fails on demand,
                    // on whichever thread filters the frame.
                    hook.isBuildFiltered = true;
                    hook.isBuildAccepted = true;
                    hook.isProbeInstrumented = true;
                    try (Fixture f = new Fixture(sql, "r", ints(0, 1, 2, 3), "p", ints(0, 1, 2), null, hook)) {
                        for (int execution = 0; execution < 2; execution++) {
                            hook.isFailing = true;
                            final int probeWalks = hook.probeWalks.get();
                            try (RecordCursor cursor = f.getRawCursor()) {
                                // The first read builds, on the workers, where the filter fails.
                                cursor.hasNext();
                                Assert.fail("expected a build filter failure");
                            } catch (CairoException e) {
                                TestUtils.assertContains(e.getFlyweightMessage(), "injected probe failure");
                            }
                            // The build failed, so the owner never reached the probe's frames.
                            Assert.assertEquals(probeWalks, hook.probeWalks.get());
                            Assert.assertEquals(0, f.factory.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                            Assert.assertNull(f.factory.getAtom().getFrozenBuild());
                            hook.isFailing = false;
                            try (RecordCursor cursor = f.getRawCursor()) {
                                Assert.assertNull(f.factory.getAtom().getFrozenBuild());
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertTrue(f.factory.getAtom().isBuiltInRounds());
                                Assert.assertEquals(1_005, f.factory.getAtom().getFrozenBuild().getRowCount());
                            }
                            f.assertResults(sql);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testBuildChoiceConstructionFailureClosesBothOrientations() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final AsyncHashJoinGroupByRecordCursorFactory scalar;
            final AsyncHashJoinGroupByRecordCursorFactory keyedFactory;
            try (Fixture a = new Fixture("select count(*) n" + INNER);
                 Fixture b = new Fixture("select p.country, count(*) n" + INNER)) {
                // The choice adopts both factories, so the fixtures must not free them too:
                // the leak check then fails unless the rejecting constructor closed them.
                scalar = a.factory;
                keyedFactory = b.factory;
                a.factory = null;
                a.queryFactory = null;
                b.factory = null;
                b.queryFactory = null;
            }
            try {
                new HashJoinGroupByBuildChoiceRecordCursorFactory(scalar, keyedFactory);
                Assert.fail("orientations with different outputs must be rejected");
            } catch (IllegalArgumentException expected) {
                Assert.assertEquals("fused hash join orientations disagree on output", expected.getMessage());
            }
        });
    }

    @Test
    public void testConstructionFailureClosesOwnedResources() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            factoryWorkerCount = 0;
            try (Fixture ignored = new Fixture("select count(*)" + INNER)) {
                Assert.fail("zero worker slots must be rejected");
            } catch (IllegalArgumentException expected) {
                Assert.assertEquals("unsupported fused hash join execution inputs", expected.getMessage());
            }
        });
    }

    @Test
    public void testCompiledProbeFilterRunsOnlyOnPlainFrames() throws Exception {
        assertMemoryLeak(() -> {
            // "note" takes no part in the query, so it can carry the frame-level Parquet type
            // cast and the column top without moving the results.
            execute("create table r (plant_id " + keyType() + ", reading_ts timestamp, energy_kwh double,"
                    + " irradiance_wm2 double, note double) timestamp(reading_ts) partition by month");
            execute("create table p (plant_id " + keyType() + ", country symbol, installed_kwp double)");
            execute("insert into r values (" + key("1") + ", '2020-01-01', 10, 100, 1), (" + key("3") + ", '2020-01-02', 30, 300, 2), "
                    + "(" + key("1") + ", '2020-01-03', 20, 200, 3), (" + key("2") + ", '2020-02-01', 40, null, 4), "
                    + "(null, '2021-01-01', 50, 500, 5)");
            execute("insert into p values (" + key("1") + ", 'ES', 5), (" + key("1") + ", 'ES', 7), (" + key("1")
                    + ", 'IT', null), (" + key("2") + ", null, null), (null, 'ES', 11)");
            final String sql = SCALAR_AGGREGATES + INNER + " WHERE r.energy_kwh > 10";
            // Control: a plain native frame has neither a column top nor a type cast, so the
            // reducer does reach the compiled filter. Without this the two cases below would
            // pass even if the compiled path had been dropped altogether.
            probeCompiledFilter = new PoisonCompiledFilter();
            try (Fixture f = new Fixture(sql, "r", ints(0, 1, 2, 3, -1), "p", ints(0, 1, 2), "energy_kwh > 10", null)) {
                try (RecordCursor cursor = f.getCursor()) {
                    cursor.hasNext();
                    Assert.fail("expected the compiled filter to run on a plain frame");
                } catch (CairoException error) {
                    TestUtils.assertContains(error.getFlyweightMessage(), "compiled probe filter must not run");
                }
            }
            // A lazily converted Parquet column resolves per row through the logical record,
            // which the compiled filter cannot address. A fixed-to-variable conversion is the
            // one the decoder defers to Java, so it is what raises the frame's type-cast flag.
            // The active partition never converts, so the probe reads the converted ones only.
            execute("alter table r convert partition to parquet where reading_ts < '2021-01-01'");
            execute("alter table r alter column note type varchar");
            final String parquetSql = SCALAR_AGGREGATES + INNER
                    + " WHERE r.reading_ts < '2021-01-01' AND r.energy_kwh > 10";
            probeCompiledFilter = new PoisonCompiledFilter();
            try (Fixture f = new Fixture(parquetSql, "r where reading_ts < '2021-01-01'", ints(0, 1, 2, 3, -1),
                    "p", ints(0, 1, 2), "energy_kwh > 10", null)) {
                f.assertResults(parquetSql);
            }
            // A column added now has no data in any existing partition, so every frame of this
            // table carries a column top and the compiled filter cannot run on it either.
            execute("alter table r add column backup_kwh double");
            probeCompiledFilter = new PoisonCompiledFilter();
            try (Fixture f = new Fixture(sql, "r", ints(0, 1, 2, 3, -1, -1), "p", ints(0, 1, 2), "energy_kwh > 10", null)) {
                f.assertResults(sql);
            }
        });
    }

    @Test
    public void testConstructionFailureReleasesCompiledProbeFilter() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            factoryWorkerCount = 0;
            PoisonCompiledFilter compiledFilter = new PoisonCompiledFilter();
            probeCompiledFilter = compiledFilter;
            // The context adopts the JIT handles before the factory constructor runs, so the
            // constructor's own cleanup is what releases them.
            try (Fixture ignored = new Fixture(SCALAR_AGGREGATES + INNER, "r", ints(0, 1, 2, 3), "p",
                    ints(0, 1, 2), "energy_kwh > 10", null)) {
                Assert.fail("zero worker slots must be rejected");
            } catch (IllegalArgumentException expected) {
                Assert.assertEquals("unsupported fused hash join execution inputs", expected.getMessage());
            }
            Assert.assertEquals(1, compiledFilter.closeCount);
        });
    }

    @Test
    public void testOrderedSolarQueryBothMergePaths() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("insert into r values (" + key("1") + ", '2020-01-04', null, null), (" + key("1") + ", '2020-01-05', 70, 800), "
                    + "(" + key("2") + ", '2020-02-02', null, null)");
            frameRows = 2;
            for (boolean isSharded : new boolean[]{false, true}) {
                setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, isSharded ? 1 : Integer.MAX_VALUE);
                final String right = " from p right join r on r.plant_id=p.plant_id";
                for (String join : new String[]{INNER, OUTER, right}) {
                    // A RIGHT join keeps the ordinary plan for an interval on r, which it preserves,
                    // so its fused plan probes all of r.
                    final boolean isRight = join.equals(right);
                    String probeSql = isRight ? "r" : "r where reading_ts >= '2020-01-01' and reading_ts < '2025-01-01'";
                    String predicate = isRight ? "" : " where r.reading_ts >= '2020-01-01' and r.reading_ts < '2025-01-01'";
                    String buildSql = "p";
                    if (join.equals(INNER)) {
                        predicate += " and p.country in ('ES','IT')";
                        buildSql += " where country in ('ES','IT')";
                    }
                    String sql = AGGREGATES + join + predicate;
                    try (Fixture f = new Fixture(sql, probeSql, ints(0, 1, 2, 3), buildSql, ints(0, 1, 2), null, null)) {
                        f.projectAndSort(new String[]{"country", "yr", "mo", "energy", "irradiance", "energy / nullif(capacity, 0)"},
                                new String[]{"country", "yr", "mo", "total_energy_kwh", "avg_irradiance", "specific_yield_kwh_kwp"}, 1, 2, 3);
                        String expected = "select p.country, year(r.reading_ts) yr, month(r.reading_ts) mo, "
                                + "sum(r.energy_kwh) total_energy_kwh, avg(r.irradiance_wm2) avg_irradiance, "
                                + "sum(r.energy_kwh) / nullif(sum(p.installed_kwp), 0) specific_yield_kwh_kwp"
                                + join + predicate + " order by country, yr, mo";
                        f.assertOrderedResults(expected, isSharded);
                        f.assertOrderedResults(expected, isSharded);
                    }
                }
            }
        });
    }

    @Test
    public void testHighCardinalityConcurrentMergeBothPaths() throws Exception {
        assertMemoryLeak(() -> {
            createMergeTables();
            for (boolean isSharded : new boolean[]{false, true}) {
                setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, isSharded ? 1 : Integer.MAX_VALUE);
                Hook hook = new Hook();
                String sql = mergeSql();
                try (Fixture f = new Fixture(sql, "r", ints(0, 1, 2, 3), "p", ints(0, 1, 2), null, hook);
                     Reducers reducers = new Reducers()) {
                    hook.gate = new CountDownLatch(2);
                    hook.mergeGate = isSharded ? new CountDownLatch(2) : null;
                    f.assertResults(sql, isSharded);
                    Assert.assertTrue("must merge overlapping partial states", hook.mergeCalls.get() > 0);
                    if (isSharded) {
                        Assert.assertEquals("merge workers must run concurrently", 0, hook.mergeGate.getCount());
                    }
                    hook.gate = null;
                    hook.mergeGate = null;
                    f.assertResults(sql, isSharded);
                    Assert.assertEquals(0, f.factory.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                }
            }
        });
    }

    @Test
    public void testMergeFailureDrainsAndReusesBothPaths() throws Exception {
        assertMemoryLeak(() -> {
            createMergeTables();
            for (boolean isSharded : new boolean[]{false, true}) {
                setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, isSharded ? 1 : Integer.MAX_VALUE);
                Hook hook = new Hook();
                String sql = mergeSql();
                try (Fixture f = new Fixture(sql, "r", ints(0, 1, 2, 3), "p", ints(0, 1, 2), null, hook);
                     LimitedMemoryTracker tracker = new LimitedMemoryTracker(100_000_000);
                     Reducers reducers = new Reducers()) {
                    MemoryTracker previous = sqlExecutionContext.getMemoryTracker();
                    sqlExecutionContext.setMemoryTracker(tracker);
                    hook.gate = new CountDownLatch(2);
                    hook.mergeGate = isSharded ? new CountDownLatch(2) : null;
                    hook.isMergeFailing = true;
                    try {
                        try (RecordCursor cursor = f.getRawCursor()) {
                            cursor.hasNext();
                            Assert.fail("expected a merge failure");
                        } catch (CairoException expected) {
                            Assert.assertTrue(expected.getFlyweightMessage().toString().contains("injected merge failure"));
                        }
                        Assert.assertTrue(hook.mergeCalls.get() > 0);
                        Assert.assertEquals(0, tracker.getUsed());
                        Assert.assertEquals(0, f.factory.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                        hook.isMergeFailing = false;
                        hook.gate = null;
                        hook.mergeGate = null;
                        try (RecordCursor cursor = f.getRawCursor()) {
                            Assert.assertEquals(512, rows(cursor, f.factory.getMetadata()).size());
                        }
                        Assert.assertEquals(0, tracker.getUsed());
                    } finally {
                        sqlExecutionContext.setMemoryTracker(previous);
                    }
                    f.assertResults(sql, isSharded);
                }
            }
        });
    }

    @Test
    public void testShardedMergeMemoryLimitDrainsAndReuses() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 1);
        assertMemoryLeak(() -> {
            createMergeTables();
            Hook hook = new Hook();
            String sql = mergeSql();
            try (Fixture f = new Fixture(sql, "r", ints(0, 1, 2, 3), "p", ints(0, 1, 2), null, hook);
                 LimitedMemoryTracker tracker = new LimitedMemoryTracker(100_000_000);
                 Reducers reducers = new Reducers()) {
                MemoryTracker previous = sqlExecutionContext.getMemoryTracker();
                sqlExecutionContext.setMemoryTracker(tracker);
                hook.gate = new CountDownLatch(2);
                hook.mergeTracker = tracker;
                try {
                    try (RecordCursor cursor = f.getRawCursor()) {
                        cursor.hasNext();
                        Assert.fail("expected destination allocation to fail during merge");
                    } catch (CairoException expected) {
                        Assert.assertTrue(expected.isOutOfMemory());
                        Assert.assertTrue(expected.getFlyweightMessage().toString().contains("query memory limit exceeded"));
                    }
                    Assert.assertTrue("breach must happen after merge began", hook.mergeCalls.get() > 0);
                    Assert.assertTrue("sources and build must be charged at merge", hook.mergeBytes > 0);
                    Assert.assertEquals(0, tracker.getUsed());
                    Assert.assertEquals(0, f.factory.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                    hook.gate = null;
                    hook.mergeTracker = null;
                    tracker.setLimit(100_000_000);
                    try (RecordCursor cursor = f.getRawCursor()) {
                        Assert.assertEquals(512, rows(cursor, f.factory.getMetadata()).size());
                    }
                    Assert.assertEquals(0, tracker.getUsed());
                } finally {
                    sqlExecutionContext.setMemoryTracker(previous);
                }
                f.assertResults(sql, true);
            }
        });
    }

    @Test
    public void testMergeCancellationDrainsAndReusesBothPaths() throws Exception {
        assertMemoryLeak(() -> {
            createMergeTables();
            SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            try {
                for (boolean isSharded : new boolean[]{false, true}) {
                    setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, isSharded ? 1 : Integer.MAX_VALUE);
                    Hook hook = new Hook();
                    String sql = mergeSql();
                    try (Fixture f = new Fixture(sql, "r", ints(0, 1, 2, 3), "p", ints(0, 1, 2), null, hook);
                         LimitedMemoryTracker tracker = new LimitedMemoryTracker(100_000_000);
                         Reducers reducers = new Reducers()) {
                        MemoryTracker previousTracker = sqlExecutionContext.getMemoryTracker();
                        sqlExecutionContext.setMemoryTracker(tracker);
                        hook.gate = new CountDownLatch(2);
                        hook.mergeCancel = breaker;
                        try {
                            try (RecordCursor cursor = f.getRawCursor()) {
                                cursor.hasNext();
                                Assert.fail("expected merge cancellation");
                            } catch (CairoException expected) {
                                Assert.assertTrue(expected.isInterruption());
                            }
                            Assert.assertTrue(hook.mergeCalls.get() > 0);
                            Assert.assertEquals(0, tracker.getUsed());
                            Assert.assertEquals(0, f.factory.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                            hook.gate = null;
                            hook.mergeCancel = null;
                            breaker.reset();
                            try (RecordCursor cursor = f.getRawCursor()) {
                                Assert.assertEquals(512, rows(cursor, f.factory.getMetadata()).size());
                            }
                            Assert.assertEquals(0, tracker.getUsed());
                        } finally {
                            sqlExecutionContext.setMemoryTracker(previousTracker);
                        }
                        f.assertResults(sql, isSharded);
                    }
                }
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
        });
    }

    @Test
    public void testOwnerMergeDestinationMemoryLimitAndReuse() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, Integer.MAX_VALUE);
        assertMemoryLeak(() -> {
            createMergeTables();
            Hook hook = new Hook();
            String sql = mergeSql();
            try (Fixture f = new Fixture(sql, "r", ints(0, 1, 2, 3), "p", ints(0, 1, 2), null, hook);
                 LimitedMemoryTracker tracker = new LimitedMemoryTracker(100_000_000);
                 Reducers reducers = new Reducers()) {
                MemoryTracker previous = sqlExecutionContext.getMemoryTracker();
                sqlExecutionContext.setMemoryTracker(tracker);
                // All ten frames belong to workers, leaving the owner destination unopened.
                // The row cap keeps the short tail in a separate frame.
                CountDownLatch acquired = new CountDownLatch(10);
                f.factory.getAtom().getPerWorkerLocks().setTestAcquireLatch(acquired);
                hook.reduceTracker = tracker;
                hook.reduceLimitAt = 20006; // 10003 readings, two matching build payloads each
                try {
                    try (RecordCursor cursor = f.getRawCursor()) {
                        cursor.hasNext();
                        Assert.fail("expected owner destination allocation to breach the live-state limit");
                    } catch (CairoException expected) {
                        Assert.assertTrue(expected.isOutOfMemory());
                    }
                    Assert.assertEquals(0, acquired.getCount());
                    Assert.assertEquals(20006, hook.calls.get());
                    Assert.assertEquals("the destination must fail before any merge update", 0, hook.mergeCalls.get());
                    Assert.assertTrue(hook.mergeBytes > 0);
                    Assert.assertEquals(0, tracker.getUsed());
                    Assert.assertEquals(0, f.factory.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                    hook.reduceTracker = null;
                    f.factory.getAtom().getPerWorkerLocks().setTestAcquireLatch(null);
                    tracker.setLimit(100_000_000);
                    try (RecordCursor cursor = f.getRawCursor()) {
                        Assert.assertEquals(512, rows(cursor, f.factory.getMetadata()).size());
                    }
                    Assert.assertEquals(0, tracker.getUsed());
                } finally {
                    sqlExecutionContext.setMemoryTracker(previous);
                }
                f.assertResults(sql, false);
            }
        });
    }

    @Test
    public void testShardedOutputEmptyBuildAndDictionaryReuse() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 1);
        assertMemoryLeak(() -> {
            createTables();
            for (String join : new String[]{INNER, OUTER}) {
                String sql = AGGREGATES + join;
                try (Fixture f = new Fixture(sql)) {
                    f.assertResults(sql, true);
                    try (RecordCursor cursor = f.getCursor()) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertTrue(f.factory.getAtom().isSharded());
                    }
                    execute("truncate table p");
                    f.assertResults(sql, true);
                    execute("insert into p values (" + key("1") + ", 'FR', 17), (" + key("1") + ", 'DE', 19), (null, 'FR', 11)");
                    f.assertResults(sql, true);
                }
            }
        });
    }

    @Test
    public void testTenThousandJoinedGroupsBothMergePaths() throws Exception {
        assertMemoryLeak(() -> {
            createMergeTables();
            String sql = "select r.reading_ts, p.country, sum(r.energy_kwh) energy, avg(r.irradiance_wm2) irradiance, "
                    + "sum(p.installed_kwp) capacity" + OUTER;
            for (boolean isSharded : new boolean[]{false, true}) {
                setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, isSharded ? 1 : Integer.MAX_VALUE);
                try (Fixture f = new Fixture(sql); Reducers reducers = new Reducers()) {
                    f.assertResults(sql, isSharded);
                    f.assertResults(sql, isSharded);
                }
            }
        });
    }

    @Test
    public void testScalarAllAggregateTypesConcurrent() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 10);
        assertMemoryLeak(() -> {
            createTables();
            execute("insert into r select " + key("(x % 3)::int") + ", timestamp_sequence('2022-01-01', 1000000L), "
                    + "(x % 8)::double, case when x % 3=0 then null else x::double end from long_sequence(1003)");
            String sql = SCALAR_AGGREGATES + ", avg(p.installed_kwp) avg_capacity, count(r.plant_id) ri, "
                    + "count(p.plant_id) pi, count(r.plant_id::long) rl, count(p.plant_id::long) pl, "
                    + "count(r.irradiance_wm2) rd, count(p.installed_kwp) pd" + OUTER + " where r.energy_kwh >= 0";
            Hook hook = new Hook();
            try (Fixture f = new Fixture(sql, "r", ints(0, 1, 2, 3), "p", ints(0, 1, 2), "energy_kwh >= 0", hook);
                 Reducers reducers = new Reducers()) {
                f.factory.getAtom().getPerWorkerLocks().setTestAcquireLatch(new CountDownLatch(2));
                hook.gate = new CountDownLatch(2);
                f.assertResults(sql, false);
                Assert.assertTrue(hook.maxActive.get() >= 2);
                Assert.assertTrue(hook.mergeCalls.get() > 0);
                Assert.assertEquals(0, f.factory.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
            }
        });
    }

    @Test
    public void testScalarMergeFailureAndReuse() throws Exception {
        assertScalarMergeFailureAndReuse(false);
    }

    @Test
    public void testScalarMergeCancellationAndReuse() throws Exception {
        assertScalarMergeFailureAndReuse(true);
    }

    private void assertNetworkProbeChecksArePeriodicAndBounded(boolean hasDuplicates) throws Exception {
        assertMemoryLeak(() -> {
            frameRows = 4096;
            createTables();
            execute("truncate table r");
            execute("truncate table p");
            if (hasDuplicates) {
                execute("insert into r values (" + key("1") + ", '2020-01-01', 1.0, 2.0)");
                execute("insert into p select " + key("1") + ", 'ES', 10.0 from long_sequence(100000)");
            } else {
                execute("insert into r select " + key("1") + ", timestamp_sequence('2020-01-01', 60000000), 1.0, 2.0 from long_sequence(100000)");
                // The build key stays in the probe's symbol dictionary but in no probe row. Otherwise a
                // SYMBOL build drops its only row and the inner join skips probing altogether.
                execute("insert into r values (" + key("2") + ", '2019-01-01', 1.0, 2.0)");
                execute("alter table r drop partition list '2019-01'");
                execute("insert into p values (" + key("2") + ", 'ES', 10)");
            }
            AtomicLong ticks = new AtomicLong(1000);
            AtomicInteger clockReads = new AtomicInteger();
            AtomicInteger frameChecks = new AtomicInteger();
            StackWalker stackWalker = StackWalker.getInstance();
            final int throttle = 64;
            circuitBreakerConfiguration = new DefaultSqlExecutionCircuitBreakerConfiguration() {
                @Override
                public int getCircuitBreakerThrottle() {
                    return throttle;
                }

                @Override
                public MillisecondClock getClock() {
                    return () -> {
                        // Count the reducer's checks, independently of owner wait-loop
                        // polling and frame preparation outside the reducer.
                        if (stackWalker.walk(frames -> frames.anyMatch(frame ->
                                frame.getMethodName().equals("aggregate")
                                        && frame.getClassName().equals(AsyncHashJoinGroupByRecordCursorFactory.class.getName())))) {
                            clockReads.incrementAndGet();
                        } else if (stackWalker.walk(frames -> frames.anyMatch(frame ->
                                frame.getMethodName().equals("reduce")
                                        && frame.getClassName().equals(UnorderedPageFrameReduceJob.class.getName())))) {
                            frameChecks.incrementAndGet();
                        }
                        return ticks.get();
                    };
                }
            };
            SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            try (NetworkSqlExecutionCircuitBreaker breaker = new NetworkSqlExecutionCircuitBreaker(engine, circuitBreakerConfiguration)) {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                for (int storage = 0; storage < (hasDuplicates ? 2 : 3); storage++) {
                    if (storage == 1) {
                        execute("alter table r convert partition to parquet where reading_ts < '2020-02-01'");
                    } else if (storage == 2) {
                        execute("alter table r convert partition to parquet where reading_ts >= '2020-02-01'");
                    }
                    for (boolean isKeyed : new boolean[]{false, true}) {
                        for (int mode = 0; mode < (hasDuplicates ? 1 : 3); mode++) {
                            Hook hook = new Hook();
                            String predicate = hasDuplicates ? "installed_kwp > 0 or p.installed_kwp is null" : mode == 0 ? "energy_kwh < 0" : "energy_kwh > 0";
                            String sql = (isKeyed ? AGGREGATES : SCALAR_AGGREGATES)
                                    + (hasDuplicates || mode == 2 ? OUTER : INNER) + (hasDuplicates ? " where p." : " where r.") + predicate;
                            try (Fixture f = new Fixture(sql, "r", ints(0, 1, 2, 3), "p", ints(0, 1, 2), hasDuplicates ? null : predicate, hook)) {
                                breaker.setTimeout(Long.MAX_VALUE);
                                breaker.resetTimer();
                                try (RecordCursor cursor = f.getCursor()) {
                                    clockReads.set(0);
                                    frameChecks.set(0);
                                    while (cursor.hasNext()) {
                                        // Consume all groups with the active network breaker.
                                    }
                                }
                                Assert.assertEquals("the fixture must exercise every row/pair", 100_000, hook.calls.get());
                                Assert.assertTrue("the shared reducer must check each frame", frameChecks.get() > 0);
                                if (hasDuplicates) {
                                    Assert.assertTrue("duplicate checks must read the clock periodically", clockReads.get() > 0);
                                    // One check per page frame of matched pairs, independent of the row throttle.
                                    Assert.assertTrue("duplicate checks must use a pair budget, actual=" + clockReads.get(),
                                            clockReads.get() <= 100_000 / frameRows);
                                } else {
                                    Assert.assertEquals("rejected rows, misses and outer null extensions use frame checks", 0, clockReads.get());
                                }
                                for (boolean isTimedOut : new boolean[]{false, true}) {
                                    hook.calls.set(0);
                                    breaker.setTimeout(isTimedOut ? 10 : Long.MAX_VALUE);
                                    breaker.resetTimer();
                                    // Reducers measure the timeout from the sequence start time, which the engine
                                    // clock stamps. Start it at the breaker's current tick, as both share a clock in production.
                                    setCurrentMicros(ticks.get() * 1000);
                                    hook.onLimit = isTimedOut ? () -> ticks.addAndGet(11) : breaker::cancel;
                                    try (RecordCursor cursor = f.getCursor()) {
                                        cursor.hasNext();
                                        Assert.fail("expected interruption inside the probe loop");
                                    } catch (CairoException ex) {
                                        Assert.assertEquals(isTimedOut ? SqlExecutionCircuitBreaker.STATE_TIMEOUT
                                                : SqlExecutionCircuitBreaker.STATE_CANCELLED, ex.getInterruptionReason());
                                    } finally {
                                        setCurrentMicros(-1);
                                    }
                                    // Native frames absorb short tails; Parquet uses a row group (January has 44,640 rows).
                                    // Duplicate pairs stop at the next pair budget of one page frame.
                                    final int maxFrameRows = storage == 0 ? 2 * frameRows : 44_640;
                                    Assert.assertTrue("bounded probe work: " + hook.calls.get(),
                                            hook.calls.get() >= 32 && hook.calls.get() <= (hasDuplicates ? frameRows : maxFrameRows));
                                    Assert.assertEquals(0, f.factory.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                                    Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                                    hook.onLimit = null;
                                    breaker.setTimeout(Long.MAX_VALUE);
                                    breaker.resetTimer();
                                    f.assertResults(sql);
                                }
                            }
                        }
                    }
                }
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                circuitBreakerConfiguration = null;
                setCurrentMicros(-1);
            }
        });
    }

    private void assertProbeFrameCancellationAcrossStorageAndReuse(boolean isUniqueBuild) throws Exception {
        assertMemoryLeak(() -> {
            frameRows = 4096;
            createTables();
            if (isUniqueBuild) {
                execute("truncate table p");
                execute("INSERT INTO p VALUES (" + key("999999") + ", 'ES', 17)");
            }
            execute("truncate table r");
            execute("insert into r select " + key("999999") + ", timestamp_sequence('2020-01-01', 60000000), 1.0, 2.0 from long_sequence(100000)");
            SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine, 0);
            try {
                for (int storage = 0; storage < 3; storage++) {
                    if (storage == 1) {
                        execute("alter table r convert partition to parquet where reading_ts < '2020-02-01'");
                    } else if (storage == 2) {
                        execute("alter table r convert partition to parquet where reading_ts >= '2020-02-01'");
                    }
                    for (boolean isKeyed : new boolean[]{false, true}) {
                        for (boolean isRejecting : new boolean[]{false, true}) {
                            Hook hook = new Hook();
                            // Count rows for both all-miss duplicate builds and all-match unique builds.
                            String predicate = isRejecting ? "energy_kwh < 0" : "energy_kwh > 0";
                            String sql = (isKeyed ? AGGREGATES : SCALAR_AGGREGATES) + INNER + " where r." + predicate;
                            try (Fixture f = new Fixture(sql, "r", ints(0, 1, 2, 3), "p", ints(0, 1, 2), predicate, hook)) {
                                ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                                breaker.reset();
                                hook.cancel = breaker;
                                try (RecordCursor cursor = f.getCursor()) {
                                    cursor.hasNext();
                                    Assert.fail("expected cancellation during probe");
                                } catch (CairoException ex) {
                                    Assert.assertTrue(ex.isCancellation());
                                }
                                // Native frames absorb short tails; Parquet uses a row group (January has 44,640 rows).
                                final int maxFrameRows = storage == 0 ? 2 * frameRows : 44_640;
                                Assert.assertTrue("bounded frame work: " + hook.calls.get(),
                                        hook.calls.get() >= 32 && hook.calls.get() <= maxFrameRows);
                                Assert.assertEquals(0, f.factory.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                                Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                                hook.cancel = null;
                                breaker.reset();
                                f.assertResults(sql);
                            }
                        }
                    }
                }
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
        });
    }

    private void assertRejectedBuildCancellationAndReuse(int filterMode, boolean isParallel) throws Exception {
        assertMemoryLeak(() -> {
            if (isParallel) {
                useParallelBuild();
            }
            frameRows = 4096;
            createTables();
            execute("drop table p");
            execute("create table p (plant_id " + keyType() + ", country symbol, installed_kwp double, ts timestamp) timestamp(ts) partition by DAY");
            execute("insert into p select " + key("x::int") + ", 'ES', 1.0, timestamp_sequence('2020-01-01', 1000000) from long_sequence(100000)");
            // An INNER join builds the smaller table. Unmatched r rows keep p the build.
            execute("insert into r select null, timestamp_sequence('2021-02-01', 1000000), 1.0, 1.0 from long_sequence(100_000)");
            // Force the JIT factory's interpreted fallback without an extra production hook.
            execute("alter table p add column top_col int");
            SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            AtomicBoolean isTimeout = new AtomicBoolean();
            AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine, 0) {
                @Override
                public int getState() {
                    int state = super.getState();
                    return isTimeout.get() && state == STATE_CANCELLED ? STATE_TIMEOUT : state;
                }

                @Override
                public void statefulThrowExceptionIfTrippedNoThrottle() {
                    // Decide on one read of the state. A reducer's hook may cancel while the owner
                    // polls here; a second read through super would then report a timeout as a
                    // cancellation.
                    final int state = getState();
                    if (state == STATE_TIMEOUT) {
                        throw CairoException.queryTimedOut();
                    }
                    if (state != STATE_OK) {
                        throw CairoException.queryCancelled(-1);
                    }
                }
            };
            // A parallel build filters its frames on the workers, which reducer threads run.
            try (Reducers ignored = isParallel ? new Reducers() : null) {
                for (int storage = 0; storage < 3; storage++) {
                    if (storage == 1) {
                        execute("alter table p convert partition to parquet where ts < '2020-01-02'");
                    } else if (storage == 2) {
                        execute("alter table p convert partition to parquet where ts >= '2020-01-02'");
                    }
                    for (boolean isKeyed : new boolean[]{false, true}) {
                        for (boolean isTimedOut : new boolean[]{false, true}) {
                            Hook hook = new Hook();
                            hook.isBuildFiltered = true;
                            hook.buildFilterMode = filterMode;
                            String sql = (isKeyed ? AGGREGATES : SCALAR_AGGREGATES) + INNER;
                            try (Fixture f = new Fixture(sql, "r", ints(0, 1, 2, 3), "p", ints(0, 1, 2, 3, 4), null, hook)) {
                                ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                                breaker.reset();
                                isTimeout.set(isTimedOut);
                                hook.cancel = breaker;
                                try (RecordCursor cursor = f.getCursor()) {
                                    cursor.hasNext();
                                    Assert.fail("expected interruption inside rejecting build filter");
                                } catch (CairoException ex) {
                                    Assert.assertEquals(isTimedOut ? SqlExecutionCircuitBreaker.STATE_TIMEOUT
                                            : SqlExecutionCircuitBreaker.STATE_CANCELLED, ex.getInterruptionReason());
                                }
                                // Filters observe cancellation at frame boundaries. Native frames absorb short
                                // tails; Parquet uses one row group (the first DAY partition has 86,400 rows).
                                // A parallel build lets every thread that filters a frame finish it. The
                                // bound counts from the moment cancel() returns: the OS may pause the
                                // cancelling thread, and the other threads keep filtering until then.
                                final int maxFrameRows = (storage == 0 ? 2 * frameRows : 86_400) * (isParallel ? WORKERS + 1 : 1);
                                final int callsAfterCancel = hook.calls.get() - hook.callsAtCancel.get();
                                Assert.assertTrue("rejected rows must stop at the next frame boundary: " + hook.calls.get()
                                                + ", after cancel: " + callsAfterCancel,
                                        hook.calls.get() >= 32 && callsAfterCancel <= maxFrameRows);
                                Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                                hook.cancel = null;
                                hook.isBuildAccepted = true;
                                isTimeout.set(false);
                                breaker.reset();
                                f.assertResults(sql);
                                if (isParallel) {
                                    try (RecordCursor cursor = f.getCursor()) {
                                        // The first read builds; an INNER join may return no group.
                                        cursor.hasNext();
                                        Assert.assertTrue(f.factory.getAtom().isBuiltInRounds());
                                        Assert.assertEquals(IntHashJoinBuild.MAX_PARTITIONS, f.factory.getAtom().getBuildPartitionCount());
                                    }
                                }
                            }
                        }
                    }
                }
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    private void assertMixedParquetNativeReuseAndDecoderFailure(boolean isKeyed) throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // Row ids, so that the limit trips where the reducers decode the Parquet probe frames rather
            // than in the payload copy.
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_PAYLOAD_COPY_MAX_SIZE, 0);
            String sql = (isKeyed ? AGGREGATES : SCALAR_AGGREGATES) + OUTER;
            Hook hook = new Hook();
            hook.isProbeInstrumented = true;
            try (Fixture f = new Fixture(sql, "r", ints(0, 1, 2, 3), "p", ints(0, 1, 2), null, hook)) {
                f.assertResults(sql);
                execute("alter table r convert partition to parquet where reading_ts < '2020-02-01'");
                f.assertResults(sql);
                execute("alter table r convert partition to parquet where reading_ts >= '2020-02-01'");
                try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(100_000_000)) {
                    MemoryTracker previous = sqlExecutionContext.getMemoryTracker();
                    sqlExecutionContext.setMemoryTracker(tracker);
                    try {
                        CountDownLatch acquired = new CountDownLatch(1);
                        f.factory.getAtom().getPerWorkerLocks().setTestAcquireLatch(acquired);
                        AtomicLong buildBytes = new AtomicLong(-1);
                        // The first read builds. The limit tightens to what the frozen build charged
                        // when the owner reaches the probe's frames, and the SYMBOL key translation that
                        // follows charges, so the breach is a reducer's.
                        hook.onProbeFrames = () -> {
                            Assert.assertNotNull(f.factory.getAtom().getFrozenBuild());
                            buildBytes.set(tracker.getUsed());
                            tracker.setLimit(tracker.getUsed() + translationBytes());
                        };
                        try (RecordCursor cursor = f.getRawCursor(); Reducers reducers = new Reducers()) {
                            cursor.hasNext();
                            Assert.fail();
                        } catch (CairoException expected) {
                            Assert.assertTrue(expected.isOutOfMemory());
                        } finally {
                            hook.onProbeFrames = null;
                        }
                        Assert.assertTrue("build must be charged before probe", buildBytes.get() > 0);
                        Assert.assertEquals(0, tracker.getUsed());
                        Assert.assertEquals(0, acquired.getCount());
                        Assert.assertEquals(0, f.factory.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                    } finally {
                        sqlExecutionContext.setMemoryTracker(previous);
                    }
                }
                f.assertResults(sql);
                execute("alter table r convert partition to native where reading_ts < '2020-02-01'");
                f.assertResults(sql);
            }
        });
    }

    private void assertScalarMergeFailureAndReuse(boolean isCancellation) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 10);
        assertMemoryLeak(() -> {
            createTables();
            execute("insert into r select " + key("1") + ", timestamp_sequence('2022-01-01', 1000000L), x::double, x::double from long_sequence(1003)");
            Hook hook = new Hook();
            SqlExecutionCircuitBreaker previousBreaker = sqlExecutionContext.getCircuitBreaker();
            AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            String sql = SCALAR_AGGREGATES + OUTER + " where p.installed_kwp is null";
            try (Fixture f = new Fixture(sql, "r", ints(0, 1, 2, 3), "p", ints(0, 1, 2), null, hook);
                 LimitedMemoryTracker tracker = new LimitedMemoryTracker(100_000_000);
                 Reducers reducers = new Reducers()) {
                MemoryTracker previous = sqlExecutionContext.getMemoryTracker();
                sqlExecutionContext.setMemoryTracker(tracker);
                try {
                    f.factory.getAtom().getPerWorkerLocks().setTestAcquireLatch(new CountDownLatch(2));
                    hook.gate = new CountDownLatch(2);
                    hook.isMergeFailing = !isCancellation;
                    hook.mergeCancel = isCancellation ? breaker : null;
                    try (RecordCursor cursor = f.getRawCursor()) {
                        cursor.hasNext();
                        Assert.fail("expected a scalar merge failure");
                    } catch (CairoException expected) {
                        if (isCancellation) {
                            Assert.assertTrue(expected.isInterruption());
                        } else {
                            Assert.assertTrue(expected.getFlyweightMessage().toString().contains("injected merge failure"));
                        }
                    }
                    Assert.assertTrue(hook.mergeCalls.get() > 0);
                    Assert.assertEquals(0, tracker.getUsed());
                    Assert.assertEquals(0, f.factory.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                    hook.gate = null;
                    hook.isMergeFailing = false;
                    hook.mergeCancel = null;
                    breaker.reset();
                    f.assertResults(sql);
                    Assert.assertEquals(0, tracker.getUsed());
                } finally {
                    sqlExecutionContext.setMemoryTracker(previous);
                }
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previousBreaker);
            }
        });
    }

    private void assertConcurrentProbeAndWorkerFailureReuse(boolean isKeyed) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 10);
        assertMemoryLeak(() -> {
            createTables();
            execute("insert into r select " + key("1") + ", timestamp_sequence('2022-01-01', 1000000L), x::double, x::double from long_sequence(1000)");
            Hook hook = new Hook();
            String sql = (isKeyed ? AGGREGATES : SCALAR_AGGREGATES) + OUTER + " where p.installed_kwp is null";
            try (Fixture f = new Fixture(sql, "r", ints(0, 1, 2, 3), "p", ints(0, 1, 2), null, hook);
                 Reducers reducers = new Reducers()) {
                CountDownLatch acquired = new CountDownLatch(2);
                f.factory.getAtom().getPerWorkerLocks().setTestAcquireLatch(acquired);
                hook.gate = new CountDownLatch(2);
                f.assertResults(sql);
                Assert.assertEquals(0, acquired.getCount());
                Assert.assertEquals(WORKERS + 1, hook.initCount.get());
                Assert.assertTrue("probe functions must run concurrently", hook.maxActive.get() >= 2);
                Assert.assertEquals(0, f.factory.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                hook.gate = null;
                hook.isFailing = true;
                acquired = new CountDownLatch(1);
                f.factory.getAtom().getPerWorkerLocks().setTestAcquireLatch(acquired);
                try (RecordCursor cursor = f.getCursor()) {
                    cursor.hasNext();
                    Assert.fail();
                } catch (CairoException expected) {
                    Assert.assertTrue(expected.getFlyweightMessage().toString().contains("injected probe failure"));
                }
                Assert.assertEquals(0, f.factory.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                Assert.assertEquals(0, acquired.getCount());
                hook.isFailing = false;
                f.assertResults(sql);
            }
        });
    }

    private void assertCancellationInsideDuplicateChainAndReuse(boolean isKeyed, int probeRows, int buildDuplicates) throws Exception {
        assertMemoryLeak(() -> {
            // The pair budget is one page frame. Every probe row lands in one frame, while the
            // matched pairs (100,000) exceed the budget, whether in one chain or across chains.
            frameRows = 4096;
            createTables();
            execute("truncate table r");
            execute("truncate table p");
            execute("insert into r select " + key("1") + ", timestamp_sequence('2020-01-01', 1000000), 10, 100 from long_sequence(" + probeRows + ")");
            execute("insert into p select " + key("1") + ", 'ES', null::double from long_sequence(" + buildDuplicates + ")");
            try {
                for (boolean isParquet : new boolean[]{false, true}) {
                    if (isParquet) {
                        execute("alter table r convert partition to parquet where reading_ts >= '2020-01-01'");
                    }
                    for (boolean isRejected : new boolean[]{false, true}) {
                        Hook hook = new Hook();
                        String sql = (isKeyed ? AGGREGATES : SCALAR_AGGREGATES) + OUTER + (isRejected ? " where p.installed_kwp is not null" : " where p.installed_kwp is null");
                        SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
                        AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
                        ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                        try (Fixture f = new Fixture(sql, "r", ints(0, 1, 2, 3), "p", ints(0, 1, 2), null, hook)) {
                            hook.cancel = breaker;
                            try (RecordCursor cursor = f.getCursor()) {
                                cursor.hasNext();
                                Assert.fail();
                            } catch (CairoException expected) {
                                Assert.assertTrue(expected.isInterruption());
                            }
                            // Without an in-frame check, all 100,000 pairs would run before the phase check.
                            Assert.assertTrue("cancellation must stop within one pair budget inside the frame: " + hook.calls.get(),
                                    hook.calls.get() >= 32 && hook.calls.get() <= frameRows);
                            Assert.assertEquals(0, f.factory.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                            hook.cancel = null;
                            breaker.reset();
                            f.assertResults(sql);
                        } finally {
                            ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    private void assertInitializationFailureAndReuse(boolean isKeyed) throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            Hook hook = new Hook();
            hook.isBuildInstrumented = true;
            String sql = (isKeyed ? AGGREGATES : SCALAR_AGGREGATES) + OUTER + " where p.installed_kwp is null";
            try (Fixture f = new Fixture(sql, "r", ints(0, 1, 2, 3), "p", ints(0, 1, 2), null, hook)) {
                hook.isInitFailing = true;
                try (RecordCursor ignored = f.getCursor()) {
                    Assert.fail();
                } catch (SqlException expected) {
                    Assert.assertEquals("injected init failure", expected.getFlyweightMessage().toString());
                }
                Assert.assertTrue(hook.closed.get() > 0);
                // Functions initialize once the build scan is open and before the build reads a
                // frame of it, so the failure also closes the build cursor.
                Assert.assertEquals(1, hook.buildOpens);
                Assert.assertEquals(1, hook.buildCloses);
                Assert.assertEquals(0, hook.buildReads);
                Assert.assertFalse(sqlExecutionContext.getCloneSymbolTables());
                hook.isInitFailing = false;
                f.assertResults(sql);
            }
        });
    }

    private void assertCompileCloseEarlyCloseAndReuse(boolean isKeyed) throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            try (Fixture ignored = new Fixture((isKeyed ? AGGREGATES : SCALAR_AGGREGATES) + OUTER)) {
                // No cursor acquisition.
            }
            Hook hook = new Hook();
            hook.isBuildInstrumented = true;
            String sql = (isKeyed ? AGGREGATES : SCALAR_AGGREGATES) + OUTER;
            try (Fixture f = new Fixture(sql, "r", ints(0, 1, 2, 3), "p", ints(0, 1, 2), null, hook)) {
                try (RecordCursor cursor = f.getCursor()) {
                    // Acquisition opens the build scan, which serves output symbols, and reads no
                    // frame of it: neither size() nor a symbol lookup starts the build.
                    Assert.assertEquals(1, hook.buildOpens);
                    Assert.assertEquals(0, hook.buildCloses);
                    Assert.assertEquals(isKeyed ? -1 : 1, cursor.size());
                    if (isKeyed) {
                        Assert.assertNull(cursor.getSymbolTable(0).valueOf(SymbolTable.VALUE_IS_NULL));
                    }
                    Assert.assertEquals(0, hook.buildReads);
                    Assert.assertNull(f.factory.getAtom().getFrozenBuild());
                }
                Assert.assertEquals(1, hook.buildCloses);
                Assert.assertEquals(0, hook.buildReads);
                f.assertResults(sql);
                Assert.assertEquals(hook.buildOpens, hook.buildCloses);
                try (RecordCursor cursor = f.getCursor()) {
                    Assert.assertTrue(cursor.hasNext());
                    int reads = hook.buildReads;
                    int opens = hook.buildOpens;
                    // Rereading materialized output neither replays nor reacquires the build.
                    cursor.toTop();
                    while (cursor.hasNext()) {
                        if (isKeyed) {
                            cursor.getRecord().getSymA(0);
                        }
                    }
                    Assert.assertEquals(reads, hook.buildReads);
                    Assert.assertEquals(opens, hook.buildOpens);
                    Assert.assertEquals(opens - 1, hook.buildCloses);
                }
                Assert.assertEquals(hook.buildOpens, hook.buildCloses);
                f.assertResults(sql);
            }
        });
    }

    private void createMergeTables() throws Exception {
        createTables();
        execute("truncate table r");
        execute("truncate table p");
        execute("insert into r select " + key("(x % 512)::int") + ", timestamp_sequence('2020-01-01', 1000000L), "
                + "case when x % 7 = 0 then null else x::double end, "
                + "case when x % 3 = 0 then null else (x % 8)::double end from long_sequence(10003)");
        execute("insert into p select " + key("(x % 512)::int") + ", 'ES', 2.0 from long_sequence(1024)");
        frameRows = 1024;
    }

    private static String mergeSql() {
        return "select r.plant_id, sum(r.energy_kwh) energy, avg(r.irradiance_wm2) irradiance, "
                + "sum(p.installed_kwp) capacity, count(*) pairs" + OUTER + " where p.country is not null";
    }

    private static void appendRow(List<String> rows, Record record, RecordMetadata metadata) {
        StringBuilder row = new StringBuilder();
        for (int i = 0; i < metadata.getColumnCount(); i++) {
            if (i > 0) {
                row.append('|');
            }
            switch (ColumnType.tagOf(metadata.getColumnType(i))) {
                case ColumnType.SYMBOL -> row.append(record.getSymA(i));
                case ColumnType.BOOLEAN -> row.append(record.getBool(i));
                case ColumnType.BYTE -> row.append(record.getByte(i));
                case ColumnType.SHORT -> row.append(record.getShort(i));
                case ColumnType.CHAR -> row.append(record.getChar(i));
                case ColumnType.INT -> row.append(record.getInt(i));
                case ColumnType.DATE -> row.append(record.getDate(i));
                case ColumnType.TIMESTAMP -> row.append(record.getTimestamp(i));
                case ColumnType.FLOAT -> row.append(record.getFloat(i));
                case ColumnType.LONG -> row.append(record.getLong(i));
                case ColumnType.DOUBLE -> row.append(record.getDouble(i));
                default -> Assert.fail("unhandled result type: " + metadata.getColumnType(i));
            }
        }
        rows.add(row.toString());
    }

    private void createTables() throws Exception {
        createTables(keyType());
    }

    // Builds every fixture's key on the workers, over as many hash partitions as its rows allow.
    private void useParallelBuild() {
        isParallelBuild = true;
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_PARALLEL_MIN_ROWS, 0);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_ROWS_PER_PARTITION, 1);
    }

    // Runs a test that only a SYMBOL key reaches with that key, whichever one the test drew.
    private void useSymbolKey() {
        isLongKey = false;
        isSymbolKey = true;
    }

    private void createTables(String keyType) throws Exception {
        execute("create table r (plant_id " + keyType + ", reading_ts timestamp, energy_kwh double, irradiance_wm2 double) timestamp(reading_ts) partition by month");
        execute("create table p (plant_id " + keyType + ", country symbol, installed_kwp double)");
        execute("insert into r values (" + key("1") + ", '2020-01-01', 10, 100), (" + key("3") + ", '2020-01-02', 30, 300), "
                + "(" + key("1") + ", '2020-01-03', 20, 200), (" + key("2") + ", '2020-02-01', 40, null), (null, '2021-01-01', 50, 500)");
        execute("insert into p values (" + key("1") + ", 'ES', 5), (" + key("1") + ", 'ES', 7), (" + key("1") + ", 'IT', null), (" + key("2") + ", null, null), (null, 'ES', 11)");
    }

    // INSERT does not convert INT values to SYMBOL implicitly.
    private String key(String expression) {
        return isSymbolKey ? "(" + expression + ")::symbol" : expression;
    }

    private String keyType() {
        return isSymbolKey ? "symbol" : isLongKey ? "long" : "int";
    }

    // The bytes of the shared SYMBOL key cache over createTables()' r, whose 5 rows hold 3 key texts,
    // at least one row per 256 texts: four bytes per text. INT and LONG keys translate nothing.
    private long translationBytes() {
        return isSymbolKey ? 3 * Integer.BYTES : 0;
    }

    private static IntList ints(int... values) {
        IntList list = new IntList();
        for (int value : values) {
            list.add(value);
        }
        return list;
    }

    // Reads the fixture's first row, which builds, checks where the build ran, and then the results.
    private static void assertBuiltInRounds(Fixture f, String sql, boolean isBuiltInRounds) throws Exception {
        try (RecordCursor cursor = f.getCursor()) {
            Assert.assertTrue(sql, cursor.hasNext());
            Assert.assertEquals(sql, isBuiltInRounds, f.factory.getAtom().isBuiltInRounds());
        }
        f.assertResults(sql);
    }

    // True when the failure's stack passes through the given method of a class with this simple name.
    private static boolean isThrownFrom(Throwable th, String className, String methodName) {
        for (StackTraceElement frame : th.getStackTrace()) {
            if (frame.getClassName().endsWith('.' + className) && frame.getMethodName().equals(methodName)) {
                return true;
            }
        }
        return false;
    }


    /**
     * The build scan's filter, as the planner would steal it into the build filter context: an
     * interpreted filter that calls the hook, plus, in mode 2, a compiled filter that must never
     * run, because the build's column tops send every frame to the interpreted one.
     */
    private AsyncFilterContext buildFilterContext(Hook hook) {
        final int slotCount = isParallelBuild ? WORKERS : 0;
        if (hook == null || !hook.isBuildFiltered) {
            return new AsyncFilterContext(configuration, null, null, null, null, null, null, slotCount, 0, 0, 0);
        }
        Function filter = new BooleanFunction() {
            @Override
            public boolean getBool(Record record) {
                hook.run();
                return hook.isBuildAccepted;
            }

            @Override
            public boolean isThreadSafe() {
                return true;
            }
        };
        if (hook.buildFilterMode == 2) {
            CompiledFilter compiledFilter = new CompiledFilter() {
                @Override
                public long call(long dataAddress, long dataSize, long auxAddress, long varsAddress,
                                 long varsSize, long rowsAddress, long rowCount) {
                    throw new AssertionError("expected interpreted column-top filter");
                }
            };
            // The context requires both handles whenever it carries a compiled filter; an empty
            // function list keeps prepareBindVarMemory() a no-op.
            MemoryCARW bindVarMemory = Vm.getCARWInstance(configuration.getSqlJitBindVarsMemoryPageSize(),
                    configuration.getSqlJitBindVarsMemoryMaxPages(), MemoryTag.NATIVE_JIT);
            return new AsyncFilterContext(configuration, compiledFilter, bindVarMemory, new ObjList<>(), filter,
                    null, null, slotCount, 0, 0, 0);
        }
        return new AsyncFilterContext(configuration, null, null, null, filter, null, null, slotCount, 0, 0, 0);
    }

    private RecordCursorFactory childFactory(String sql) throws Exception {
        try (SqlCompiler compiler = engine.getSqlCompiler();
             SqlCodeGenerator generator = new SqlCodeGenerator(configuration,
                     new FunctionParser(configuration, engine.getFunctionFactoryCache()), new PostOrderTreeTraversalAlgo(),
                     new ObjectPool<>(QueryColumn.FACTORY, 16), new ObjectPool<>(ExpressionNode.FACTORY, 16), null, null)) {
            return generator.generate((IQueryModel) compiler.generateExecutionModel(sql, sqlExecutionContext), sqlExecutionContext);
        }
    }

    private static List<String> rows(RecordCursor cursor, RecordMetadata metadata) {
        List<String> rows = new ArrayList<>();
        while (cursor.hasNext()) {
            appendRow(rows, cursor.getRecord(), metadata);
        }
        Collections.sort(rows);
        return rows;
    }

    /**
     * Fails the reduce task if the reducer takes the compiled path.
     */
    private static class PoisonCompiledFilter extends CompiledFilter {
        private int closeCount;

        @Override
        public long call(long dataAddress, long dataSize, long auxAddress, long varsAddress,
                         long varsSize, long rowsAddress, long rowCount) {
            throw CairoException.nonCritical().put("compiled probe filter must not run on this frame");
        }

        @Override
        public void close() {
            closeCount++;
            super.close();
        }
    }

    /**
     * Counts stateful breaker checks and cancels at the given one.
     */
    private static class BuildCheckBreaker extends CountingSqlExecutionCircuitBreaker {
        private final long failAt;
        private long checks;

        BuildCheckBreaker(SqlExecutionCircuitBreaker delegate, long failAt) {
            super(delegate);
            this.failAt = failAt;
        }

        @Override
        public void statefulThrowExceptionIfTripped() {
            super.statefulThrowExceptionIfTripped();
            onCheck();
        }

        @Override
        public void statefulThrowExceptionIfTrippedNoThrottle() {
            super.statefulThrowExceptionIfTrippedNoThrottle();
            onCheck();
        }

        @Override
        public void statefulThrowExceptionIfTrippedTimeThrottled() {
            super.statefulThrowExceptionIfTrippedTimeThrottled();
            onCheck();
        }

        private void onCheck() {
            if (++checks == failAt) {
                throw CairoException.queryCancelled(1);
            }
        }
    }

    // A scan's symbol table that counts the keyOf() calls it serves and delegates everything else.
    private static class CountingSymbolTable implements StaticSymbolTable {
        private final StaticSymbolTable base;
        private final AtomicInteger keyOfCalls;

        private CountingSymbolTable(StaticSymbolTable base, AtomicInteger keyOfCalls) {
            this.base = base;
            this.keyOfCalls = keyOfCalls;
        }

        @Override
        public boolean containsNullValue() {
            return base.containsNullValue();
        }

        @Override
        public int getSymbolCount() {
            return base.getSymbolCount();
        }

        @Override
        public long getSymbolTableGeneration() {
            return base.getSymbolTableGeneration();
        }

        @Override
        public int keyOf(CharSequence value) {
            keyOfCalls.incrementAndGet();
            return base.keyOf(value);
        }

        @Override
        public boolean supportsKeyValueAccess() {
            return base.supportsKeyValueAccess();
        }

        @Override
        public CharSequence valueBOf(int key) {
            return base.valueBOf(key);
        }

        @Override
        public CharSequence valueOf(int key) {
            return base.valueOf(key);
        }

        static SymbolTable of(SymbolTable table, Hook hook, AtomicInteger keyOfCalls) {
            return hook.isSymbolLookupCounted && table instanceof StaticSymbolTable staticTable
                    ? new CountingSymbolTable(staticTable, keyOfCalls)
                    : table;
        }
    }

    /**
     * Counts the build scan's frame cursor opens, closes and frames, and fails the frame walk at
     * {@link Hook#buildFailAt}. The fused build reads its input through page frames only.
     */
    private static class FaultyBuildFactory extends AbstractRecordCursorFactory {
        private final RecordCursorFactory base;
        private final Hook hook;

        FaultyBuildFactory(RecordCursorFactory base, Hook hook) {
            super(base.getMetadata());
            this.base = base;
            this.hook = hook;
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext executionContext) {
            throw new AssertionError("the fused build reads page frames");
        }

        @Override
        public PageFrameCursor getPageFrameCursor(SqlExecutionContext executionContext, int order) throws SqlException {
            PageFrameCursor cursor = base.getPageFrameCursor(executionContext, order);
            hook.buildOpens++;
            hook.buildReads = 0;
            return new PageFrameCursor() {
                @Override
                public void calculateSize(RecordCursor.Counter counter) {
                    cursor.calculateSize(counter);
                }

                @Override
                public void close() {
                    hook.buildCloses++;
                    cursor.close();
                }

                @Override
                public ColumnMapping getColumnMapping() {
                    return cursor.getColumnMapping();
                }

                @Override
                public long getRemainingRowsInInterval() {
                    return cursor.getRemainingRowsInInterval();
                }

                @Override
                public StaticSymbolTable getSymbolTable(int columnIndex) {
                    return cursor.getSymbolTable(columnIndex);
                }

                @Override
                public boolean isExternal() {
                    return cursor.isExternal();
                }

                @Override
                public SymbolTable newSymbolTable(int columnIndex) {
                    return CountingSymbolTable.of(cursor.newSymbolTable(columnIndex), hook, hook.buildKeyOfCalls);
                }

                @Override
                public PageFrame next(long skipTarget) {
                    if (++hook.buildReads == hook.buildFailAt) {
                        throw CairoException.nonCritical().put("injected build source failure");
                    }
                    return cursor.next(skipTarget);
                }

                @Override
                public long size() {
                    return cursor.size();
                }

                @Override
                public boolean supportsSizeCalculation() {
                    return cursor.supportsSizeCalculation();
                }

                @Override
                public void toTop() {
                    Assert.fail("build source must not be replayed");
                }
            };
        }

        @Override
        public boolean recordCursorSupportsRandomAccess() {
            return base.recordCursorSupportsRandomAccess();
        }

        @Override
        public boolean supportsPageFrameCursor() {
            return base.supportsPageFrameCursor();
        }

        @Override
        protected void _close() {
            base.close();
        }
    }

    private static class Hook {
        final AtomicInteger active = new AtomicInteger();
        // The keyOf() calls of the symbol tables that the instrumented scans hand out; see
        // isSymbolLookupCounted.
        final AtomicInteger buildKeyOfCalls = new AtomicInteger();
        final AtomicInteger calls = new AtomicInteger();
        // The calls counted right after cancel() returned, so after the breaker trips.
        final AtomicInteger callsAtCancel = new AtomicInteger();
        final AtomicInteger closed = new AtomicInteger();
        final AtomicInteger maxActive = new AtomicInteger();
        final AtomicInteger initCount = new AtomicInteger();
        final AtomicInteger probeKeyOfCalls = new AtomicInteger();
        // Counts the executions whose owner started to walk the probe scan's page frames; see
        // ObservedProbeFactory.
        final AtomicInteger probeWalks = new AtomicInteger();
        boolean isBuildAccepted;
        int buildFilterMode;
        boolean isBuildFiltered;
        // When set, the instrumented build and probe scans hand out symbol tables that count
        // their keyOf() calls into buildKeyOfCalls and probeKeyOfCalls.
        boolean isSymbolLookupCounted;
        boolean isBuildInstrumented;
        // When set, the fixture wraps the probe scan in an ObservedProbeFactory.
        boolean isProbeInstrumented;
        // When set, the fixture hands the factory this ON condition on the build alone, without
        // worker copies, as the outer join's build ON filter.
        String buildOnFilterSql;
        // Runs on the owner once an execution's build is frozen, before its payload copy and probes.
        volatile Runnable onProbeFrames;
        int buildFailAt;
        int buildOpens;
        int buildCloses;
        int buildReads;
        volatile AtomicBooleanCircuitBreaker cancel;
        volatile Runnable onLimit;
        volatile boolean isFailing;
        volatile boolean isInitFailing;
        volatile CountDownLatch gate;
        final AtomicInteger mergeCalls = new AtomicInteger();
        volatile CountDownLatch mergeGate;
        volatile boolean isMergeFailing;
        volatile LimitedMemoryTracker mergeTracker;
        volatile AtomicBooleanCircuitBreaker mergeCancel;
        volatile long mergeBytes;
        volatile LimitedMemoryTracker reduceTracker;
        volatile int reduceLimitAt;

        void merge() {
            mergeCalls.incrementAndGet();
            CountDownLatch latch = mergeGate;
            if (latch != null && latch.getCount() > 0) {
                latch.countDown();
                try {
                    Assert.assertTrue("concurrent merge gate timed out", latch.await(10, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    throw new AssertionError(e);
                }
            }
            if (isMergeFailing) {
                throw CairoException.nonCritical().put("injected merge failure");
            }
            if (mergeCancel != null) {
                mergeCancel.cancel();
            }
            LimitedMemoryTracker tracker = mergeTracker;
            if (tracker != null) {
                mergeBytes = tracker.getUsed();
                tracker.setLimit(1);
            }
        }

        void run() {
            int count = calls.incrementAndGet();
            int running = active.incrementAndGet();
            maxActive.accumulateAndGet(running, Math::max);
            try {
                CountDownLatch latch = gate;
                if (latch != null && latch.getCount() > 0) {
                    latch.countDown();
                    try {
                        Assert.assertTrue("concurrent probe gate timed out", latch.await(10, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        throw new AssertionError(e);
                    }
                }
                if (isFailing) {
                    throw CairoException.nonCritical().put("injected probe failure");
                }
                if (onLimit != null && count == 32) {
                    onLimit.run();
                }
                if (cancel != null && count == 32) {
                    cancel.cancel();
                    callsAtCancel.set(calls.get());
                }
                if (reduceTracker != null && count == reduceLimitAt) {
                    mergeBytes = reduceTracker.getUsed();
                    reduceTracker.setLimit(mergeBytes);
                }
            } finally {
                active.decrementAndGet();
            }
        }
    }

    /**
     * Tells the hook when the owner starts to walk the probe scan's page frames. The cursor builds
     * on first demand for a result and walks the probe's frames next, before it copies the build's
     * payload or publishes a probe task. The hook therefore runs once the build is frozen and
     * charged to the query, and before the copy or any reducer charges a byte: the point where a
     * test separates a breach in the build from a breach after it.
     */
    private static class ObservedProbeFactory extends AbstractRecordCursorFactory {
        private final RecordCursorFactory base;
        private final Hook hook;

        ObservedProbeFactory(RecordCursorFactory base, Hook hook) {
            super(base.getMetadata());
            this.base = base;
            this.hook = hook;
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext executionContext) {
            throw new AssertionError("the fused probe reads page frames");
        }

        @Override
        public PageFrameCursor getPageFrameCursor(SqlExecutionContext executionContext, int order) throws SqlException {
            PageFrameCursor cursor = base.getPageFrameCursor(executionContext, order);
            return new PageFrameCursor() {
                private boolean isWalked;

                @Override
                public void calculateSize(RecordCursor.Counter counter) {
                    cursor.calculateSize(counter);
                }

                @Override
                public void close() {
                    cursor.close();
                }

                @Override
                public ColumnMapping getColumnMapping() {
                    return cursor.getColumnMapping();
                }

                @Override
                public long getRemainingRowsInInterval() {
                    return cursor.getRemainingRowsInInterval();
                }

                @Override
                public StaticSymbolTable getSymbolTable(int columnIndex) {
                    return cursor.getSymbolTable(columnIndex);
                }

                @Override
                public boolean isExternal() {
                    return cursor.isExternal();
                }

                @Override
                public SymbolTable newSymbolTable(int columnIndex) {
                    return CountingSymbolTable.of(cursor.newSymbolTable(columnIndex), hook, hook.probeKeyOfCalls);
                }

                @Override
                public PageFrame next(long skipTarget) {
                    if (!isWalked) {
                        isWalked = true;
                        hook.probeWalks.incrementAndGet();
                        Runnable onProbeFrames = hook.onProbeFrames;
                        if (onProbeFrames != null) {
                            onProbeFrames.run();
                        }
                    }
                    return cursor.next(skipTarget);
                }

                @Override
                public long size() {
                    return cursor.size();
                }

                @Override
                public boolean supportsSizeCalculation() {
                    return cursor.supportsSizeCalculation();
                }

                @Override
                public void toTop() {
                    cursor.toTop();
                }
            };
        }

        @Override
        public int getScanDirection() {
            return base.getScanDirection();
        }

        @Override
        public boolean recordCursorSupportsRandomAccess() {
            return base.recordCursorSupportsRandomAccess();
        }

        @Override
        public boolean supportsPageFrameCursor() {
            return base.supportsPageFrameCursor();
        }

        @Override
        protected void _close() {
            base.close();
        }
    }

    private static class HookFilter extends BooleanFunction implements UnaryFunction {
        private final Function arg;
        private final Hook hook;

        HookFilter(Function arg, Hook hook) {
            this.arg = arg;
            this.hook = hook;
        }

        @Override
        public void cursorClosed() {
            hook.closed.incrementAndGet();
            arg.cursorClosed();
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public boolean getBool(Record record) {
            hook.run();
            return arg.getBool(record);
        }

        @Override
        public void init(SymbolTableSource source, SqlExecutionContext context) throws SqlException {
            hook.initCount.incrementAndGet();
            if (hook.isInitFailing) {
                throw SqlException.$(0, "injected init failure");
            }
            arg.init(source, context);
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }
    }

    private class Fixture implements Closeable {
        private AsyncHashJoinGroupByRecordCursorFactory factory;
        private RecordCursorFactory queryFactory;

        Fixture(String sql) throws Exception {
            this(sql, "r", ints(0, 1, 2, 3), "p", ints(0, 1, 2), null, null);
        }

        Fixture(String sql, String probeSql, IntList probeColumns, String buildSql,
                IntList buildColumns, String probeFilterSql, Hook hook) throws Exception {
            RecordCursorFactory probeFactory = null;
            RecordCursorFactory buildFactory = null;
            HashJoinGroupByFunctions functions = null;
            AsyncFilterContext filterContext = null;
            AsyncFilterContext buildFilterContext = null;
            Function buildOnFilter = null;
            try {
                probeFactory = childFactory(probeSql);
                buildFactory = childFactory(buildSql);
                if (!buildFactory.supportsPageFrameCursor()) {
                    // The build walks page frames, so the fixture steals the build filter as the planner does.
                    RecordCursorFactory filterFactory = buildFactory;
                    Function filter = filterFactory.getFilter();
                    CompiledFilter compiledFilter = filterFactory.getCompiledFilter();
                    MemoryCARW bindVarMemory = filterFactory.getBindVarMemory();
                    ObjList<Function> bindVarFunctions = filterFactory.getBindVarFunctions();
                    filterFactory.halfClose();
                    buildFactory = filterFactory.getBaseFactory();
                    // Without per-worker copies, only a thread-safe filter lets the build run on the workers.
                    buildFilterContext = new AsyncFilterContext(configuration, compiledFilter, bindVarMemory,
                            bindVarFunctions, filter, null, null, isParallelBuild ? WORKERS : 0, 0, 0, 0);
                } else {
                    buildFilterContext = buildFilterContext(hook);
                }
                if (hook != null && hook.isBuildInstrumented) {
                    buildFactory = new FaultyBuildFactory(buildFactory, hook);
                }
                if (hook != null && hook.isProbeInstrumented) {
                    probeFactory = new ObservedProbeFactory(probeFactory, hook);
                }
                FunctionParser parser = new FunctionParser(configuration, engine.getFunctionFactoryCache()) {
                    @Override
                    public Function parseFunction(ExpressionNode node, RecordMetadata metadata, SqlExecutionContext context) throws SqlException {
                        Function function = super.parseFunction(node, metadata, context);
                        return hook != null && function.getType() == ColumnType.BOOLEAN ? new HookFilter(function, hook) : function;
                    }
                };
                try (SqlCompiler compiler = engine.getSqlCompiler();
                     SqlCodeGenerator generator = new SqlCodeGenerator(configuration, parser, new PostOrderTreeTraversalAlgo(),
                             new ObjectPool<>(QueryColumn.FACTORY, 16), new ObjectPool<>(ExpressionNode.FACTORY, 16), null, null)) {
                    IQueryModel model = (IQueryModel) compiler.generateExecutionModel(sql, sqlExecutionContext);
                    while (model.getSelectModelType() != IQueryModel.SELECT_MODEL_GROUP_BY) {
                        model = model.getNestedModel();
                    }
                    HashJoinGroupByCandidate candidate = SqlCodeGenerator.getHashJoinGroupByCandidate(model,
                            new FunctionParser(configuration, engine.getFunctionFactoryCache()), sqlExecutionContext);
                    Assert.assertNotNull(sql, candidate);
                    // The fixture compiles r as the probe. An INNER join builds the smaller table,
                    // so a test that grows p must keep r at least as large.
                    Assert.assertEquals(sql, "r", String.valueOf(candidate.getProbeModel().getName()));
                    try (HashJoinGroupByMetadata metadata = new HashJoinGroupByMetadata(configuration, new BytecodeAssembler(), candidate,
                            probeFactory.getMetadata(), probeColumns, buildFactory.getMetadata(), buildColumns)) {
                        functions = generator.compileHashJoinGroupByFunctions(model, metadata, WORKERS, sqlExecutionContext);
                        if (hook != null) {
                            // Decorate only the updater's borrowed function list, after eligibility.
                            // The function container retains ownership and normal initialization.
                            for (int slot = -1; slot < WORKERS; slot++) {
                                ObjList<GroupByFunction> decorated = new ObjList<>();
                                ObjList<GroupByFunction> originals = functions.getGroupByFunctions(slot);
                                boolean isWrapped = false;
                                for (int i = 0; i < originals.size(); i++) {
                                    GroupByFunction original = originals.getQuick(i);
                                    if (!isWrapped && original instanceof SumDoubleGroupByFunction sum) {
                                        SumDoubleGroupByFunction wrapper = new SumDoubleGroupByFunction(sum.getArg()) {
                                            @Override
                                            public void merge(MapValue dest, MapValue src) {
                                                hook.merge();
                                                sum.merge(dest, src);
                                            }
                                        };
                                        wrapper.initValueIndex(sum.getValueIndex());
                                        decorated.add(wrapper);
                                        isWrapped = true;
                                    } else {
                                        decorated.add(original);
                                    }
                                }
                                functions.getUpdater(slot).setFunctions(decorated);
                            }
                        }
                        Function probeFilter = null;
                        ObjList<Function> workerFilters = null;
                        if (probeFilterSql != null) {
                            ExpressionNode expression = compiler.testParseExpression(probeFilterSql, QueryModel.FACTORY.newInstance());
                            probeFilter = parser.parseFunction(expression, probeFactory.getMetadata(), sqlExecutionContext);
                            workerFilters = new ObjList<>();
                            for (int i = 0; i < WORKERS; i++) {
                                workerFilters.add(parser.parseFunction(expression, probeFactory.getMetadata(), sqlExecutionContext));
                            }
                        }
                        // The context takes the stub over, so each fixture needs its own.
                        CompiledFilter compiledFilter = probeCompiledFilter;
                        probeCompiledFilter = null;
                        MemoryCARW bindVarMemory = null;
                        ObjList<Function> bindVarFunctions = null;
                        if (compiledFilter != null) {
                            // The context requires both handles whenever it carries a compiled filter;
                            // an empty function list keeps prepareBindVarMemory() a no-op.
                            bindVarMemory = Vm.getCARWInstance(configuration.getSqlJitBindVarsMemoryPageSize(),
                                    configuration.getSqlJitBindVarsMemoryMaxPages(), MemoryTag.NATIVE_JIT);
                            bindVarFunctions = new ObjList<>();
                        }
                        filterContext = new AsyncFilterContext(configuration, compiledFilter, bindVarMemory,
                                bindVarFunctions, probeFilter, null, workerFilters, WORKERS, 0, 0, 0);
                        if (hook != null && hook.buildOnFilterSql != null) {
                            ExpressionNode expression = compiler.testParseExpression(hook.buildOnFilterSql, QueryModel.FACTORY.newInstance());
                            buildOnFilter = parser.parseFunction(expression, buildFactory.getMetadata(), sqlExecutionContext);
                        }
                        RecordCursorFactory probeOwned = probeFactory;
                        RecordCursorFactory buildOwned = buildFactory;
                        AsyncFilterContext buildFiltersOwned = buildFilterContext;
                        HashJoinGroupByFunctions functionsOwned = functions;
                        AsyncFilterContext filtersOwned = filterContext;
                        Function buildOnFilterOwned = buildOnFilter;
                        probeFactory = null;
                        buildFactory = null;
                        buildFilterContext = null;
                        functions = null;
                        filterContext = null;
                        buildOnFilter = null;
                        factory = new AsyncHashJoinGroupByRecordCursorFactory(engine, probeOwned, buildOwned, buildFiltersOwned,
                                buildOnFilterOwned, metadata, functionsOwned, filtersOwned,
                                candidate.getPhysicalJoinType() == IQueryModel.JOIN_LEFT_OUTER, factoryWorkerCount);
                    }
                    queryFactory = new QueryProgress(engine.getQueryRegistry(), sql, factory);
                }
            } finally {
                Misc.free(probeFactory);
                Misc.free(buildFactory);
                Misc.free(functions);
                Misc.free(filterContext);
                Misc.free(buildFilterContext);
                Misc.free(buildOnFilter);
            }
        }

        @Override
        public void close() {
            queryFactory = Misc.free(queryFactory);
            factory = null;
        }

        RecordCursor getCursor() throws SqlException {
            if (frameRows > 0) {
                sqlExecutionContext.changePageFrameSizes(frameRows, frameRows);
            }
            return queryFactory.getCursor(sqlExecutionContext);
        }

        RecordCursor getRawCursor() throws SqlException {
            if (frameRows > 0) {
                sqlExecutionContext.changePageFrameSizes(frameRows, frameRows);
            }
            return factory.getCursor(sqlExecutionContext);
        }

        // The default context would compile the oracle into this operator as well.
        private RecordCursorFactory selectOrdinary(String sql) throws SqlException {
            sqlExecutionContext.setParallelHashJoinGroupByEnabled(false);
            try {
                RecordCursorFactory baseline = select(sql);
                for (RecordCursorFactory current = baseline; current != null; current = current.getBaseFactory()) {
                    if (current instanceof AsyncHashJoinGroupByRecordCursorFactory) {
                        Misc.free(baseline);
                        Assert.fail("the oracle must use the ordinary join: " + sql);
                    }
                }
                return baseline;
            } finally {
                sqlExecutionContext.setParallelHashJoinGroupByEnabled(configuration.isSqlParallelHashJoinGroupByEnabled());
            }
        }

        void projectAndSort(String[] expressions, String[] aliases, int... sortColumns) throws Exception {
            GenericRecordMetadata metadata = new GenericRecordMetadata();
            int reserved = expressions.length + 1;
            PriorityMetadata priority = new PriorityMetadata(reserved, factory.getMetadata());
            ObjList<Function> projection = new ObjList<>();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                FunctionParser parser = new FunctionParser(configuration, engine.getFunctionFactoryCache());
                for (int i = 0; i < expressions.length; i++) {
                    Function function = parser.parseFunction(compiler.testParseExpression(expressions[i], QueryModel.FACTORY.newInstance()),
                            priority, sqlExecutionContext);
                    projection.add(function);
                    TableColumnMetadata column = new TableColumnMetadata(aliases[i], function.getType(), IndexType.NONE, 0,
                            function instanceof SymbolFunction symbol && symbol.isSymbolTableStatic(), null);
                    metadata.add(column);
                    priority.add(column);
                }
            }
            // The QueryProgress already owning the fused factory remains the enclosing registration.
            RecordCursorFactory virtual = new VirtualRecordCursorFactory(metadata, priority, projection, queryFactory, reserved);
            queryFactory = virtual;
            ListColumnFilter order = new ListColumnFilter();
            for (int column : sortColumns) {
                order.add(column);
            }
            queryFactory = new SortedLightRecordCursorFactory(configuration, metadata, virtual,
                    new RecordComparatorCompiler(new BytecodeAssembler()).newInstance(metadata, order), order);
        }

        void assertOrderedResults(String sql, boolean isSharded) throws Exception {
            List<String> expected = new ArrayList<>();
            try (RecordCursorFactory baseline = selectOrdinary(sql); RecordCursor cursor = baseline.getCursor(sqlExecutionContext)) {
                Assert.assertEquals(baseline.getMetadata().getColumnCount(), queryFactory.getMetadata().getColumnCount());
                for (int i = 0; i < baseline.getMetadata().getColumnCount(); i++) {
                    Assert.assertEquals(baseline.getMetadata().getColumnName(i), queryFactory.getMetadata().getColumnName(i));
                    Assert.assertEquals(baseline.getMetadata().getColumnType(i), queryFactory.getMetadata().getColumnType(i));
                }
                while (cursor.hasNext()) {
                    appendRow(expected, cursor.getRecord(), baseline.getMetadata());
                }
            }
            try (RecordCursor cursor = getCursor()) {
                for (int pass = 0; pass < 2; pass++) {
                    List<String> actual = new ArrayList<>();
                    while (cursor.hasNext()) {
                        appendRow(actual, cursor.getRecord(), queryFactory.getMetadata());
                    }
                    Assert.assertEquals(expected, actual);
                    Assert.assertEquals(isSharded, factory.getAtom().isSharded());
                    cursor.toTop();
                }
            }
        }

        // Checks that an execution throws TableReferenceOutOfDateException, on which the holder of the
        // factory compiles the query again, and leaves no slot taken.
        void assertRecompile() throws Exception {
            try (RecordCursor ignore = getCursor()) {
                Assert.fail("expected a request to compile the query again");
            } catch (TableReferenceOutOfDateException expected) {
                Assert.assertEquals(0, factory.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                Assert.assertNull(sqlExecutionContext.getMemoryTracker());
            }
        }

        void assertResults(String sql) throws Exception {
            assertResults(sql, null);
        }

        void assertResults(String sql, Boolean isSharded) throws Exception {
            List<String> expected;
            try (RecordCursorFactory baseline = selectOrdinary(sql); RecordCursor cursor = baseline.getCursor(sqlExecutionContext)) {
                expected = rows(cursor, baseline.getMetadata());
            }
            Assert.assertEquals(RecordCursorFactory.SCAN_DIRECTION_OTHER, factory.getScanDirection());
            try (RecordCursor cursor = getCursor()) {
                Assert.assertEquals(expected, rows(cursor, factory.getMetadata()));
                Assert.assertEquals(expected.size(), cursor.size());
                if (isSharded != null) {
                    Assert.assertEquals(isSharded.booleanValue(), factory.getAtom().isSharded());
                }
                cursor.toTop();
                Assert.assertEquals(expected, rows(cursor, factory.getMetadata()));
                cursor.toTop();
                if (factory.recordCursorSupportsRandomAccess()) {
                    LongList rowIds = new LongList();
                    while (cursor.hasNext()) {
                        rowIds.add(cursor.getRecord().getRowId());
                    }
                    List<String> randomAccess = new ArrayList<>();
                    for (int i = rowIds.size() - 1; i >= 0; i--) {
                        cursor.recordAt(cursor.getRecordB(), rowIds.getQuick(i));
                        appendRow(randomAccess, cursor.getRecordB(), factory.getMetadata());
                    }
                    Collections.sort(randomAccess);
                    Assert.assertEquals(expected, randomAccess);
                }
                cursor.toTop();
                RecordCursor.Counter remaining = new RecordCursor.Counter();
                boolean hasFirstRow = cursor.hasNext();
                cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), remaining);
                Assert.assertEquals(expected.size() - (hasFirstRow ? 1 : 0), remaining.get());
            }
        }
    }

    /**
     * Dedicated queue consumers also exercise no-affinity work stealing into acquired slots.
     */
    private class Reducers implements Closeable {
        private final AtomicReference<Throwable> error = new AtomicReference<>();
        private final AtomicBoolean running = new AtomicBoolean(true);
        private final List<Thread> threads = new ArrayList<>();

        Reducers() {
            for (int i = 0; i < WORKERS; i++) {
                Thread thread = new Thread(() -> {
                    try (UnorderedPageFrameReduceJob job = new UnorderedPageFrameReduceJob(engine, engine.getMessageBus())) {
                        GroupByMergeShardJob mergeJob = new GroupByMergeShardJob(engine.getMessageBus());
                        while (running.get()) {
                            boolean isUseful = job.run(Job.RUNNING_STATUS);
                            isUseful |= mergeJob.run(Job.RUNNING_STATUS);
                            if (!isUseful) {
                                Thread.onSpinWait();
                            }
                        }
                    } catch (Throwable th) {
                        error.compareAndSet(null, th);
                    }
                });
                threads.add(thread);
                thread.start();
            }
        }

        @Override
        public void close() {
            running.set(false);
            for (Thread thread : threads) {
                try {
                    thread.join(10000);
                } catch (InterruptedException e) {
                    throw new AssertionError(e);
                }
                Assert.assertFalse("reducer did not drain", thread.isAlive());
            }
            if (error.get() != null) {
                throw new AssertionError(error.get());
            }
        }
    }
}
