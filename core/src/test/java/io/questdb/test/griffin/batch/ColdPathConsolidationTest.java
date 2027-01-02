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
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.FunctionExtension;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.expr.HostFunctionFactory;
import io.questdb.griffin.batch.kernel.NativeColumns;
import io.questdb.griffin.engine.functions.RecordFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongFunction;
import java.util.function.LongUnaryOperator;

/**
 * Targeted coverage for Java cold-path consolidation helpers: {@link NativeColumns},
 * {@code DriverBatches} widest-dictionary collection, unified {@code JoinKeyColumns},
 * {@code SegmentSymbols}, and {@code ResultInput} ({@code HashGroupsInput}, {@code RoundsInput},
 * {@code WindowInput}) across empty, single-part, multi-part, {@code toTop()}, early-close,
 * {@code waitsAtOpen()} suspend/abandon/fail, driver-count transitions, OOM recovery, and
 * 1T vs parallel execution paths.
 */
public class ColdPathConsolidationTest extends AbstractCairoTest {

    @Test
    public void testDriverBatchesLifecycleAcrossDriverCountChangesAndOom() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 64);
        assertOnWorkers(4, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                engine.execute("""
                        CREATE TABLE life_t (
                            ts TIMESTAMP,
                            k SYMBOL CAPACITY 1024,
                            v LONG,
                            txt VARCHAR
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """, context);
                engine.execute("""
                        INSERT INTO life_t
                        SELECT
                            timestamp_sequence('2024-01-01', 1_000_000),
                            'k' || (x % 32),
                            x,
                            'val_' || x
                        FROM long_sequence(2_000)
                        """, context);

                final String[] queries = {
                        // StoredWindow
                        "SELECT ts, k, sum(v) OVER (PARTITION BY k ORDER BY v DESC) FROM life_t ORDER BY ts, k",
                        // SortedRows
                        "SELECT ts, k, v, txt FROM life_t ORDER BY txt DESC, v",
                        // TimeRows (ASOF JOIN over UNION ALL subquery forces Ordered Build while preserving ASC ts)
                        """
                        SELECT l.ts, l.k, r.txt
                        FROM life_t l
                        ASOF JOIN (
                            SELECT ts, k, txt FROM (
                                SELECT ts, k, txt FROM life_t WHERE v > 0
                                UNION ALL
                                SELECT ts, k, txt FROM life_t WHERE v < 0
                            ) TIMESTAMP(ts)
                        ) r
                        ON (l.k = r.k)
                        ORDER BY l.ts
                        """,
                        // SpliceInput (SPLICE JOIN over computed subqueries forces Splice Build)
                        """
                        SELECT l.ts, l.k, r.txt
                        FROM (SELECT ts, k, v + 1 v FROM life_t) l
                        SPLICE JOIN (SELECT ts, k, txt || '_r' txt FROM life_t) r
                        ON (l.k = r.k)
                        """,
                };

                final String[] expectedOps = {"Window", "Sort", "Ordered Build", "Splice Build"};
                for (int i = 0; i < queries.length; i++) {
                    assertParallelPlan(compiler, context, queries[i], expectedOps[i], 4);
                }

                final ObjList<RecordCursorFactory> factories = new ObjList<>(queries.length);
                final QueryEngine previousEngine = context.getQueryEngine();
                try {
                    context.setQueryEngine(QueryEngine.BATCH);
                    for (String sql : queries) {
                        factories.add(compiler.compile(sql, context).getRecordCursorFactory());
                    }

                    // Phase 1: 4 active drivers over 2,000 rows.
                    final List<LifeRow> phase1Rows = buildLifeRows(
                            MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z"),
                            1_000_000L,
                            false,
                            2_000,
                            x -> "k" + (x % 32),
                            x -> x,
                            x -> "val_" + x
                    );
                    final String[] phase1Expected = expectedLifeQueries(phase1Rows);
                    for (int i = 0; i < queries.length; i++) {
                        assertFactoryReturns(context, factories.getQuick(i), queries[i], phase1Expected[i], "4-driver initial");
                    }

                    // Phase 2: TRUNCATE + 1 row -> shrinks to 1 active driver on the same factories.
                    engine.execute("TRUNCATE TABLE life_t", context);
                    engine.execute("INSERT INTO life_t VALUES ('2024-01-02T00:00:00.000000Z', 'solo', 7, 'single_row')", context);
                    final List<LifeRow> phase2Rows = List.of(
                            new LifeRow(MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z"), "solo", 7L, "single_row")
                    );
                    final String[] phase2Expected = expectedLifeQueries(phase2Rows);
                    for (int i = 0; i < queries.length; i++) {
                        assertFactoryReturns(context, factories.getQuick(i), queries[i], phase2Expected[i], "1-driver shrunk");
                    }

                    // Phase 3: Re-grow to 2,000 rows, force OOM on each factory (0 leaked bytes),
                    // then immediately recover on 4 active drivers with exact results.
                    engine.execute("TRUNCATE TABLE life_t", context);
                    engine.execute("""
                            INSERT INTO life_t
                            SELECT
                                timestamp_sequence('2024-01-03', 1_000_000),
                                'regrown_' || ((x / 64) * 4 + (x % 4)),
                                x + 100,
                                'regrown_val_' || x
                            FROM long_sequence(2_000)
                            """, context);
                    final List<LifeRow> phase3Rows = buildLifeRows(
                            MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z"),
                            1_000_000L,
                            false,
                            2_000,
                            x -> "regrown_" + ((x / 64) * 4 + (x % 4)),
                            x -> x + 100L,
                            x -> "regrown_val_" + x
                    );
                    final String[] phase3Expected = expectedLifeQueries(phase3Rows);
                    for (int i = 0; i < queries.length; i++) {
                        assertOomThenRecover(engine, context, factories.getQuick(i), queries[i], phase3Expected[i], 4 * 1024);
                    }
                } finally {
                    Misc.freeObjList(factories);
                    context.setQueryEngine(previousEngine);
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
            }
        });
    }

    @Test
    public void testDriverBatchesWidestDictionaryAndAllNullSymbols() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 64);
        assertOnWorkers(4, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                engine.execute("""
                        CREATE TABLE sym_a (
                            ts TIMESTAMP,
                            k SYMBOL,
                            null_sym SYMBOL,
                            v LONG
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """, context);
                engine.execute("""
                        CREATE TABLE sym_b (
                            ts TIMESTAMP,
                            k SYMBOL,
                            null_sym SYMBOL,
                            w LONG
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """, context);
                // Asymmetric growing symbol distribution across row ranges so later morsels
                // on non-0 drivers see strictly wider dictionaries than driver 0.
                engine.execute("""
                        INSERT INTO sym_a
                        SELECT
                            timestamp_sequence('2024-01-01', 1_000_000),
                            'k_' || ((x / 64) * 6 + (x % 6)),
                            NULL::SYMBOL,
                            x
                        FROM long_sequence(2_000)
                        """, context);
                engine.execute("""
                        INSERT INTO sym_b
                        SELECT
                            timestamp_sequence('2024-01-01', 1_000_000),
                            'k_' || ((x / 64) * 6 + (x % 6)),
                            NULL::SYMBOL,
                            x * 10
                        FROM long_sequence(2_000)
                        """, context);

                final String timeRowsSql = """
                        SELECT a.ts, a.k, a.null_sym, b.bdyn, b.null_sym bnull, b.w
                        FROM sym_a a
                        ASOF JOIN (
                            SELECT ts, k, (k::VARCHAR || '_dyn_' || (w % 16))::SYMBOL bdyn, null_sym, w
                            FROM (
                                SELECT ts, k, null_sym, w FROM sym_b WHERE w > 0
                                UNION ALL
                                SELECT ts, k, null_sym, w FROM sym_b WHERE w < 0
                            ) TIMESTAMP(ts)
                        ) b
                        ON (a.k = b.k)
                        ORDER BY a.ts
                        """;
                final String storedWindowSql = """
                        SELECT ts, dk, null_sym, sum(v) OVER (PARTITION BY dk ORDER BY v DESC)
                        FROM (SELECT ts, (k::VARCHAR || '_w')::SYMBOL dk, null_sym, v FROM sym_a)
                        ORDER BY ts
                        """;
                final String spliceSql = """
                        SELECT a.ts, a.dk, a.null_sym, b.dk bdk, b.w
                        FROM (SELECT ts, (k::VARCHAR || '_sp')::SYMBOL dk, null_sym, v FROM sym_a) a
                        SPLICE JOIN (SELECT ts, (k::VARCHAR || '_sp')::SYMBOL dk, null_sym, w FROM sym_b) b
                        ON (a.dk = b.dk)
                        """;
                final String sortedRowsSql = """
                        SELECT dk, null_sym, v
                        FROM (SELECT (k::VARCHAR || '_s')::SYMBOL dk, null_sym, v FROM sym_a)
                        ORDER BY dk, null_sym, v
                        """;

                assertParallelPlan(compiler, context, timeRowsSql, "Ordered Build", 4);
                assertParallelPlan(compiler, context, storedWindowSql, "Window", 4);
                assertParallelPlan(compiler, context, spliceSql, "Splice Build", 4);
                assertParallelPlan(compiler, context, sortedRowsSql, "Sort", 4);

                final List<SymRow> symRows = new ArrayList<>(2_500);
                final long symBase1 = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
                for (long x = 1; x <= 2_000; x++) {
                    symRows.add(new SymRow(
                            symBase1 + (x - 1) * 1_000_000L,
                            "k_" + ((x / 64) * 6 + (x % 6)),
                            x,
                            x * 10L
                    ));
                }

                final String[] queries = {timeRowsSql, storedWindowSql, spliceSql, sortedRowsSql};
                final String[] initialExpected = expectedSymQueries(symRows);
                for (int i = 0; i < queries.length; i++) {
                    final String sql = queries[i];
                    final String result = assertBatchReturnsWithReexec(compiler, context, sql, initialExpected[i]);
                    if (sql == timeRowsSql) {
                        TestUtils.assertContains("ASOF JOIN must produce non-NULL matched dynamic symbols", result, "_dyn_");
                    }
                }

                // Insert brand-new symbols in a later partition and verify re-execution sees wider dictionaries cleanly.
                engine.execute("""
                        INSERT INTO sym_a
                        SELECT
                            timestamp_sequence('2024-01-03', 1_000_000),
                            'k_new_' || ((x / 64) * 5 + (x % 5)),
                            NULL::SYMBOL,
                            3_000 + x
                        FROM long_sequence(500)
                        """, context);
                engine.execute("""
                        INSERT INTO sym_b
                        SELECT
                            timestamp_sequence('2024-01-03', 1_000_000),
                            'k_new_' || ((x / 64) * 5 + (x % 5)),
                            NULL::SYMBOL,
                            (3_000 + x) * 10
                        FROM long_sequence(500)
                        """, context);

                final long symBase2 = MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z");
                for (long x = 1; x <= 500; x++) {
                    symRows.add(new SymRow(
                            symBase2 + (x - 1) * 1_000_000L,
                            "k_new_" + ((x / 64) * 5 + (x % 5)),
                            3_000L + x,
                            (3_000L + x) * 10L
                    ));
                }
                final String[] grownExpected = expectedSymQueries(symRows);
                for (int i = 0; i < queries.length; i++) {
                    final String sql = queries[i];
                    final String result = assertBatchReturnsWithReexec(compiler, context, sql, grownExpected[i]);
                    if (sql == timeRowsSql) {
                        TestUtils.assertContains("Re-executed ASOF JOIN must match newly inserted symbols", result, "k_new_");
                    }
                    if (sql == spliceSql) {
                        TestUtils.assertContains("Re-executed SPLICE JOIN must include newly inserted symbols", result, "k_new_");
                    }
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
            }
        });
    }

    @Test
    public void testJoinKeyColumnsUnifiedTimeAndHashWithKeyCheck() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 64);
        assertOnWorkers(4, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                engine.execute("""
                        CREATE TABLE m_us (
                            ts TIMESTAMP,
                            k1 SYMBOL,
                            k2 SYMBOL,
                            sv VARCHAR,
                            v INT
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """, context);
                engine.execute("""
                        CREATE TABLE s_ns (
                            ts TIMESTAMP_NS,
                            k SYMBOL,
                            ss STRING,
                            w INT
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """, context);
                engine.execute("""
                        INSERT INTO m_us
                        SELECT
                            timestamp_sequence('2024-01-01', 1_000_000),
                            's' || (x % 8),
                            CASE WHEN x % 3 = 0 THEN 's' || (x % 8) ELSE 's' || ((x + 1) % 8) END,
                            's' || (x % 8),
                            x::INT
                        FROM long_sequence(1_500)
                        """, context);
                engine.execute("""
                        INSERT INTO s_ns
                        SELECT
                            timestamp_sequence_ns('2024-01-01', 1_000_000_000),
                            's' || (x % 8),
                            's' || (x % 8),
                            (x * 2)::INT
                        FROM long_sequence(1_500)
                        """, context);

                final String spliceSubquerySql = """
                        SELECT a.ts, a.k1, b.k, a.v, b.w
                        FROM (SELECT ts, k1, v + 1 v FROM m_us WHERE v <= 1_200) a
                        SPLICE JOIN (SELECT ts, k, w + 1 w FROM s_ns WHERE w <= 2_400) b
                        ON (a.k1 = b.k)
                        """;
                final String markoutSql = """
                        SELECT /*+ markout_horizon(m o) */ m.v, o.x, m.ts + o.x ht
                        FROM m_us m
                        CROSS JOIN (SELECT (x * 100_000L) x FROM long_sequence(2)) o
                        ORDER BY m.ts + o.x
                        """;
                final String unionMergeSql = """
                        SELECT ts, k1, v FROM m_us WHERE v <= 600
                        UNION ALL
                        SELECT ts, k1, v FROM m_us WHERE v > 900
                        ORDER BY ts, v
                        """;

                assertParallelPlan(compiler, context, spliceSubquerySql, "Splice Build", 4);
                TestUtils.assertContains(explainBatch(compiler, context, markoutSql), "Markout Horizon Join");

                final String[] queries = {
                        // Hash joins with cross-type keys (SYMBOL vs VARCHAR/STRING, TIMESTAMP_MICRO vs TIMESTAMP_NS)
                        "SELECT count(), sum(m.v), sum(s.w) FROM m_us m JOIN s_ns s ON m.sv = s.k AND m.ts = s.ts",
                        "SELECT count(), sum(m.v), sum(s.w) FROM m_us m JOIN s_ns s ON m.sv = s.ss AND m.k1 = s.k",
                        // ASOF JOIN with duplicate-slave-column keyCheck over table and collected subquery right sides
                        "SELECT m.ts, m.k1, m.k2, s.k, s.w FROM m_us m ASOF JOIN s_ns s ON (m.k1 = s.k AND m.k2 = s.k)",
                        "SELECT m.ts, m.k1, m.k2, s.k, s.w FROM m_us m ASOF JOIN (SELECT ts, k, w + 1 w FROM s_ns) s ON (m.k1 = s.k AND m.k2 = s.k)",
                        // LT JOIN with duplicate-slave-column keyCheck over table and collected subquery right sides
                        "SELECT m.ts, m.k1, m.k2, s.k, s.w FROM m_us m LT JOIN s_ns s ON (m.k1 = s.k AND m.k2 = s.k)",
                        "SELECT m.ts, m.k1, m.k2, s.k, s.w FROM m_us m LT JOIN (SELECT ts, k, w + 1 w FROM s_ns) s ON (m.k1 = s.k AND m.k2 = s.k)",
                        // ASOF JOIN with cross-type key (VARCHAR vs SYMBOL)
                        "SELECT m.ts, m.sv, s.k, s.w FROM m_us m ASOF JOIN s_ns s ON (m.sv = s.k)",
                        // HORIZON JOIN with duplicate-slave-column keyCheck
                        """
                        SELECT h.offset, count(), sum(s.w)
                        FROM m_us m
                        HORIZON JOIN s_ns s ON (m.k1 = s.k AND m.k2 = s.k)
                        RANGE FROM 0s TO 2s STEP 1s AS h
                        ORDER BY h.offset
                        """,
                        // MARKOUT JOIN (exercises PhysicalMarkoutJoin + JoinKeyColumns.NONE)
                        markoutSql,
                        // SPLICE JOIN with parallel SpliceBuild sides (JoinKeyColumns.getLeftColumn)
                        spliceSubquerySql,
                        // Parallel UNION ALL merge (BatchSetPlanner + JoinKeyColumns.NONE)
                        unionMergeSql,
                        // WINDOW JOIN with keyed cross-type column (VARCHAR vs SYMBOL)
                        """
                        SELECT m.ts, m.sv, sum(s.w)
                        FROM m_us m
                        WINDOW JOIN s_ns s ON (m.sv = s.k)
                        RANGE BETWEEN 2 SECONDS PRECEDING AND 2 SECONDS FOLLOWING
                        ORDER BY m.ts
                        """,
                };

                final String[] expectedJoinResults = expectedJoinKeyColumnsQueries(
                        MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z"),
                        1_500
                );
                for (int i = 0; i < queries.length; i++) {
                    assertBatchReturnsWithReexec(compiler, context, queries[i], expectedJoinResults[i]);
                }

                // SPLICE JOIN with a KeptRecords-backed RECORD column through BOTH parallel SpliceBuild
                // and 1-thread fallback (exercises 4-arg NativeSweep.openSymbols).
                final ObjList<FunctionFactoryDescriptor> recDesc = new ObjList<>();
                recDesc.add(new FunctionFactoryDescriptor(new HostFunctionFactory() {
                    @Override
                    public boolean canReadAhead() {
                        return true;
                    }

                    @Override
                    public Constness getConstness() {
                        return Constness.ARGUMENTS;
                    }

                    @Override
                    public int getResultType(IntList argTypes) {
                        return ColumnType.RECORD;
                    }

                    @Override
                    public String getSignature() {
                        return "cold_rec(I)";
                    }

                    @Override
                    public Function newInstance(
                            int position,
                            ObjList<Function> args,
                            IntList argPositions,
                            CairoConfiguration configuration,
                            SqlExecutionContext executionContext
                    ) {
                        final GenericRecordMetadata fields = new GenericRecordMetadata();
                        fields.add(new TableColumnMetadata("v", ColumnType.INT));
                        return new TestRecordFunction(args.getQuick(0), fields);
                    }
                }));
                engine.getFunctionFactoryCache().getFactories().put("cold_rec", recDesc);
                try {
                    final String recSpliceSql = """
                            SELECT l.v, l.rec lrec, r.w, r.rec rrec
                            FROM (SELECT ts, k1, v, cold_rec(v) rec FROM m_us WHERE v <= 600) l
                            SPLICE JOIN (SELECT ts, k, w, cold_rec(w) rec FROM s_ns WHERE w <= 1_200) r
                            ON (l.k1 = r.k)
                            """;
                    assertParallelPlan(compiler, context, recSpliceSql, "Splice Build", 4);
                    final String expectedRec = expectedRecSplice(600);
                    assertBatchReturnsWithReexec(compiler, context, recSpliceSql, expectedRec);
                    // Also verify streaming fallback on 0-worker context using the same compiled factory.
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (
                            RecordCursorFactory factory = compiler.compile(recSpliceSql, context).getRecordCursorFactory();
                            SqlExecutionContextImpl singleCtx = new SqlExecutionContextImpl(engine, 0).with(context.getSecurityContext())
                    ) {
                        singleCtx.setQueryEngine(QueryEngine.BATCH);
                        TestUtils.assertEquals("streaming fallback RECORD splice", expectedRec, drainFactory(factory, singleCtx));
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                } finally {
                    engine.getFunctionFactoryCache().getFactories().remove("cold_rec");
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
            }
        });
    }

    @Test
    public void testNativeColumnsLayoutAndWriters() throws Exception {
        assertMemoryLeak(() -> {
            Assert.assertEquals(8, NativeColumns.COLUMN_SIZE);
            Assert.assertEquals(0, NativeColumns.COLUMN_INDEX_OFFSET);
            Assert.assertEquals(4, NativeColumns.COLUMN_TYPE_OFFSET);
            Assert.assertEquals(16, NativeColumns.KEY_SIZE);
            Assert.assertEquals(0, NativeColumns.KEY_TYPE_OFFSET);
            Assert.assertEquals(4, NativeColumns.KEY_BUILD_OFFSET);
            Assert.assertEquals(4, NativeColumns.KEY_RIGHT_OFFSET);
            Assert.assertEquals(8, NativeColumns.KEY_PROBE_OFFSET);
            Assert.assertEquals(8, NativeColumns.KEY_LEFT_OFFSET);
            Assert.assertEquals(12, NativeColumns.KEY_IS_NULL_EQUAL_OFFSET);

            Assert.assertEquals(0L, NativeColumns.columnsSize(0));
            Assert.assertEquals(24L, NativeColumns.columnsSize(3));
            Assert.assertEquals(0L, NativeColumns.keysSize(0));
            Assert.assertEquals(32L, NativeColumns.keysSize(2));
            // 64-bit sizing must not overflow 32-bit int arithmetic.
            Assert.assertEquals(1L << 32, NativeColumns.columnsSize(1 << 29));
            Assert.assertEquals(1L << 32, NativeColumns.keysSize(1 << 28));

            // Value-type mappings: ARRAY_STRING -> STRING, RECORD/REGCLASS/REGPROCEDURE -> INT, others unchanged.
            Assert.assertEquals(ColumnType.STRING, NativeColumns.valueType(ColumnType.ARRAY_STRING));
            Assert.assertEquals(ColumnType.INT, NativeColumns.valueType(ColumnType.RECORD));
            Assert.assertEquals(ColumnType.INT, NativeColumns.valueType(ColumnType.REGCLASS));
            Assert.assertEquals(ColumnType.INT, NativeColumns.valueType(ColumnType.REGPROCEDURE));
            Assert.assertEquals(ColumnType.NULL, NativeColumns.valueType(ColumnType.NULL));
            Assert.assertEquals(ColumnType.VARCHAR_SLICE, NativeColumns.valueType(ColumnType.VARCHAR_SLICE));
            final int geo25 = ColumnType.getGeoHashTypeWithBits(25);
            Assert.assertEquals(geo25, NativeColumns.valueType(geo25));
            Assert.assertEquals(ColumnType.TIMESTAMP_MICRO, NativeColumns.valueType(ColumnType.TIMESTAMP_MICRO));
            Assert.assertEquals(ColumnType.TIMESTAMP_NANO, NativeColumns.valueType(ColumnType.TIMESTAMP_NANO));
            Assert.assertEquals(ColumnType.UUID, NativeColumns.valueType(ColumnType.UUID));
            Assert.assertEquals(ColumnType.IPv4, NativeColumns.valueType(ColumnType.IPv4));
            Assert.assertEquals(ColumnType.LONG256, NativeColumns.valueType(ColumnType.LONG256));
            Assert.assertEquals(ColumnType.SYMBOL, NativeColumns.valueType(ColumnType.SYMBOL));
            Assert.assertEquals(ColumnType.VARCHAR, NativeColumns.valueType(ColumnType.VARCHAR));
            final int decType = ColumnType.getDecimalType(18, 4);
            Assert.assertEquals(decType, NativeColumns.valueType(decType));
            final int arrType = ColumnType.encodeArrayType(ColumnType.DOUBLE, 2);
            Assert.assertEquals(arrType, NativeColumns.valueType(arrType));

            final GenericRecordMetadata meta = new GenericRecordMetadata();
            meta.add(new TableColumnMetadata("a", ColumnType.ARRAY_STRING));
            meta.add(new TableColumnMetadata("r", ColumnType.RECORD));
            meta.add(new TableColumnMetadata("s", ColumnType.SYMBOL, IndexType.NONE, 0, true, null));
            meta.add(new TableColumnMetadata("t", ColumnType.TIMESTAMP_NANO));
            final IntList picked = new IntList();
            picked.add(3);
            picked.add(0);
            picked.add(1);
            picked.add(2);

            final long colBytes = NativeColumns.columnsSize(picked.size());
            final long keyBytes = NativeColumns.keysSize(2);
            final long buf = Unsafe.calloc(colBytes + keyBytes, MemoryTag.NATIVE_DEFAULT);
            try {
                NativeColumns.putValueColumns(buf, meta, picked);
                Assert.assertEquals(3, Unsafe.getInt(buf + NativeColumns.COLUMN_INDEX_OFFSET));
                Assert.assertEquals(ColumnType.TIMESTAMP_NANO, Unsafe.getInt(buf + NativeColumns.COLUMN_TYPE_OFFSET));
                Assert.assertEquals(0, Unsafe.getInt(buf + NativeColumns.COLUMN_SIZE + NativeColumns.COLUMN_INDEX_OFFSET));
                Assert.assertEquals(ColumnType.STRING, Unsafe.getInt(buf + NativeColumns.COLUMN_SIZE + NativeColumns.COLUMN_TYPE_OFFSET));
                Assert.assertEquals(1, Unsafe.getInt(buf + 2L * NativeColumns.COLUMN_SIZE + NativeColumns.COLUMN_INDEX_OFFSET));
                Assert.assertEquals(ColumnType.INT, Unsafe.getInt(buf + 2L * NativeColumns.COLUMN_SIZE + NativeColumns.COLUMN_TYPE_OFFSET));
                Assert.assertEquals(2, Unsafe.getInt(buf + 3L * NativeColumns.COLUMN_SIZE + NativeColumns.COLUMN_INDEX_OFFSET));
                Assert.assertEquals(ColumnType.SYMBOL, Unsafe.getInt(buf + 3L * NativeColumns.COLUMN_SIZE + NativeColumns.COLUMN_TYPE_OFFSET));

                // Direct putValueColumn applies valueType mapping cleanly.
                NativeColumns.putValueColumn(buf, meta, 1);
                Assert.assertEquals(1, Unsafe.getInt(buf + NativeColumns.COLUMN_INDEX_OFFSET));
                Assert.assertEquals(ColumnType.INT, Unsafe.getInt(buf + NativeColumns.COLUMN_TYPE_OFFSET));

                // Raw putColumn preserves exact type passed.
                NativeColumns.putColumn(buf, 7, ColumnType.RECORD);
                Assert.assertEquals(7, Unsafe.getInt(buf + NativeColumns.COLUMN_INDEX_OFFSET));
                Assert.assertEquals(ColumnType.RECORD, Unsafe.getInt(buf + NativeColumns.COLUMN_TYPE_OFFSET));

                final long keysAddr = buf + colBytes;
                NativeColumns.putKey(keysAddr, ColumnType.VARCHAR, 2, 5, true);
                NativeColumns.putKey(keysAddr + NativeColumns.KEY_SIZE, ColumnType.LONG, 9, 1, false);

                Assert.assertEquals(ColumnType.VARCHAR, Unsafe.getInt(keysAddr + NativeColumns.KEY_TYPE_OFFSET));
                Assert.assertEquals(2, Unsafe.getInt(keysAddr + NativeColumns.KEY_BUILD_OFFSET));
                Assert.assertEquals(5, Unsafe.getInt(keysAddr + NativeColumns.KEY_PROBE_OFFSET));
                Assert.assertEquals(1, Unsafe.getInt(keysAddr + NativeColumns.KEY_IS_NULL_EQUAL_OFFSET));

                final long key1 = keysAddr + NativeColumns.KEY_SIZE;
                Assert.assertEquals(ColumnType.LONG, Unsafe.getInt(key1 + NativeColumns.KEY_TYPE_OFFSET));
                Assert.assertEquals(9, Unsafe.getInt(key1 + NativeColumns.KEY_RIGHT_OFFSET));
                Assert.assertEquals(1, Unsafe.getInt(key1 + NativeColumns.KEY_LEFT_OFFSET));
                Assert.assertEquals(0, Unsafe.getInt(key1 + NativeColumns.KEY_IS_NULL_EQUAL_OFFSET));
            } finally {
                Unsafe.free(buf, colBytes + keyBytes, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testResultInputEmptySinglePartMultiPartAndToTop() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 64);
        assertOnWorkers(4, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                engine.execute("""
                        CREATE TABLE r_empty (
                            ts TIMESTAMP,
                            k SYMBOL,
                            v LONG
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """, context);
                engine.execute("""
                        CREATE TABLE r_one (
                            ts TIMESTAMP,
                            k SYMBOL,
                            v LONG
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """, context);
                engine.execute("INSERT INTO r_one VALUES ('2024-01-01T00:00:00.000000Z', 'only', 42)", context);

                engine.execute("""
                        CREATE TABLE r_many (
                            ts TIMESTAMP,
                            k SYMBOL,
                            v LONG
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """, context);
                engine.execute("""
                        INSERT INTO r_many
                        SELECT
                            ('2024-01-01'::TIMESTAMP + x * 60_000_000L)::TIMESTAMP,
                            'g' || (x % 64),
                            x
                        FROM long_sequence(4_096)
                        """, context);

                final long rBaseUs = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
                final List<LifeRow> emptyRows = List.of();
                final List<LifeRow> oneRows = List.of(new LifeRow(rBaseUs, "only", 42L, ""));
                final List<LifeRow> manyRows = buildLifeRows(
                        rBaseUs,
                        60_000_000L,
                        true,
                        4_096,
                        x -> "g" + (x % 64),
                        x -> x,
                        x -> ""
                );
                final Map<String, String[]> expectedByTable = new HashMap<>();
                expectedByTable.put("r_empty", expectedResultInputQueries(emptyRows));
                expectedByTable.put("r_one", expectedResultInputQueries(oneRows));
                expectedByTable.put("r_many", expectedResultInputQueries(manyRows));

                for (String table : new String[]{"r_empty", "r_one", "r_many"}) {
                    final String[] expected = expectedByTable.get(table);
                    for (String hint : new String[]{"", "/*+ parallel(1) */ "}) {
                        final String[] queries = {
                                // HashGroupsInput: plain + retained ORDER BY
                                "SELECT " + hint + "k, count(), sum(v) FROM " + table + " GROUP BY k ORDER BY k",
                                "SELECT " + hint + "k, sum(v) s FROM " + table + " GROUP BY k ORDER BY s DESC, k",
                                // RoundsInput: LATEST ON
                                "SELECT " + hint + "ts, k, v FROM " + table + " LATEST ON ts PARTITION BY k ORDER BY k",
                                // RoundsInput: Keyed SAMPLE BY ... FILL
                                "SELECT " + hint + "ts, k, sum(v) FROM " + table + " SAMPLE BY 1h FILL(PREV) ORDER BY ts, k",
                                // WindowInput: non-streamable input-order whole-partition window
                                "SELECT " + hint + "ts, k, sum(v) OVER (PARTITION BY k) FROM " + table + " ORDER BY ts, k",
                                // WindowInput: non-streamable descending-order window
                                "SELECT " + hint + "k, ts, row_number() OVER (PARTITION BY k ORDER BY v DESC, ts) rn FROM " + table + " ORDER BY k, rn",
                        };
                        for (int i = 0; i < queries.length; i++) {
                            assertBatchReturnsWithReexec(compiler, context, queries[i], expected[i]);
                        }
                    }
                }

                // Exercise unpartitioned non-streamable WindowInput across empty table (0 drivers),
                // filtered-to-empty (0 rows after combine), single-row (useOwner()), and multi-part outputs.
                final String[][] unpartitionedQueries = {
                        {"SELECT k, ts, sum(v) OVER (ORDER BY v DESC) s FROM r_empty ORDER BY k, ts", "k\tts\ts\n"},
                        {"SELECT k, ts, sum(v) OVER (ORDER BY v DESC) s FROM r_one WHERE v < 0 ORDER BY k, ts", "k\tts\ts\n"},
                        {"SELECT k, ts, sum(v) OVER (ORDER BY v DESC) s FROM r_one ORDER BY k, ts", expectedUnpartitionedWindowDesc(oneRows)},
                        {"SELECT k, ts, sum(v) OVER (ORDER BY v DESC) s FROM r_many ORDER BY k, ts", expectedUnpartitionedWindowDesc(manyRows)},
                };
                for (String[] entry : unpartitionedQueries) {
                    assertBatchReturnsWithReexec(compiler, context, entry[0], entry[1]);
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
            }
        });
    }

    @Test
    public void testResultInputOomRecovery() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 64);
        assertOnWorkers(4, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                engine.execute("""
                        CREATE TABLE oom_t (
                            ts TIMESTAMP,
                            k SYMBOL,
                            v LONG,
                            txt VARCHAR
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """, context);
                engine.execute("""
                        INSERT INTO oom_t
                        SELECT
                            ('2024-01-01'::TIMESTAMP + x * 60_000_000L)::TIMESTAMP,
                            'k' || (x % 32),
                            x,
                            'payload_' || x
                        FROM long_sequence(2_000)
                        """, context);

                final List<LifeRow> oomRows = buildLifeRows(
                        MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z"),
                        60_000_000L,
                        true,
                        2_000,
                        x -> "k" + (x % 32),
                        x -> x,
                        x -> "payload_" + x
                );
                final String[] oomLifeExpected = expectedLifeQueries(oomRows);
                final String[][] cases = {
                        {"Group By", "SELECT k, count(), sum(v), min(txt) FROM oom_t GROUP BY k ORDER BY k", expectedOomGroupBy(oomRows)},
                        {"Latest By", "SELECT ts, k, v, txt FROM oom_t LATEST ON ts PARTITION BY k ORDER BY k", expectedOomLatestBy(oomRows)},
                        {"Fill", "SELECT ts, k, sum(v) FROM oom_t SAMPLE BY 1h FILL(PREV) ORDER BY ts, k", expectedSampleByFillPrev(oomRows, Numbers.LONG_NULL, Numbers.LONG_NULL)},
                        {"Window", "SELECT ts, k, sum(v) OVER (PARTITION BY k ORDER BY v DESC) FROM oom_t ORDER BY ts, k", oomLifeExpected[0]},
                        {"Sort", "SELECT ts, k, v, txt FROM oom_t ORDER BY txt DESC, v", oomLifeExpected[1]},
                        {"Ordered Build", "SELECT l.ts, l.k, r.txt FROM oom_t l ASOF JOIN (SELECT ts, k, txt FROM (SELECT ts, k, txt FROM oom_t WHERE v > 0 UNION ALL SELECT ts, k, txt FROM oom_t WHERE v < 0) TIMESTAMP(ts)) r ON (l.k = r.k) ORDER BY l.ts", oomLifeExpected[2]},
                        {"Splice Build", "SELECT l.ts, l.k, r.txt FROM (SELECT ts, k, v + 1 v FROM oom_t) l SPLICE JOIN (SELECT ts, k, txt || '_r' txt FROM oom_t) r ON (l.k = r.k)", oomLifeExpected[3]},
                };

                for (String[] entry : cases) {
                    final String opName = entry[0];
                    final String sql = entry[1];
                    final String expected = entry[2];
                    assertParallelPlan(compiler, context, sql, opName, 4);
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        assertOomThenRecover(engine, context, factory, sql, expected, 4 * 1024);
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
            }
        });
    }

    @Test
    public void testResultInputWaitsAtOpenSuspendAbandonAndFailRecovery() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 64);
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("cold-path-wal", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            final DefaultTestCairoConfiguration walConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath());
            TestUtils.execute(pool, (engine, compiler, context) -> {
                engine.getBatchTestHooks().setSmallDataShared(true);
                try {
                    engine.execute("CREATE TABLE lo_gate (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL", context);
                    engine.execute("INSERT INTO lo_gate VALUES ('2024-01-01T00:00:00.000000Z', 1)", context);
                    drainWalQueue(engine);

                    engine.execute("""
                            CREATE TABLE lo_t (
                                ts TIMESTAMP,
                                k SYMBOL,
                                v LONG
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                            """, context);
                    engine.execute("""
                            INSERT INTO lo_t
                            SELECT
                                ('2024-01-01'::TIMESTAMP + x * 60_000_000L)::TIMESTAMP,
                                'k' || (x % 12),
                                x
                            FROM long_sequence(300)
                            """, context);

                    // Keyed SAMPLE BY ... FROM <wait_wal_table> ... FILL(PREV) builds a RoundsInput(KeyedFill)
                    // with waitsAtOpen() == true, routing ResultInput.beginOpen through open.await(openResultStep)
                    // followed by open.then(deliverLocallyStep).
                    final String sql = """
                            SELECT ts, k, sum(v)
                            FROM lo_t
                            SAMPLE BY 1h
                            FROM CASE WHEN wait_wal_table('lo_gate') THEN '2024-01-01T00:00:00.000000Z'::TIMESTAMP END
                            TO '2024-01-01T06:00:00.000000Z'::TIMESTAMP
                            FILL(PREV)
                            ORDER BY ts, k
                            """;

                    assertParallelPlan(compiler, context, sql, "Fill", 4);

                    final long loBaseUs = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
                    final List<LifeRow> loRows = buildLifeRows(
                            loBaseUs,
                            60_000_000L,
                            true,
                            300,
                            x -> "k" + (x % 12),
                            x -> x,
                            x -> ""
                    );
                    final String expected = expectedSampleByFillPrev(
                            loRows,
                            loBaseUs,
                            MicrosFormatUtils.parseTimestamp("2024-01-01T06:00:00.000000Z")
                    );

                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        // 1) Suspend at open (RoundsInput waitsAtOpen() == true -> open.await + deliverLocally),
                        //    then abandon and close cursor while pending -> must release cleanly with 0 leaks.
                        engine.execute("INSERT INTO lo_gate VALUES ('2024-01-01T00:00:01.000000Z', 2)", context);
                        final AtomicReference<TaskWait> pendingAbandon = new AtomicReference<>();
                        final TaskWait.Sink prev1 = TaskWait.enter(pendingAbandon::set);
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            Assert.assertThrows(QueryPendingException.class, cursor::hasNext);
                            Assert.assertNotNull("Expected RoundsInput open to suspend on WAL wait", pendingAbandon.get());
                        } finally {
                            TaskWait.enter(prev1);
                        }

                        // 2) Suspend at open, verify wait wakes on WAL drain, then resume the same cursor to completion.
                        final AtomicReference<TaskWait> pendingResume = new AtomicReference<>();
                        final TaskWait.Sink prev2 = TaskWait.enter(pendingResume::set);
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            Assert.assertThrows(QueryPendingException.class, cursor::hasNext);
                            final TaskWait wait = pendingResume.get();
                            Assert.assertNotNull("Expected RoundsInput open to suspend before WAL drain", wait);
                            final AtomicInteger wakes = new AtomicInteger();
                            wait.arm(wakes::incrementAndGet);
                            drainWalQueue(engine);
                            Assert.assertEquals("Expected WAL drain to wake suspended RoundsInput open", 1, wakes.get());
                            TaskWait.enter(prev2);
                            final String actual = printCursor(factory, cursor);
                            TestUtils.assertEquals("resumed waitsAtOpen RoundsInput", expected, actual);
                        } finally {
                            TaskWait.enter(prev2);
                        }

                        // 3) Fail mid-open during OPEN_STEP via PendingInjection, then verify clean recovery on the same factory.
                        final AtomicInteger stepCount = new AtomicInteger();
                        engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
                            if (stage == BatchTestHooks.OPEN_STEP && stepCount.incrementAndGet() == 1) {
                                throw new IllegalStateException("injected ResultInput mid-open failure");
                            }
                        });
                        try {
                            final IllegalStateException thrown = Assert.assertThrows(
                                    IllegalStateException.class,
                                    () -> drainFactory(factory, context)
                            );
                            Assert.assertEquals("injected ResultInput mid-open failure", thrown.getMessage());
                        } finally {
                            engine.getBatchTestHooks().setPendingInjection(null);
                        }

                        // 4) Subsequent clean execution on the exact same factory returns expected rows.
                        TestUtils.assertEquals("after mid-open failure recovery", expected, drainFactory(factory, context));
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                } finally {
                    engine.getBatchTestHooks().setSmallDataShared(false);
                }
            }, walConfig, LOG);
        });
    }

    @Test
    public void testSegmentSymbolsAcrossFanOutSharedRoundsAndSorted() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 64);
        assertOnWorkers(4, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                engine.execute("""
                        CREATE TABLE seg_sym (
                            ts TIMESTAMP,
                            a SYMBOL,
                            n LONG,
                            b SYMBOL
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """, context);
                engine.execute("""
                        INSERT INTO seg_sym
                        SELECT
                            ('2024-01-01'::TIMESTAMP + x * 600_000_000L)::TIMESTAMP,
                            'a' || (x % 7),
                            x,
                            'b' || (x % 11)
                        FROM long_sequence(800)
                        """, context);

                final String[] queries = {
                        // FanOutInput (serial LIMIT source over seg_sym with SYMBOL + non-SYMBOL columns fanned out to parallel drivers)
                        """
                        SELECT s, count(), sum(v)
                        FROM (SELECT a s, n v FROM seg_sym LIMIT 600)
                        GROUP BY s
                        ORDER BY s
                        """,
                        // SharedInput (CTE referenced twice projecting different SYMBOL + non-SYMBOL column subsets)
                        """
                        WITH c AS (SELECT ts, a, n, b FROM seg_sym WHERE n > 10)
                        SELECT x.a, count(), sum(x.n)
                        FROM (SELECT a, n FROM c) x
                        JOIN (SELECT b, n FROM c) y ON x.n = y.n
                        GROUP BY x.a
                        ORDER BY x.a
                        """,
                        // RoundsInput (LATEST ON with SYMBOL + non-SYMBOL columns, eager SegmentSymbols)
                        "SELECT ts, a, n, b FROM seg_sym LATEST ON ts PARTITION BY a ORDER BY a",
                        // SortedInput (parallel Sort with SYMBOL + non-SYMBOL columns, lazy SegmentSymbols)
                        "SELECT a, n, b FROM seg_sym ORDER BY b, n DESC",
                };

                final String[] expectedOps = {"Group By", "Hash Join", "Latest By", "Sort"};
                for (int i = 0; i < queries.length; i++) {
                    assertParallelPlan(compiler, context, queries[i], expectedOps[i], 4);
                }

                final ObjList<RecordCursorFactory> factories = new ObjList<>(queries.length);
                final QueryEngine previousEngine = context.getQueryEngine();
                try {
                    context.setQueryEngine(QueryEngine.BATCH);
                    for (String sql : queries) {
                        factories.add(compiler.compile(sql, context).getRecordCursorFactory());
                    }

                    // Initial pass + toTop() + early close on each compiled factory.
                    final List<SegRow> segInitial = buildSegRows(
                            MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z"),
                            800,
                            x -> "a" + (x % 7),
                            x -> x,
                            x -> "b" + (x % 11)
                    );
                    final String[] segInitialExpected = expectedSegQueries(segInitial);
                    for (int i = 0; i < queries.length; i++) {
                        assertFactoryReturnsWithReexec(context, factories.getQuick(i), queries[i], segInitialExpected[i], "initial");
                    }

                    // TRUNCATE and insert brand-new symbol values, reusing the EXACT SAME compiled factories!
                    engine.execute("TRUNCATE TABLE seg_sym", context);
                    engine.execute("""
                            INSERT INTO seg_sym
                            SELECT
                                ('2024-01-05'::TIMESTAMP + x * 600_000_000L)::TIMESTAMP,
                                'fresh_a_' || (x % 9),
                                x + 10_000,
                                'fresh_b_' || (x % 13)
                            FROM long_sequence(800)
                            """, context);

                    final List<SegRow> segFresh = buildSegRows(
                            MicrosFormatUtils.parseTimestamp("2024-01-05T00:00:00.000000Z"),
                            800,
                            x -> "fresh_a_" + (x % 9),
                            x -> x + 10_000L,
                            x -> "fresh_b_" + (x % 13)
                    );
                    final String[] segFreshExpected = expectedSegQueries(segFresh);
                    for (int i = 0; i < queries.length; i++) {
                        final String result = assertFactoryReturnsWithReexec(context, factories.getQuick(i), queries[i], segFreshExpected[i], "after truncate");
                        TestUtils.assertContains("Reused factory must read new symbols after TRUNCATE", result, "fresh_a_");
                    }
                } finally {
                    Misc.freeObjList(factories);
                    context.setQueryEngine(previousEngine);
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
            }
        });
    }

    private static String assertBatchReturnsWithReexec(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected
    ) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            return assertFactoryReturnsWithReexec(context, factory, sql, expected, "compiled");
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static void assertFactoryReturns(
            SqlExecutionContext context,
            RecordCursorFactory factory,
            String sql,
            String expected,
            String phase
    ) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            TestUtils.assertEquals(phase + ": " + sql, expected, drainFactory(factory, context));
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static String assertFactoryReturnsWithReexec(
            SqlExecutionContext context,
            RecordCursorFactory factory,
            String sql,
            String expected,
            String phase
    ) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            // Pass 1: full execution + toTop() re-execution on the same cursor.
            final String pass1;
            try (RecordCursor cursor = factory.getCursor(context)) {
                pass1 = printCursor(factory, cursor);
                TestUtils.assertEquals(phase + " pass1: " + sql, expected, pass1);
                cursor.toTop();
                final String pass2 = printCursor(factory, cursor);
                TestUtils.assertEquals(phase + " toTop: " + sql, expected, pass2);
            }
            // Pass 2: early close after reading at most 1 row (exercises Reader.close cleanup).
            try (RecordCursor cursor = factory.getCursor(context)) {
                cursor.hasNext();
            }
            // Pass 3: full execution after early close (verifies clean state reuse).
            final String pass3 = drainFactory(factory, context);
            TestUtils.assertEquals(phase + " afterEarlyClose: " + sql, expected, pass3);
            return pass1;
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static List<LifeRow> buildLifeRows(
            long baseUs,
            long stepUs,
            boolean oneBasedTs,
            int count,
            LongFunction<String> keyFn,
            LongUnaryOperator valFn,
            LongFunction<String> txtFn
    ) {
        final List<LifeRow> rows = new ArrayList<>(count);
        for (long x = 1; x <= count; x++) {
            final long ts = baseUs + (oneBasedTs ? x : (x - 1)) * stepUs;
            rows.add(new LifeRow(ts, keyFn.apply(x), valFn.applyAsLong(x), txtFn.apply(x)));
        }
        return rows;
    }

    private static List<SegRow> buildSegRows(
            long baseUs,
            int count,
            LongFunction<String> aFn,
            LongUnaryOperator nFn,
            LongFunction<String> bFn
    ) {
        final List<SegRow> rows = new ArrayList<>(count);
        for (long x = 1; x <= count; x++) {
            rows.add(new SegRow(baseUs + x * 600_000_000L, aFn.apply(x), nFn.applyAsLong(x), bFn.apply(x)));
        }
        return rows;
    }

    private static String[] expectedJoinKeyColumnsQueries(long baseUs, int n) {
        final String[] out = new String[12];

        // 0: inner hash join on m.sv = s.k AND m.ts = s.ts (1-to-1)
        long sumV0 = 0;
        long sumW0 = 0;
        final long[] cntMod = new long[8];
        final long[] sumVMod = new long[8];
        final long[] sumWMod = new long[8];
        for (int x = 1; x <= n; x++) {
            sumV0 += x;
            sumW0 += 2L * x;
            final int r = x % 8;
            cntMod[r]++;
            sumVMod[r] += x;
            sumWMod[r] += 2L * x;
        }
        out[0] = "count\tsum\tsum1\n" + n + '\t' + sumV0 + '\t' + sumW0 + '\n';

        // 1: inner hash join on m.sv = s.ss AND m.k1 = s.k (matches all pairs with x % 8 == y % 8)
        long cnt1 = 0;
        long sumV1 = 0;
        long sumW1 = 0;
        for (int r = 0; r < 8; r++) {
            cnt1 += cntMod[r] * cntMod[r];
            sumV1 += sumVMod[r] * cntMod[r];
            sumW1 += cntMod[r] * sumWMod[r];
        }
        out[1] = "count\tsum\tsum1\n" + cnt1 + '\t' + sumV1 + '\t' + sumW1 + '\n';

        // 2 & 3: ASOF JOIN with duplicate-slave-column keyCheck (m.k1 = s.k AND m.k2 = s.k)
        // 4 & 5: LT JOIN with duplicate-slave-column keyCheck
        // 6: ASOF JOIN on m.sv = s.k
        // 8: markoutSql
        // 9: spliceSubquerySql (v <= 1200, w <= 2400)
        // 10: unionMergeSql (v <= 600 UNION ALL v > 900)
        // 11: WINDOW JOIN +/- 2s on m.sv = s.k
        final StringSink asofTable = new StringSink();
        final StringSink asofSubq = new StringSink();
        final StringSink ltTable = new StringSink();
        final StringSink ltSubq = new StringSink();
        final StringSink asofCross = new StringSink();
        final StringSink markout = new StringSink();
        final StringSink splice = new StringSink();
        final StringSink unionMerge = new StringSink();
        final StringSink winJoin = new StringSink();
        asofTable.put("ts\tk1\tk2\tk\tw\n");
        asofSubq.put("ts\tk1\tk2\tk\tw\n");
        ltTable.put("ts\tk1\tk2\tk\tw\n");
        ltSubq.put("ts\tk1\tk2\tk\tw\n");
        asofCross.put("ts\tsv\tk\tw\n");
        markout.put("v\tx\tht\n");
        splice.put("ts\tk1\tk\tv\tw\n");
        unionMerge.put("ts\tk1\tv\n");
        winJoin.put("ts\tsv\tsum\n");

        final int[] lastSByMod = {-1, -1, -1, -1, -1, -1, -1, -1};
        long horizonSumW = 0;
        for (int x = 1; x <= n; x++) {
            final long ts = baseUs + (x - 1L) * 1_000_000L;
            final int mod = x % 8;
            final String k1 = "s" + mod;
            final String k2 = (x % 3 == 0) ? k1 : ("s" + ((x + 1) % 8));
            final boolean keyMatches = (x % 3 == 0);

            // ASOF (table & subquery w + 1)
            MicrosTimestampDriver.INSTANCE.append(asofTable, ts);
            asofTable.put('\t').put(k1).put('\t').put(k2).put('\t');
            MicrosTimestampDriver.INSTANCE.append(asofSubq, ts);
            asofSubq.put('\t').put(k1).put('\t').put(k2).put('\t');
            if (keyMatches) {
                asofTable.put(k1).put('\t').put(2 * x).put('\n');
                asofSubq.put(k1).put('\t').put(2 * x + 1).put('\n');
                horizonSumW += 2L * x;
            } else {
                asofTable.put("\tnull\n");
                asofSubq.put("\tnull\n");
            }

            // LT (strictly earlier timestamp -> uses lastSByMod[mod] before updating)
            MicrosTimestampDriver.INSTANCE.append(ltTable, ts);
            ltTable.put('\t').put(k1).put('\t').put(k2).put('\t');
            MicrosTimestampDriver.INSTANCE.append(ltSubq, ts);
            ltSubq.put('\t').put(k1).put('\t').put(k2).put('\t');
            if (keyMatches && lastSByMod[mod] > 0) {
                final int prevX = lastSByMod[mod];
                ltTable.put(k1).put('\t').put(2 * prevX).put('\n');
                ltSubq.put(k1).put('\t').put(2 * prevX + 1).put('\n');
            } else {
                ltTable.put("\tnull\n");
                ltSubq.put("\tnull\n");
            }
            lastSByMod[mod] = x;

            // ASOF cross-type VARCHAR vs SYMBOL (always matches x)
            MicrosTimestampDriver.INSTANCE.append(asofCross, ts);
            asofCross.put('\t').put(k1).put('\t').put(k1).put('\t').put(2 * x).put('\n');

            // Markout (o.x = 100_000, 200_000 -> strictly increasing ht)
            markout.put(x).put('\t').put(100_000L).put('\t');
            MicrosTimestampDriver.INSTANCE.append(markout, ts + 100_000L);
            markout.put('\n');
            markout.put(x).put('\t').put(200_000L).put('\t');
            MicrosTimestampDriver.INSTANCE.append(markout, ts + 200_000L);
            markout.put('\n');

            // Splice subquery (v <= 1_200, w <= 2_400)
            if (x <= 1_200) {
                MicrosTimestampDriver.INSTANCE.append(splice, ts);
                splice.put('\t').put(k1).put('\t').put(k1).put('\t').put(x + 1).put('\t').put(2 * x + 1).put('\n');
            }

            // UNION ALL merge (v <= 600 OR v > 900)
            if (x <= 600 || x > 900) {
                MicrosTimestampDriver.INSTANCE.append(unionMerge, ts);
                unionMerge.put('\t').put(k1).put('\t').put(x).put('\n');
            }

            // WINDOW JOIN +/- 2s (default INCLUDE PREVAILING): period of s.k is 8s, so sx = x matches inside [x - 2, x + 2]
            // and for x > 8 the prevailing row sx = x - 8 before the lower bound is also included.
            MicrosTimestampDriver.INSTANCE.append(winJoin, ts);
            final long winSum = x > 8 ? 2L * x + 2L * (x - 8) : 2L * x;
            winJoin.put('\t').put(k1).put('\t').put(winSum).put('\n');
        }

        out[2] = asofTable.toString();
        out[3] = asofSubq.toString();
        out[4] = ltTable.toString();
        out[5] = ltSubq.toString();
        out[6] = asofCross.toString();
        // 7: HORIZON JOIN offsets 0s, 1s, 2s (< period 8s, so matched row is always sx = x for x % 3 == 0)
        out[7] = "offset\tcount\tsum\n"
                + "0\t" + n + '\t' + horizonSumW + '\n'
                + "1000000\t" + n + '\t' + horizonSumW + '\n'
                + "2000000\t" + n + '\t' + horizonSumW + '\n';
        out[8] = markout.toString();
        out[9] = splice.toString();
        out[10] = unionMerge.toString();
        out[11] = winJoin.toString();
        return out;
    }

    private static String[] expectedLifeQueries(List<LifeRow> rows) {
        // 0: SELECT ts, k, sum(v) OVER (PARTITION BY k ORDER BY v DESC) FROM life_t ORDER BY ts, k
        final Map<String, List<LifeRow>> byKey = new HashMap<>();
        for (LifeRow r : rows) {
            byKey.computeIfAbsent(r.k, _ -> new ArrayList<>()).add(r);
        }
        final Map<Long, Long> winSumByTs = new HashMap<>(rows.size() * 2);
        for (List<LifeRow> part : byKey.values()) {
            part.sort((a, b) -> Long.compare(b.v, a.v));
            long running = 0;
            for (LifeRow r : part) {
                running += r.v;
                winSumByTs.put(r.ts, running);
            }
        }
        final StringSink q0 = new StringSink();
        q0.put("ts\tk\tsum\n");
        final StringSink q2 = new StringSink();
        q2.put("ts\tk\ttxt\n");
        final StringSink q3 = new StringSink();
        q3.put("ts\tk\ttxt\n");
        for (LifeRow r : rows) {
            MicrosTimestampDriver.INSTANCE.append(q0, r.ts);
            q0.put('\t').put(r.k).put('\t');
            Numbers.append(q0, (double) winSumByTs.get(r.ts));
            q0.put('\n');

            MicrosTimestampDriver.INSTANCE.append(q2, r.ts);
            q2.put('\t').put(r.k).put('\t').put(r.txt).put('\n');

            MicrosTimestampDriver.INSTANCE.append(q3, r.ts);
            q3.put('\t').put(r.k).put('\t').put(r.txt).put("_r\n");
        }

        // 1: SELECT ts, k, v, txt FROM life_t ORDER BY txt DESC, v
        final List<LifeRow> sorted = new ArrayList<>(rows);
        sorted.sort(Comparator.comparing((LifeRow r) -> r.txt).reversed().thenComparingLong(r -> r.v));
        final StringSink q1 = new StringSink();
        q1.put("ts\tk\tv\ttxt\n");
        for (LifeRow r : sorted) {
            MicrosTimestampDriver.INSTANCE.append(q1, r.ts);
            q1.put('\t').put(r.k).put('\t').put(r.v).put('\t').put(r.txt).put('\n');
        }

        return new String[]{q0.toString(), q1.toString(), q2.toString(), q3.toString()};
    }

    private static String expectedOomGroupBy(List<LifeRow> rows) {
        final TreeMap<String, long[]> agg = new TreeMap<>();
        final Map<String, String> minTxt = new HashMap<>();
        for (LifeRow r : rows) {
            final long[] cs = agg.computeIfAbsent(r.k, _ -> new long[2]);
            cs[0]++;
            cs[1] += r.v;
            minTxt.merge(r.k, r.txt, (a, b) -> a.compareTo(b) <= 0 ? a : b);
        }
        final StringSink sink = new StringSink();
        sink.put("k\tcount\tsum\tmin\n");
        for (Map.Entry<String, long[]> e : agg.entrySet()) {
            final long[] cs = e.getValue();
            sink.put(e.getKey()).put('\t').put(cs[0]).put('\t').put(cs[1]).put('\t').put(minTxt.get(e.getKey())).put('\n');
        }
        return sink.toString();
    }

    private static String expectedOomLatestBy(List<LifeRow> rows) {
        final TreeMap<String, LifeRow> latest = new TreeMap<>();
        for (LifeRow r : rows) {
            latest.put(r.k, r);
        }
        final StringSink sink = new StringSink();
        sink.put("ts\tk\tv\ttxt\n");
        for (LifeRow r : latest.values()) {
            MicrosTimestampDriver.INSTANCE.append(sink, r.ts);
            sink.put('\t').put(r.k).put('\t').put(r.v).put('\t').put(r.txt).put('\n');
        }
        return sink.toString();
    }

    private static String expectedRecSplice(int n) {
        final StringSink sink = new StringSink();
        sink.put("v\tlrec\tw\trrec\n");
        for (int x = 1; x <= n; x++) {
            sink.put(x).put("\t\t").put(2 * x).put("\t\n");
        }
        return sink.toString();
    }

    private static String[] expectedResultInputQueries(List<LifeRow> rows) {
        final TreeMap<String, long[]> groupByK = new TreeMap<>();
        final TreeMap<String, LifeRow> latestByK = new TreeMap<>();
        final Map<String, List<LifeRow>> byK = new HashMap<>();
        for (LifeRow r : rows) {
            final long[] cs = groupByK.computeIfAbsent(r.k, _ -> new long[2]);
            cs[0]++;
            cs[1] += r.v;
            latestByK.put(r.k, r);
            byK.computeIfAbsent(r.k, _ -> new ArrayList<>()).add(r);
        }

        // 0: SELECT k, count(), sum(v) FROM t GROUP BY k ORDER BY k
        final StringSink q0 = new StringSink();
        q0.put("k\tcount\tsum\n");
        for (Map.Entry<String, long[]> e : groupByK.entrySet()) {
            q0.put(e.getKey()).put('\t').put(e.getValue()[0]).put('\t').put(e.getValue()[1]).put('\n');
        }

        // 1: SELECT k, sum(v) s FROM t GROUP BY k ORDER BY s DESC, k
        final List<Map.Entry<String, long[]>> bySumDesc = new ArrayList<>(groupByK.entrySet());
        bySumDesc.sort((a, b) -> {
            final int cmp = Long.compare(b.getValue()[1], a.getValue()[1]);
            return cmp != 0 ? cmp : a.getKey().compareTo(b.getKey());
        });
        final StringSink q1 = new StringSink();
        q1.put("k\ts\n");
        for (Map.Entry<String, long[]> e : bySumDesc) {
            q1.put(e.getKey()).put('\t').put(e.getValue()[1]).put('\n');
        }

        // 2: SELECT ts, k, v FROM t LATEST ON ts PARTITION BY k ORDER BY k
        final StringSink q2 = new StringSink();
        q2.put("ts\tk\tv\n");
        for (LifeRow r : latestByK.values()) {
            MicrosTimestampDriver.INSTANCE.append(q2, r.ts);
            q2.put('\t').put(r.k).put('\t').put(r.v).put('\n');
        }

        // 3: SELECT ts, k, sum(v) FROM t SAMPLE BY 1h FILL(PREV) ORDER BY ts, k
        final String q3 = expectedSampleByFillPrev(rows, Numbers.LONG_NULL, Numbers.LONG_NULL);

        // 4: SELECT ts, k, sum(v) OVER (PARTITION BY k) FROM t ORDER BY ts, k
        final StringSink q4 = new StringSink();
        q4.put("ts\tk\tsum\n");
        for (LifeRow r : rows) {
            MicrosTimestampDriver.INSTANCE.append(q4, r.ts);
            q4.put('\t').put(r.k).put('\t');
            Numbers.append(q4, (double) groupByK.get(r.k)[1]);
            q4.put('\n');
        }

        // 5: SELECT k, ts, row_number() OVER (PARTITION BY k ORDER BY v DESC, ts) rn FROM t ORDER BY k, rn
        final StringSink q5 = new StringSink();
        q5.put("k\tts\trn\n");
        for (String k : groupByK.keySet()) {
            final List<LifeRow> part = new ArrayList<>(byK.get(k));
            part.sort((a, b) -> {
                final int cmp = Long.compare(b.v, a.v);
                return cmp != 0 ? cmp : Long.compare(a.ts, b.ts);
            });
            for (int i = 0, n = part.size(); i < n; i++) {
                q5.put(k).put('\t');
                MicrosTimestampDriver.INSTANCE.append(q5, part.get(i).ts);
                q5.put('\t').put(i + 1).put('\n');
            }
        }

        return new String[]{q0.toString(), q1.toString(), q2.toString(), q3, q4.toString(), q5.toString()};
    }

    private static String expectedSampleByFillPrev(List<LifeRow> rows, long fromUs, long toUs) {
        final StringSink sink = new StringSink();
        sink.put("ts\tk\tsum\n");
        if (rows.isEmpty()) {
            return sink.toString();
        }
        final long stepUs = 3_600_000_000L;
        long minTs = Long.MAX_VALUE;
        long maxTs = Long.MIN_VALUE;
        final TreeSet<String> keys = new TreeSet<>();
        final Map<Long, Map<String, Long>> bucketSums = new HashMap<>();
        for (LifeRow r : rows) {
            if (r.ts < minTs) {
                minTs = r.ts;
            }
            if (r.ts > maxTs) {
                maxTs = r.ts;
            }
            keys.add(r.k);
            final long bucket = Math.floorDiv(r.ts, stepUs) * stepUs;
            bucketSums.computeIfAbsent(bucket, _ -> new HashMap<>()).merge(r.k, r.v, Long::sum);
        }
        final long start = fromUs != Numbers.LONG_NULL ? fromUs : Math.floorDiv(minTs, stepUs) * stepUs;
        final long endExclusive = toUs != Numbers.LONG_NULL ? toUs : (Math.floorDiv(maxTs, stepUs) + 1L) * stepUs;
        final Map<String, Long> prev = new HashMap<>();
        for (long b = start; b < endExclusive; b += stepUs) {
            final Map<String, Long> cur = bucketSums.get(b);
            for (String k : keys) {
                Long val = cur != null ? cur.get(k) : null;
                if (val != null) {
                    prev.put(k, val);
                } else {
                    val = prev.get(k);
                }
                MicrosTimestampDriver.INSTANCE.append(sink, b);
                sink.put('\t').put(k).put('\t');
                if (val == null) {
                    sink.put("null");
                } else {
                    sink.put(val);
                }
                sink.put('\n');
            }
        }
        return sink.toString();
    }

    private static String[] expectedSegQueries(List<SegRow> rows) {
        // 0: SELECT s, count(), sum(v) FROM (SELECT a s, n v FROM seg_sym LIMIT 600) GROUP BY s ORDER BY s
        final TreeMap<String, long[]> q0Map = new TreeMap<>();
        for (int i = 0, n = Math.min(600, rows.size()); i < n; i++) {
            final SegRow r = rows.get(i);
            final long[] cs = q0Map.computeIfAbsent(r.a, _ -> new long[2]);
            cs[0]++;
            cs[1] += r.n;
        }
        final StringSink q0 = new StringSink();
        q0.put("s\tcount\tsum\n");
        for (Map.Entry<String, long[]> e : q0Map.entrySet()) {
            q0.put(e.getKey()).put('\t').put(e.getValue()[0]).put('\t').put(e.getValue()[1]).put('\n');
        }

        // 1: CTE self-join on unique n where n > 10, GROUP BY x.a ORDER BY x.a
        final TreeMap<String, long[]> q1Map = new TreeMap<>();
        final TreeMap<String, SegRow> latestByA = new TreeMap<>();
        for (SegRow r : rows) {
            latestByA.put(r.a, r);
            if (r.n > 10) {
                final long[] cs = q1Map.computeIfAbsent(r.a, _ -> new long[2]);
                cs[0]++;
                cs[1] += r.n;
            }
        }
        final StringSink q1 = new StringSink();
        q1.put("a\tcount\tsum\n");
        for (Map.Entry<String, long[]> e : q1Map.entrySet()) {
            q1.put(e.getKey()).put('\t').put(e.getValue()[0]).put('\t').put(e.getValue()[1]).put('\n');
        }

        // 2: SELECT ts, a, n, b FROM seg_sym LATEST ON ts PARTITION BY a ORDER BY a
        final StringSink q2 = new StringSink();
        q2.put("ts\ta\tn\tb\n");
        for (SegRow r : latestByA.values()) {
            MicrosTimestampDriver.INSTANCE.append(q2, r.ts);
            q2.put('\t').put(r.a).put('\t').put(r.n).put('\t').put(r.b).put('\n');
        }

        // 3: SELECT a, n, b FROM seg_sym ORDER BY b, n DESC
        final List<SegRow> sorted = new ArrayList<>(rows);
        sorted.sort((x, y) -> {
            final int cmp = x.b.compareTo(y.b);
            return cmp != 0 ? cmp : Long.compare(y.n, x.n);
        });
        final StringSink q3 = new StringSink();
        q3.put("a\tn\tb\n");
        for (SegRow r : sorted) {
            q3.put(r.a).put('\t').put(r.n).put('\t').put(r.b).put('\n');
        }

        return new String[]{q0.toString(), q1.toString(), q2.toString(), q3.toString()};
    }

    private static String[] expectedSymQueries(List<SymRow> rows) {
        // 0: timeRowsSql (ASOF JOIN self-match)
        // 1: storedWindowSql (sum(v) OVER (PARTITION BY dk ORDER BY v DESC))
        // 2: spliceSql (self-match)
        // 3: sortedRowsSql (ORDER BY dk, null_sym, v)
        final Map<String, List<SymRow>> byDk = new HashMap<>();
        for (SymRow r : rows) {
            byDk.computeIfAbsent(r.k + "_w", _ -> new ArrayList<>()).add(r);
        }
        final Map<Long, Long> winSumByTs = new HashMap<>(rows.size() * 2);
        for (List<SymRow> part : byDk.values()) {
            part.sort((a, b) -> Long.compare(b.v, a.v));
            long running = 0;
            for (SymRow r : part) {
                running += r.v;
                winSumByTs.put(r.ts, running);
            }
        }

        final StringSink q0 = new StringSink();
        q0.put("ts\tk\tnull_sym\tbdyn\tbnull\tw\n");
        final StringSink q1 = new StringSink();
        q1.put("ts\tdk\tnull_sym\tsum\n");
        final StringSink q2 = new StringSink();
        q2.put("ts\tdk\tnull_sym\tbdk\tw\n");
        for (SymRow r : rows) {
            MicrosTimestampDriver.INSTANCE.append(q0, r.ts);
            q0.put('\t').put(r.k).put("\t\t").put(r.k).put("_dyn_").put(r.w % 16).put("\t\t").put(r.w).put('\n');

            MicrosTimestampDriver.INSTANCE.append(q1, r.ts);
            q1.put('\t').put(r.k).put("_w\t\t");
            Numbers.append(q1, (double) winSumByTs.get(r.ts));
            q1.put('\n');

            MicrosTimestampDriver.INSTANCE.append(q2, r.ts);
            q2.put('\t').put(r.k).put("_sp\t\t").put(r.k).put("_sp\t").put(r.w).put('\n');
        }

        final List<SymRow> sorted = new ArrayList<>(rows);
        sorted.sort((a, b) -> {
            final int cmp = (a.k + "_s").compareTo(b.k + "_s");
            return cmp != 0 ? cmp : Long.compare(a.v, b.v);
        });
        final StringSink q3 = new StringSink();
        q3.put("dk\tnull_sym\tv\n");
        for (SymRow r : sorted) {
            q3.put(r.k).put("_s\t\t").put(r.v).put('\n');
        }

        return new String[]{q0.toString(), q1.toString(), q2.toString(), q3.toString()};
    }

    private static String expectedUnpartitionedWindowDesc(List<LifeRow> rows) {
        final List<LifeRow> desc = new ArrayList<>(rows);
        desc.sort((a, b) -> Long.compare(b.v, a.v));
        final Map<Long, Long> sumByTs = new HashMap<>(rows.size() * 2);
        long running = 0;
        for (LifeRow r : desc) {
            running += r.v;
            sumByTs.put(r.ts, running);
        }
        final List<LifeRow> ordered = new ArrayList<>(rows);
        ordered.sort((a, b) -> {
            final int cmp = a.k.compareTo(b.k);
            return cmp != 0 ? cmp : Long.compare(a.ts, b.ts);
        });
        final StringSink sink = new StringSink();
        sink.put("k\tts\ts\n");
        for (LifeRow r : ordered) {
            sink.put(r.k).put('\t');
            MicrosTimestampDriver.INSTANCE.append(sink, r.ts);
            sink.put('\t');
            Numbers.append(sink, (double) sumByTs.get(r.ts));
            sink.put('\n');
        }
        return sink.toString();
    }

    private static void assertParallelPlan(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String operation,
            int workers
    ) throws Exception {
        final String plan = explainBatch(compiler, context, sql);
        final String suffix = " " + workers + " |";
        boolean hasParallelOp = false;
        for (String line : plan.split("\n")) {
            if (line.contains(operation) && line.endsWith(suffix)) {
                hasParallelOp = true;
                break;
            }
        }
        Assert.assertTrue("Expected parallel '" + operation + "' (" + workers + " workers) in plan:\n" + plan, hasParallelOp);
    }

    private static String drainFactory(RecordCursorFactory factory, SqlExecutionContext context) throws Exception {
        try (RecordCursor cursor = factory.getCursor(context)) {
            return printCursor(factory, cursor);
        }
    }

    private static String explainBatch(SqlCompiler compiler, SqlExecutionContext context, String sql) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            return runSql(compiler, context, "EXPLAIN " + sql);
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static String printCursor(RecordCursorFactory factory, RecordCursor cursor) {
        final StringSink sink = new StringSink();
        CursorPrinter.println(cursor, factory.getMetadata(), sink, true, false);
        return sink.toString();
    }

    private static String runSql(SqlCompiler compiler, SqlExecutionContext context, String sql) throws Exception {
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            return drainFactory(factory, context);
        }
    }

    private void assertOomThenRecover(
            CairoEngine engine,
            SqlExecutionContext context,
            RecordCursorFactory factory,
            String sql,
            String expected,
            long limitBytes
    ) throws Exception {
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limitBytes);
        try (
                MemoryTracker tightTracker = engine.getMemoryTrackerProvider().acquire(
                        context.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY
                );
                SqlExecutionContextImpl oomCtx = new SqlExecutionContextImpl(engine, 4)
        ) {
            oomCtx.with(context.getSecurityContext(), null, null, -1, null);
            oomCtx.setQueryEngine(QueryEngine.BATCH);
            oomCtx.setMemoryTracker(tightTracker);
            boolean hasHitOom = false;
            try (RecordCursor cursor = factory.getCursor(oomCtx)) {
                while (cursor.hasNext()) {
                    // consume until limit trips
                }
            } catch (CairoException e) {
                Assert.assertTrue("Expected OOM CairoException for: " + sql + ", got: " + e.getMessage(), e.isOutOfMemory());
                hasHitOom = true;
            }
            Assert.assertTrue("Expected OOM to trigger for: " + sql, hasHitOom);
            Assert.assertEquals("Memory leaked after OOM for: " + sql, 0L, tightTracker.getUsed());
        } finally {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
        }

        // Same factory must succeed cleanly on 4 workers with normal memory.
        withQueryEngine(QueryEngine.BATCH, context, () ->
                TestUtils.assertEquals("after OOM recovery: " + sql, expected, drainFactory(factory, context))
        );
    }

    private void assertOnWorkers(int workers, WorkersRunnable body) throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("cold-path-consolidation", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, body::run, configuration, LOG);
        });
    }

    private record LifeRow(long ts, String k, long v, String txt) {
    }

    private record SegRow(long ts, String a, long n, String b) {
    }

    private record SymRow(long ts, String k, long v, long w) {
    }

    private static final class TestRecordFunction extends RecordFunction implements UnaryFunction, FunctionExtension {
        private final Function arg;
        private final RecordMetadata fields;
        private Record outer;
        private final Record nested = new Record() {
            @Override
            public int getInt(int col) {
                return arg.getInt(outer);
            }
        };

        private TestRecordFunction(Function arg, RecordMetadata fields) {
            this.arg = arg;
            this.fields = fields;
        }

        @Override
        public FunctionExtension extendedOps() {
            return this;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public int getArrayLength() {
            throw new UnsupportedOperationException();
        }

        @Override
        public RecordMetadata getMetadata() {
            return fields;
        }

        @Override
        public Record getRecord(Record rec) {
            outer = rec;
            return nested;
        }

        @Override
        public CharSequence getStrA(Record rec, int arrayIndex) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CharSequence getStrB(Record rec, int arrayIndex) {
            throw new UnsupportedOperationException();
        }

        @Override
        public int getStrLen(Record rec, int arrayIndex) {
            throw new UnsupportedOperationException();
        }
    }

    @FunctionalInterface
    private interface WorkersRunnable {
        void run(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context) throws Exception;
    }
}
