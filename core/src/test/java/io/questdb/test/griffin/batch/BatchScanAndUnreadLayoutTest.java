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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.arr.BorrowedArray;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.CopyDataProgressReporter;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchMapping;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchRecord;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.ColumnarTableSink;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.batch.agg.BatchAggregateCompiler;
import io.questdb.griffin.batch.agg.GroupSpec;
import io.questdb.griffin.batch.agg.PhysicalHashGroupBy;
import io.questdb.griffin.batch.agg.PhysicalHashGroups;
import io.questdb.griffin.batch.expr.NativeBindings;
import io.questdb.griffin.batch.expr.NativeExecutionValues;
import io.questdb.griffin.batch.expr.NativeExpressionLowering;
import io.questdb.griffin.batch.expr.NativeLoweringScope;
import io.questdb.griffin.batch.expr.NativeProgramWriter;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.griffin.batch.window.LiveViewWindowKernels;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8SplitString;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Deterministic regressions for BATCH scan, window, index fetch, explicit IO, and unread-column layout safety:
 * <ul>
 *   <li>{@code ColumnWindow.of} rebuilding when located column types swap across kept-plan runs.</li>
 *   <li>{@code read_parquet()} dictionary-decided filter + {@code ORDER BY} without LIMIT, CTAS/INSERT, and sort payload projections.</li>
 *   <li>Stored window over filtered native table keeping pass-through columns intact.</li>
 *   <li>Kept key-order index scan over Parquet switching key counts, sparse small fetches/LIMITs, bind LIMITs, partition conversion, and distant time ranges.</li>
 *   <li>Coalesced small native partitions after Parquet partitions under a per-query memory limit.</li>
 *   <li>{@code ColumnView.LAYOUT_UNREAD} fail-fast rejection across Java readers, direct operators, and pass-through sparse filter delivery.</li>
 *   <li>Explicit-IO Parquet page-index slicing OOM fallback without duplicate rows.</li>
 * </ul>
 */
public class BatchScanAndUnreadLayoutTest extends AbstractCairoTest {

    private static final SymbolTableSource EMPTY_SYMBOLS = new SymbolTableSource() {
        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return null;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return null;
        }
    };

    @Before
    @Override
    public void setUp() {
        super.setUp();
        inputRoot = root;
    }

    @After
    @Override
    public void tearDown() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_MATERIALIZATION_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
        setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 256L * 1024 * 1024);
        super.tearDown();
    }

    @Test
    public void testBatchIndexFetchSparseSmallReadAndLimit() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 200);
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("idx-fetch-limit", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (engine, compiler, context) -> {
                    engine.execute(
                            """
                                    CREATE TABLE t_idx_fetch (
                                        id LONG,
                                        s SYMBOL INDEX,
                                        payload VARCHAR,
                                        ts TIMESTAMP
                                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                                    """,
                            context
                    );
                    // 20 row groups of 200 rows = 4,000 rows in one partition:
                    // - 'rare0', 'rare1' each appear once per row group (40 rows total across 20 RGs)
                    // - 'hot0', 'hot1' together match 3,600 rows (> 2,048, spanning all 20 RGs)
                    // - 'k0'..'k299' give > 256 distinct keys (uncounted rowBound == -1)
                    engine.execute(
                            """
                                    INSERT INTO t_idx_fetch
                                    SELECT
                                        x,
                                        CASE
                                            WHEN x % 200 = 1 THEN 'rare0'
                                            WHEN x % 200 = 2 THEN 'rare1'
                                            WHEN x % 200 BETWEEN 3 AND 19 THEN 'k' || (x % 300)
                                            WHEN x % 2 = 0 THEN 'hot0'
                                            ELSE 'hot1'
                                        END::SYMBOL,
                                        rpad('p_' || x || '_', 200, 'x')::VARCHAR,
                                        timestamp_sequence('2024-01-01', 1_000_000)
                                    FROM long_sequence(4_000)
                                    """,
                            context
                    );
                    engine.execute("INSERT INTO t_idx_fetch VALUES (4001, 'rare0', 'next_day', '2024-01-02')", context);

                    final QueryEngine prev = context.getQueryEngine();

                    // Compile kept plans while partition 2024-01-01 is still native, execute once,
                    // then convert the partition to Parquet and re-execute the exact same kept plans.
                    final String nativeToPqLimitSql = "SELECT id, s, payload, ts FROM t_idx_fetch WHERE ts IN '2024-01-01' AND s IN ('hot0', 'hot1') ORDER BY s, ts LIMIT 5";
                    final String nativeToPqAllSql = "SELECT id, s, payload, ts FROM t_idx_fetch WHERE ts IN '2024-01-01' AND s IN ('rare0', 'rare1') ORDER BY s, ts";
                    final String nativeToPqBindSql = "SELECT id, s, payload, ts FROM t_idx_fetch WHERE ts IN '2024-01-01' AND s IN ($1, $2) ORDER BY s, ts";
                    context.setQueryEngine(QueryEngine.BATCH);
                    context.getBindVariableService().clear();
                    context.getBindVariableService().setStr(0, "rare0");
                    context.getBindVariableService().setStr(1, "rare1");
                    try (
                            RecordCursorFactory fLimit = compiler.compile(nativeToPqLimitSql, context).getRecordCursorFactory();
                            RecordCursorFactory fAll = compiler.compile(nativeToPqAllSql, context).getRecordCursorFactory();
                            RecordCursorFactory fBind = compiler.compile(nativeToPqBindSql, context).getRecordCursorFactory()
                    ) {
                        context.setQueryEngine(prev);
                        assertKeptFactoryMatchesLegacy(compiler, context, nativeToPqLimitSql, fLimit, "native before convert (LIMIT 5)");
                        assertKeptFactoryMatchesLegacy(compiler, context, nativeToPqAllSql, fAll, "native before convert (all rare)");
                        assertKeptFactoryMatchesLegacy(compiler, context, nativeToPqBindSql, fBind, "native before convert (bind 2 keys)");

                        engine.execute("ALTER TABLE t_idx_fetch CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'", context);

                        assertKeptFactoryMatchesLegacy(compiler, context, nativeToPqLimitSql, fLimit, "parquet after convert (LIMIT 5)");
                        assertKeptFactoryMatchesLegacy(compiler, context, nativeToPqAllSql, fAll, "parquet after convert (all rare)");
                        context.getBindVariableService().setStr(0, "rare0");
                        context.getBindVariableService().setStr(1, "nosuch");
                        assertKeptFactoryMatchesLegacy(compiler, context, nativeToPqBindSql, fBind, "parquet after convert (bind 1 key)");
                    } finally {
                        context.getBindVariableService().clear();
                        context.setQueryEngine(prev);
                    }

                    // 1. Small row count (40 rows <= 2,048): exact rows match LEGACY, no cyclic whole-RG revisit needed.
                    assertMatchesLegacy(
                            compiler,
                            context,
                            "SELECT id, s, payload, ts FROM t_idx_fetch WHERE ts IN '2024-01-01' AND s IN ('rare0', 'rare1') ORDER BY s, ts"
                    );

                    // 2. Large row count (3,600 rows) under LIMIT 5: must decode far fewer than all 20 RGs.
                    final String hotLimit5 = "SELECT id, s, payload, ts FROM t_idx_fetch WHERE ts IN '2024-01-01' AND s IN ('hot0', 'hot1') ORDER BY s, ts LIMIT 5";
                    assertMatchesLegacy(compiler, context, hotLimit5);
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(hotLimit5, context).getRecordCursorFactory()) {
                        final PlanAnalysis metrics;
                        try (BatchMetrics bm = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                            int rows = 0;
                            while (cursor.hasNext()) {
                                Assert.assertNotNull(cursor.getRecord());
                                rows++;
                            }
                            Assert.assertEquals(5, rows);
                            metrics = bm.metrics();
                        }
                        final long decodes = metrics.getMetric(PlanAnalysis.Metric.FETCH_DECODES);
                        Assert.assertTrue("LIMIT 5 should only touch first row group(s), got FETCH_DECODES=" + decodes, decodes > 0 && decodes <= 5);
                    } finally {
                        context.setQueryEngine(prev);
                    }

                    // 3. LIMIT 0 and negative LIMIT -5 in ASC and DESC order.
                    assertMatchesLegacy(
                            compiler,
                            context,
                            "SELECT id, s, payload, ts FROM t_idx_fetch WHERE ts IN '2024-01-01' AND s IN ('hot0', 'hot1') ORDER BY s, ts LIMIT 0"
                    );
                    assertMatchesLegacy(
                            compiler,
                            context,
                            "SELECT id, s, payload, ts FROM t_idx_fetch WHERE ts IN '2024-01-01' AND s IN ('hot0', 'hot1') ORDER BY s, ts LIMIT -5"
                    );
                    assertMatchesLegacy(
                            compiler,
                            context,
                            "SELECT id, s, payload, ts FROM t_idx_fetch WHERE ts IN '2024-01-01' AND s IN ('hot0', 'hot1') ORDER BY s DESC, ts DESC LIMIT -5"
                    );

                    // 4. Bind variable LIMIT $1 on a single kept plan switching across small, zero, large, and negative limits.
                    final String bindLimitSql = "SELECT id, s, payload, ts FROM t_idx_fetch WHERE ts IN '2024-01-01' AND s IN ('hot0', 'hot1') ORDER BY s, ts LIMIT $1";
                    context.setQueryEngine(QueryEngine.BATCH);
                    context.getBindVariableService().clear();
                    context.getBindVariableService().setLong(0, 5);
                    try (RecordCursorFactory factory = compiler.compile(bindLimitSql, context).getRecordCursorFactory()) {
                        for (long lim : new long[]{5L, 0L, 3_000L, -5L, 3L}) {
                            context.getBindVariableService().setLong(0, lim);
                            assertKeptFactoryMatchesLegacy(compiler, context, bindLimitSql, factory, "bind LIMIT " + lim);
                        }
                    } finally {
                        context.getBindVariableService().clear();
                        context.setQueryEngine(prev);
                    }

                    // 5. Large row count (3,600 rows > 2,048) without LIMIT: exact rows and cached row groups (<= 20 decodes).
                    final String hotAll = "SELECT id, s, payload, ts FROM t_idx_fetch WHERE ts IN '2024-01-01' AND s IN ('hot0', 'hot1') ORDER BY s, ts";
                    assertMatchesLegacy(compiler, context, hotAll);
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(hotAll, context).getRecordCursorFactory()) {
                        final PlanAnalysis metrics;
                        try (BatchMetrics bm = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                            int rows = 0;
                            while (cursor.hasNext()) {
                                Assert.assertNotNull(cursor.getRecord());
                                rows++;
                            }
                            Assert.assertTrue("expected > 2048 rows, got " + rows, rows > 2_048);
                            metrics = bm.metrics();
                        }
                        final long decodes = metrics.getMetric(PlanAnalysis.Metric.FETCH_DECODES);
                        Assert.assertTrue("expected cached row-group reuse (<= 20 decodes), got " + decodes, decodes > 0 && decodes <= 20);
                    } finally {
                        context.setQueryEngine(prev);
                    }

                    // 6. All keys (> 256 keys -> uncounted rowBound == -1), with LIMIT 5 and without LIMIT.
                    assertMatchesLegacy(
                            compiler,
                            context,
                            "SELECT id, s, payload, ts FROM t_idx_fetch WHERE ts IN '2024-01-01' ORDER BY s, ts LIMIT 5"
                    );
                    assertMatchesLegacy(
                            compiler,
                            context,
                            "SELECT id, s, payload, ts FROM t_idx_fetch WHERE ts IN '2024-01-01' ORDER BY s, ts"
                    );

                    // 7. LIMIT 5 with a selective non-indexed filter above BatchIndexFetch (exercises targetBatchRows doubling).
                    assertMatchesLegacy(
                            compiler,
                            context,
                            "SELECT id, s, payload, ts FROM t_idx_fetch WHERE ts IN '2024-01-01' AND s IN ('hot0', 'hot1') AND id % 50 = 0 ORDER BY s, ts LIMIT 5"
                    );
                },
                configuration,
                LOG
        ));
    }

    @Test
    public void testCoalescedNativePartitionsAfterParquetUnderMemoryLimit() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        for (int workers : new int[]{1, 4}) {
            assertMemoryLeak(() -> TestUtils.execute(
                    new TestWorkerPool("coalesced-mem-limit", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                    (engine, compiler, context) -> {
                        engine.getBatchTestHooks().setSmallDataShared(workers > 1);
                        // 68 daily partitions (>= 64 so coalescing activates): 64 Parquet + 4 small native.
                        engine.execute(
                                """
                                        CREATE TABLE t_coalesced AS (
                                            SELECT
                                                x,
                                                ('v' || (x % 37))::VARCHAR v,
                                                ('2024-01-01'::TIMESTAMP + ((x - 1) / 40) * 86_400_000_000L + ((x - 1) % 40) * 1_000_000L)::TIMESTAMP ts
                                            FROM long_sequence(68 * 40)
                                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                                        """,
                                context
                        );
                        engine.execute("ALTER TABLE t_coalesced CONVERT PARTITION TO PARQUET WHERE ts < '2024-03-05'", context);

                        final String[] queries = {
                                "SELECT count(), sum(x) FROM t_coalesced WHERE length(v) > 2 AND x % 3 = 1",
                                "SELECT count(), sum(x) FROM t_coalesced WHERE v ILIKE '%v17%'",
                                "SELECT v, count(), sum(x) FROM t_coalesced WHERE length(v) > 2 GROUP BY v ORDER BY v",
                                "SELECT ts, count(), sum(x) FROM t_coalesced WHERE length(v) > 2 SAMPLE BY 1d"
                        };
                        for (long limitBytes : new long[]{64L * 1024 * 1024, 2L * 1024 * 1024 * 1024}) {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limitBytes);
                            try {
                                for (String sql : queries) {
                                    assertMatchesLegacy(compiler, context, sql);
                                }
                            } finally {
                                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                            }
                        }
                        engine.execute("DROP TABLE t_coalesced", context);
                    },
                    configuration,
                    LOG
            ));
        }
    }

    @Test
    public void testColumnWindowRebuildsOnColumnTypeSwapAfterTruncate() throws Exception {
        for (String mode : new String[]{"io", "direct_io"}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
            assertMemoryLeak(() -> TestUtils.execute(
                    new TestWorkerPool("colwin-swap-" + mode, 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                    (engine, compiler, context) -> {
                        // 1. VARCHAR vs STRING width swap across TRUNCATE on a single kept plan.
                        engine.execute(
                                "CREATE TABLE t_swap (k LONG, a VARCHAR, b STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                                context
                        );
                        engine.execute(
                                """
                                        INSERT INTO t_swap
                                        SELECT
                                            x,
                                            rpad('a' || x || '_', 200, 'w')::VARCHAR,
                                            'b' || x,
                                            ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP
                                        FROM long_sequence(12)
                                        """,
                                context
                        );

                        final String[] keptQueries = {
                                "SELECT k, a, b FROM t_swap ORDER BY k DESC LIMIT 5",
                                "SELECT k, a, b FROM t_swap ORDER BY k DESC",
                                "SELECT k, a, b FROM t_swap LATEST ON ts PARTITION BY k"
                        };
                        final RecordCursorFactory[] factories = new RecordCursorFactory[keptQueries.length];
                        final QueryEngine prev = context.getQueryEngine();
                        try {
                            context.setQueryEngine(QueryEngine.BATCH);
                            for (int i = 0; i < keptQueries.length; i++) {
                                factories[i] = compiler.compile(keptQueries[i], context).getRecordCursorFactory();
                            }
                            context.setQueryEngine(prev);

                            // Run 1: wide VARCHAR a, narrow STRING b
                            for (int i = 0; i < keptQueries.length; i++) {
                                assertKeptFactoryMatchesLegacy(compiler, context, keptQueries[i], factories[i], mode + " run1");
                            }

                            // Swap widths: narrow VARCHAR a, wide STRING b -> ColumnWindow must rebuild for STRING
                            engine.execute("TRUNCATE TABLE t_swap", context);
                            engine.execute(
                                    """
                                            INSERT INTO t_swap
                                            SELECT
                                                100 + x,
                                                ('a' || x)::VARCHAR,
                                                rpad('b' || x || '_', 200, 'z'),
                                                ('2024-01-02'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP
                                            FROM long_sequence(12)
                                            """,
                                    context
                            );
                            for (int i = 0; i < keptQueries.length; i++) {
                                assertKeptFactoryMatchesLegacy(compiler, context, keptQueries[i], factories[i], mode + " run2");
                            }

                            // Swap back again on the same kept factories
                            engine.execute("TRUNCATE TABLE t_swap", context);
                            engine.execute(
                                    """
                                            INSERT INTO t_swap
                                            SELECT
                                                200 + x,
                                                rpad('a' || x || '_', 220, 'q')::VARCHAR,
                                                's' || x,
                                                ('2024-01-03'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP
                                            FROM long_sequence(12)
                                            """,
                                    context
                            );
                            for (int i = 0; i < keptQueries.length; i++) {
                                assertKeptFactoryMatchesLegacy(compiler, context, keptQueries[i], factories[i], mode + " run3");
                            }
                        } finally {
                            context.setQueryEngine(prev);
                            for (RecordCursorFactory factory : factories) {
                                Misc.free(factory);
                            }
                        }

                        // 2. DOUBLE[] vs VARCHAR width swap on a single kept plan.
                        engine.execute(
                                "CREATE TABLE t_arr_swap (k LONG, a DOUBLE[], b VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                                context
                        );
                        engine.execute(
                                """
                                        INSERT INTO t_arr_swap
                                        SELECT
                                            x,
                                            ARRAY[x::DOUBLE, x+1.0, x+2.0, x+3.0, x+4.0, x+5.0, x+6.0, x+7.0, x+8.0, x+9.0, x+10.0, x+11.0],
                                            ('v' || x)::VARCHAR,
                                            ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP
                                        FROM long_sequence(12)
                                        """,
                                context
                        );
                        final String arrSql = "SELECT k, a, b FROM t_arr_swap ORDER BY k DESC LIMIT 5";
                        context.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory arrFactory = compiler.compile(arrSql, context).getRecordCursorFactory()) {
                            context.setQueryEngine(prev);
                            assertKeptFactoryMatchesLegacy(compiler, context, arrSql, arrFactory, mode + " arr run1");
                            engine.execute("TRUNCATE TABLE t_arr_swap", context);
                            engine.execute(
                                    """
                                            INSERT INTO t_arr_swap
                                            SELECT
                                                50 + x,
                                                ARRAY[x::DOUBLE],
                                                rpad('long_' || x || '_', 220, 'm')::VARCHAR,
                                                ('2024-01-02'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP
                                            FROM long_sequence(12)
                                            """,
                                    context
                            );
                            assertKeptFactoryMatchesLegacy(compiler, context, arrSql, arrFactory, mode + " arr run2");
                        } finally {
                            context.setQueryEngine(prev);
                        }
                        engine.execute("DROP TABLE t_swap", context);
                        engine.execute("DROP TABLE t_arr_swap", context);
                    },
                    configuration,
                    LOG
            ));
        }
    }

    @Test
    public void testExplicitIoParquetSlicingUnderTightMemoryLimit() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 2_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 1_024);
        setProperty(PropertyKey.CAIRO_PARQUET_PAGE_INDEX_MIN_SLICE_ROWS, 256);
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("pq-slice-oom", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (engine, compiler, context) -> {
                    engine.execute(
                            """
                                    CREATE TABLE t_slice AS (
                                        SELECT
                                            x,
                                            (x % 25)::INT k,
                                            rpad('val_' || x || '_', 64, 'a')::VARCHAR v,
                                            timestamp_sequence('2024-01-01', 1_000_000) ts
                                        FROM long_sequence(6_000)
                                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                                    """,
                            context
                    );
                    final String file = "slice_oom.parquet";
                    exportTableToParquet(engine, "t_slice", file, 2_000, 1_024, ParquetCompression.COMPRESSION_SNAPPY);
                    engine.execute("ALTER TABLE t_slice CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01'", context);

                    final String tableSql = "SELECT count(), sum(x) FROM t_slice WHERE k = 7";
                    final String fileSql = "SELECT count(), sum(x) FROM read_parquet('" + file + "') WHERE k = 7";
                    final String expectedTable = printLegacy(compiler, context, tableSql);
                    final String expectedFile = printLegacy(compiler, context, fileSql);

                    final QueryEngine prev = context.getQueryEngine();

                    // At 4 MiB, both table and read_parquet queries must succeed with exact results (no OOM swallowing).
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L * 1024 * 1024);
                    try {
                        assertBatchMatchesExact(compiler, context, tableSql, expectedTable);
                        assertBatchMatchesExact(compiler, context, fileSql, expectedFile);
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        context.setQueryEngine(prev);
                    }

                    // Under tighter limits, any succeeding run (including page-index OOM fallback) must produce exact results
                    // without duplicate rows, and at least one tight limit must complete successfully for both paths.
                    int tableSuccesses = 0;
                    int fileSuccesses = 0;
                    for (long limit : new long[]{128L * 1024, 256L * 1024, 512L * 1024, 1024L * 1024, 2L * 1024 * 1024}) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                        try {
                            if (runBatchOrOomMatches(compiler, context, tableSql, expectedTable)) {
                                tableSuccesses++;
                            }
                            if (runBatchOrOomMatches(compiler, context, fileSql, expectedFile)) {
                                fileSuccesses++;
                            }
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                            context.setQueryEngine(prev);
                        }
                    }
                    Assert.assertTrue("expected at least one tight-limit table scan to succeed without duplicate rows", tableSuccesses > 0);
                    Assert.assertTrue("expected at least one tight-limit read_parquet scan to succeed without duplicate rows", fileSuccesses > 0);
                },
                configuration,
                LOG
        ));
    }

    @Test
    public void testKeptPlanKeyOrderParquetBindSwitchAndLateRows() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 64);
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("key-order-bind", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (engine, compiler, context) -> {
                    engine.execute(
                            """
                                    CREATE TABLE t_key_order (
                                        x LONG,
                                        s SYMBOL INDEX,
                                        payload VARCHAR,
                                        ts TIMESTAMP
                                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                                    """,
                            context
                    );
                    // 4,000 rows spanning 4,000 seconds in 2024-01-01 so distant time ranges are > 1,024 rows apart.
                    engine.execute(
                            """
                                    INSERT INTO t_key_order
                                    SELECT
                                        x,
                                        ('s' || (x % 4))::SYMBOL,
                                        ('p_' || x)::VARCHAR,
                                        timestamp_sequence('2024-01-01', 1_000_000)
                                    FROM long_sequence(4_000)
                                    """,
                            context
                    );
                    engine.execute("INSERT INTO t_key_order VALUES (4001, 's0', 'day2', '2024-01-02')", context);
                    engine.execute("ALTER TABLE t_key_order CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'", context);

                    // 1. Kept plan with binds switching 2 keys -> 1 key -> duplicate -> 2 keys -> 0 keys -> 1 key.
                    final String bindSql = "SELECT x, ts, s, payload FROM t_key_order WHERE ts IN '2024-01-01' AND s IN ($1, $2) ORDER BY s, ts";
                    final String[][] pairs = {
                            {"s0", "s1"},
                            {"s2", "nosuch"},
                            {"s1", "s1"},
                            {"s0", "s3"},
                            {"nosuch1", "nosuch2"},
                            {"s3", "nosuch"}
                    };
                    final QueryEngine prev = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    context.getBindVariableService().clear();
                    context.getBindVariableService().setStr(0, "s0");
                    context.getBindVariableService().setStr(1, "s1");
                    try (RecordCursorFactory factory = compiler.compile(bindSql, context).getRecordCursorFactory()) {
                        for (int i = 0; i < pairs.length; i++) {
                            context.getBindVariableService().setStr(0, pairs[i][0]);
                            context.getBindVariableService().setStr(1, pairs[i][1]);
                            final String expected = printLegacy(compiler, context, bindSql);
                            context.setQueryEngine(QueryEngine.BATCH);
                            final StringSink actual = new StringSink();
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                CursorPrinter.println(cursor, factory.getMetadata(), actual, false, false);
                            }
                            TestUtils.assertEquals("bind pair " + i + " (" + pairs[i][0] + "," + pairs[i][1] + ")", expected, actual);
                        }
                    } finally {
                        context.getBindVariableService().clear();
                        context.setQueryEngine(prev);
                    }

                    // 2. Distant time ranges (gap > 1,024 rows within one Parquet partition) in ASC and DESC.
                    final String[] rangeQueries = {
                            "SELECT x, s, payload, ts FROM t_key_order WHERE s IN ('s0', 's2') AND (ts BETWEEN '2024-01-01T00:00:00' AND '2024-01-01T00:00:15' OR ts BETWEEN '2024-01-01T01:06:20' AND '2024-01-01T01:06:40') ORDER BY s, ts",
                            "SELECT x, s, payload, ts FROM t_key_order WHERE s IN ('s0', 's2') AND (ts BETWEEN '2024-01-01T00:00:00' AND '2024-01-01T00:00:15' OR ts BETWEEN '2024-01-01T01:06:20' AND '2024-01-01T01:06:40') ORDER BY s DESC, ts DESC",
                            "SELECT x, s, payload, ts FROM t_key_order WHERE s IN ('s1', 's3') AND (ts BETWEEN '2024-01-01T00:00:00' AND '2024-01-01T00:00:15' OR ts BETWEEN '2024-01-01T01:06:20' AND '2024-01-01T01:06:40') ORDER BY s, ts DESC",
                            "SELECT x, s, payload, ts FROM t_key_order WHERE s IN ('s1', 's3') AND (ts BETWEEN '2024-01-01T00:00:00' AND '2024-01-01T00:00:15' OR ts BETWEEN '2024-01-01T01:06:20' AND '2024-01-01T01:06:40') ORDER BY s DESC, ts"
                    };
                    for (String q : rangeQueries) {
                        assertMatchesLegacy(compiler, context, q);
                    }

                    // 3. Indexed SYMBOL column added AFTER Parquet conversion (NULL key runs in ASC & DESC).
                    engine.execute("ALTER TABLE t_key_order ADD COLUMN s_late SYMBOL INDEX", context);
                    engine.execute("INSERT INTO t_key_order VALUES (5001, 's0', 'late_a', '2024-01-02T01:00:00', 'LA')", context);
                    engine.execute("INSERT INTO t_key_order VALUES (5002, 's1', 'late_b', '2024-01-02T01:00:01', 'LB')", context);
                    engine.execute("INSERT INTO t_key_order VALUES (5003, 's2', 'late_n', '2024-01-02T01:00:02', NULL)", context);
                    assertMatchesLegacy(compiler, context, "SELECT x, s_late, payload FROM t_key_order WHERE ts IN '2024-01-01' AND s_late IN (NULL, 'LA') ORDER BY s_late, ts");
                    assertMatchesLegacy(compiler, context, "SELECT x, s_late, payload FROM t_key_order WHERE ts IN '2024-01-01' AND s_late IN (NULL, 'LA') ORDER BY s_late DESC, ts DESC");
                    assertMatchesLegacy(compiler, context, "SELECT x, s_late, payload FROM t_key_order WHERE ts IN '2024-01-02' ORDER BY s_late, ts");
                    assertMatchesLegacy(compiler, context, "SELECT x, s_late, payload FROM t_key_order WHERE ts IN '2024-01-02' ORDER BY s_late DESC, ts DESC");

                    // 4. Kept plan across late rows inserted into the partition between two runs.
                    final String lateRowSql = "SELECT x, s, payload FROM t_key_order WHERE ts IN '2024-01-01' AND s IN ('s0', 's1') ORDER BY s, ts";
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(lateRowSql, context).getRecordCursorFactory()) {
                        context.setQueryEngine(prev);
                        assertKeptFactoryMatchesLegacy(compiler, context, lateRowSql, factory, "before late insert");
                        engine.execute("INSERT INTO t_key_order VALUES (9999, 's0', 'late_row', '2024-01-01T00:00:05.500000Z', 'LA')", context);
                        assertKeptFactoryMatchesLegacy(compiler, context, lateRowSql, factory, "after late insert");
                    } finally {
                        context.setQueryEngine(prev);
                    }
                },
                configuration,
                LOG
        ));
    }

    @Test
    public void testReadParquetDictFilterOrderByWithoutLimit() throws Exception {
        for (String mode : new String[]{"mmap", "io", "direct_io"}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
            for (int workers : new int[]{1, 4}) {
                assertMemoryLeak(() -> TestUtils.execute(
                        new TestWorkerPool("pq-dict-order-" + mode, workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                        (engine, compiler, context) -> {
                            engine.execute(
                                    """
                                            CREATE TABLE src_dict_order (
                                                x LONG,
                                                v LONG PARQUET(RLE_DICTIONARY),
                                                vi INT PARQUET(RLE_DICTIONARY),
                                                vs SHORT PARQUET(RLE_DICTIONARY),
                                                vb BYTE PARQUET(RLE_DICTIONARY),
                                                vd DOUBLE PARQUET(RLE_DICTIONARY),
                                                ts TIMESTAMP
                                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                                            """,
                                    context
                            );
                            engine.execute(
                                    """
                                            INSERT INTO src_dict_order
                                            SELECT
                                                x,
                                                CASE WHEN x % 17 = 0 THEN NULL ELSE (x % 10)::LONG END,
                                                (x % 5)::INT,
                                                (x % 4)::SHORT,
                                                (x % 3)::BYTE,
                                                (x % 7)::DOUBLE,
                                                timestamp_sequence('2024-01-01', 1_000_000)
                                            FROM long_sequence(5_000)
                                            """,
                                    context
                            );
                            final String file = "dict_order_" + mode + "_" + workers + ".parquet";
                            exportTableToParquet(engine, "src_dict_order", file, 1_000, 4_096, ParquetCompression.COMPRESSION_SNAPPY);

                            final String[] queries = {
                                    "SELECT x, v FROM read_parquet('" + file + "') WHERE v = 8 ORDER BY x DESC",
                                    "SELECT x, v, vi, vs, vb, vd FROM read_parquet('" + file + "') WHERE v <> 3 AND vs = 2 AND vb = 1 ORDER BY x DESC",
                                    "SELECT x, v FROM read_parquet('" + file + "') WHERE v IN (2, 8) ORDER BY x ASC",
                                    "SELECT x, v FROM read_parquet('" + file + "') WHERE v > 6 ORDER BY x DESC",
                                    "SELECT x, v FROM read_parquet('" + file + "') WHERE v IS NOT NULL ORDER BY x DESC",
                                    // ORDER BY volatile/constant expression with dictionary-decided filter column
                                    "SELECT v FROM read_parquet('" + file + "') WHERE v = 8 ORDER BY now()",
                                    // Computed projection above Sort where filter column v is unread by projection
                                    "SELECT x, x + 1 AS xp FROM read_parquet('" + file + "') WHERE v = 8 ORDER BY x DESC",
                                    "SELECT x, x + 1 AS xp FROM read_parquet('" + file + "') WHERE v = 8 ORDER BY x DESC LIMIT 5",
                                    // Subquery & UNION ALL
                                    "SELECT x, v FROM (SELECT x, v FROM read_parquet('" + file + "') WHERE v = 8 ORDER BY x DESC) UNION ALL SELECT x, v FROM (SELECT x, v FROM read_parquet('" + file + "') WHERE v = 2 ORDER BY x DESC)"
                            };
                            for (String sql : queries) {
                                assertMatchesLegacy(compiler, context, sql);
                            }

                            // CTAS and INSERT INTO must store non-NULL v values matching LEGACY.
                            final String expectedCtas = printLegacy(
                                    compiler,
                                    context,
                                    "SELECT x, v FROM read_parquet('" + file + "') WHERE v = 8 ORDER BY x DESC"
                            );
                            final QueryEngine prev = context.getQueryEngine();
                            context.setQueryEngine(QueryEngine.BATCH);
                            try {
                                engine.execute(
                                        "CREATE TABLE ctas_dict_order AS (SELECT x, v FROM read_parquet('" + file + "') WHERE v = 8 ORDER BY x DESC)",
                                        context
                                );
                                engine.execute("CREATE TABLE ins_dict_order (x LONG, v LONG)", context);
                                engine.execute(
                                        "INSERT INTO ins_dict_order SELECT x, v FROM read_parquet('" + file + "') WHERE v = 8 ORDER BY x DESC",
                                        context
                                );
                            } finally {
                                context.setQueryEngine(prev);
                            }
                            TestUtils.assertEquals("CTAS " + mode, expectedCtas, printLegacy(compiler, context, "SELECT x, v FROM ctas_dict_order"));
                            TestUtils.assertEquals("INSERT " + mode, expectedCtas, printLegacy(compiler, context, "SELECT x, v FROM ins_dict_order"));
                            engine.execute("DROP TABLE src_dict_order", context);
                            engine.execute("DROP TABLE ctas_dict_order", context);
                            engine.execute("DROP TABLE ins_dict_order", context);
                        },
                        configuration,
                        LOG
                ));
            }
        }
    }

    @Test
    public void testSparseFilterParallelWindowCopierWithUnreadPassThrough() throws Exception {
        for (String mode : new String[]{"mmap", "io"}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4_096);
            assertMemoryLeak(() -> TestUtils.execute(
                    new TestWorkerPool("sparse-win-copier-" + mode, 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                    (engine, compiler, context) -> {
                        engine.getBatchTestHooks().setSmallDataShared(true);
                        // 40,000 rows in Parquet: dict_col='a' & x % 50 = 1 selects ~2% (<= 5% selectivity, >= 16 rows/batch),
                        // driving LAYOUT_UNREAD pass-through columns through NativeRun (ofPicked) and parallel WindowCopier.
                        engine.execute(
                                """
                                        CREATE TABLE t_sparse_pq (
                                            x LONG,
                                            dict_col VARCHAR PARQUET(RLE_DICTIONARY),
                                            unused_str VARCHAR,
                                            ts TIMESTAMP
                                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                                        """,
                                context
                        );
                        engine.execute(
                                """
                                        INSERT INTO t_sparse_pq
                                        SELECT
                                            x,
                                            CASE WHEN x % 2 = 0 THEN 'b' ELSE 'a' END::VARCHAR,
                                            rpad('unused_' || x || '_', 48, 'u')::VARCHAR,
                                            timestamp_sequence('2024-01-01', 1_000_000)
                                        FROM long_sequence(40_000)
                                        """,
                                context
                        );
                        engine.execute("INSERT INTO t_sparse_pq VALUES (40001, 'a', 'day2', '2024-01-02')", context);
                        engine.execute("ALTER TABLE t_sparse_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'", context);

                        final String[] queries = {
                                "SELECT sum(x) FROM t_sparse_pq WHERE dict_col = 'a' AND x % 50 = 1",
                                "SELECT count(), sum(x) FROM t_sparse_pq WHERE dict_col = 'a' AND x % 50 = 1",
                                "SELECT x, ts FROM t_sparse_pq WHERE dict_col = 'a' AND x % 50 = 1 ORDER BY x",
                                "SELECT x, dict_col FROM t_sparse_pq WHERE dict_col = 'a' AND x % 50 = 1 ORDER BY x",
                                "SELECT x, sum(x) OVER (ORDER BY ts) FROM t_sparse_pq WHERE dict_col = 'a' AND x % 50 = 1 ORDER BY x"
                        };
                        for (String sql : queries) {
                            assertMatchesLegacy(compiler, context, sql);
                        }
                        engine.execute("DROP TABLE t_sparse_pq", context);
                    },
                    configuration,
                    LOG
            ));
        }
    }

    @Test
    public void testUnreadColumnLayoutRejectedByDirectConsumers() throws Exception {
        assertMemoryLeak(() -> {
            // 1. ColumnarTableSink (non-WAL TableWriter + WAL WalWriter) rejects unread payload and timestamp columns.
            execute("CREATE TABLE t_sink_nowal (k LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE t_sink_wal (k LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final long tsMem = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            final long valMem = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            try {
                Unsafe.putLong(tsMem, 1_000_000L);
                Unsafe.putLong(valMem, 42L);
                try (TableWriter writer = getWriter("t_sink_nowal")) {
                    // Unread value column, valid timestamp
                    try (BatchView batch = new BatchView(2)) {
                        batch.getColumn(0).ofUnread();
                        batch.getColumn(1).of(ColumnView.LAYOUT_FIXED, tsMem, Long.BYTES, 0, 0, null);
                        batch.getColumn(1).mapIdentity(0);
                        batch.setRowCount(1);
                        assertThrowsUnread(() -> copySingleBatchToSink(writer, batch));
                    }
                    // Valid value column, unread timestamp
                    try (BatchView batch = new BatchView(2)) {
                        batch.getColumn(0).of(ColumnView.LAYOUT_FIXED, valMem, Long.BYTES, 0, 0, null);
                        batch.getColumn(0).mapIdentity(0);
                        batch.getColumn(1).ofUnread();
                        batch.setRowCount(1);
                        assertThrowsUnread(() -> copySingleBatchToSink(writer, batch));
                    }
                }
                try (WalWriter walWriter = engine.getWalWriter(engine.verifyTableName("t_sink_wal"))) {
                    try (BatchView batch = new BatchView(2)) {
                        batch.getColumn(0).ofUnread();
                        batch.getColumn(1).of(ColumnView.LAYOUT_FIXED, tsMem, Long.BYTES, 0, 0, null);
                        batch.getColumn(1).mapIdentity(0);
                        batch.setRowCount(1);
                        assertThrowsUnread(() -> copySingleBatchToSink(walWriter, batch));
                    }
                }
            } finally {
                Unsafe.free(valMem, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(tsMem, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            }

            final FunctionResolver resolver = new FunctionResolver(configuration, engine.getFunctionFactoryCache());
            final FunctionInstantiator instantiator = new FunctionInstantiator(null, resolver, 0);
            final ExecutionScope scope = new ExecutionScope(1, null, instantiator, null, sqlExecutionContext, new ObjList<>(), new ObjList<>());
            final TableToken dummyToken = new TableToken("dummy", "dummy", null, 1, false, false, false);

            // 2. CountDistinctSymbol rejects an unread SYMBOL column.
            {
                final ScanPlan scan = new ScanPlan().of(dummyToken, 0, 0);
                scan.getOutput().add(0, "s", ColumnType.SYMBOL, true);
                scan.getOutput().setSymbolTableStatic(0, true);
                final GenericRecordMetadata base = new GenericRecordMetadata();
                base.add(new TableColumnMetadata("s", ColumnType.SYMBOL, IndexType.NONE, 0, true, null));

                final ObjList<Function> probes = new ObjList<>(1);
                probes.add(FunctionResolver.createColumn(0, 0, ColumnType.SYMBOL, false));
                final IntList positions = new IntList(1);
                positions.add(0);
                final FunctionFactoryDescriptor overload = resolver.selectOverload("count_distinct", 0, probes, positions, sqlExecutionContext);
                final ObjList<BoundExpression> args = new ObjList<>(1);
                args.add(new ColumnExpression().of(0, ColumnType.SYMBOL, 0));
                final FunctionExpression call = new FunctionExpression().of(overload, args, positions, ColumnType.LONG, 0, 0);

                final AggregatePlan agg = new AggregatePlan().of(scan, 0);
                agg.getAggregates().add(call);
                agg.getOutput().add(1, "cnt", ColumnType.LONG, true);
                final GroupSpec spec = GroupSpec.of(agg, base);
                Assert.assertTrue("expected CountDistinctSymbol fast path", BatchAggregateCompiler.isSymbolDistinctCountOnly(agg));

                try (
                        PhysicalHashGroupBy physical = new PhysicalHashGroupBy(new PhysicalHashGroups(spec), null);
                        BatchOperator op = physical.newInstance(scope, 0);
                        BatchView in = new BatchView(1);
                        BatchView out = new BatchView(1)
                ) {
                    try (BatchOpen open = new BatchOpen(sqlExecutionContext)) {
                        op.beginOpen(EMPTY_SYMBOLS, 1, open);
                        open.finish();
                    }
                    in.getColumn(0).ofUnread();
                    in.setRowCount(1);
                    assertThrowsUnread(() -> op.execute(in, out));
                }
            }

            // 3. TimestampEndpoints rejects an unread designated TIMESTAMP column.
            {
                final ScanPlan scan = new ScanPlan().of(dummyToken, 0, 0);
                scan.getOutput().add(0, "ts", ColumnType.TIMESTAMP_MICRO, true);
                scan.getOutput().setTimestampIndex(0);
                scan.getSourceColumnIndexes().add(0);
                scan.getStorageOrder().ofDesignatedTimestamp(0);
                scan.setNativeTimestamp(0, ColumnType.TIMESTAMP_MICRO, 0);
                scan.setScanDirection(SortDirection.ASCENDING);
                scan.setAccessPath(ScanPlan.AccessPath.PAGE_FRAMES, null);
                final GenericRecordMetadata base = new GenericRecordMetadata();
                base.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP_MICRO));
                base.setTimestampIndex(0);

                final ObjList<Function> probes = new ObjList<>(1);
                probes.add(FunctionResolver.createColumn(0, 0, ColumnType.TIMESTAMP_MICRO, false));
                final IntList positions = new IntList(1);
                positions.add(0);
                final FunctionFactoryDescriptor overload = resolver.selectOverload("min", 0, probes, positions, sqlExecutionContext);
                final ObjList<BoundExpression> args = new ObjList<>(1);
                args.add(new ColumnExpression().of(0, ColumnType.TIMESTAMP_MICRO, 0));
                final FunctionExpression call = new FunctionExpression().of(overload, args, positions, ColumnType.TIMESTAMP_MICRO, 0, 0);

                final AggregatePlan agg = new AggregatePlan().of(scan, 0);
                agg.getAggregates().add(call);
                agg.getOutput().add(1, "min_ts", ColumnType.TIMESTAMP_MICRO, true);
                final GroupSpec spec = GroupSpec.of(agg, base);
                Assert.assertTrue("expected TimestampEndpoints fast path", BatchAggregateCompiler.isTimestampEndpointOnly(agg));

                try (
                        PhysicalHashGroupBy physical = new PhysicalHashGroupBy(new PhysicalHashGroups(spec), null);
                        BatchOperator op = physical.newInstance(scope, 0);
                        BatchView in = new BatchView(1);
                        BatchView out = new BatchView(1)
                ) {
                    try (BatchOpen open = new BatchOpen(sqlExecutionContext)) {
                        op.beginOpen(EMPTY_SYMBOLS, -1, open);
                        open.finish();
                    }
                    in.getColumn(0).ofUnread();
                    in.setRowCount(1);
                    assertThrowsUnread(() -> op.execute(in, out));
                }
            }

            // 4. WindowPeerKeys (fixed LONG store & isPeer, plus SYMBOL symbolKey) and LiveViewWindowKernels / AggregateArguments.
            {
                final ScanPlan scan = new ScanPlan().of(dummyToken, 0, 0);
                scan.getOutput().add(0, "k", ColumnType.LONG, true);
                scan.getOutput().add(1, "s", ColumnType.SYMBOL, true);
                scan.getOutput().add(2, "ts", ColumnType.TIMESTAMP_MICRO, true);
                scan.getOutput().setTimestampIndex(2);
                final GenericRecordMetadata base = new GenericRecordMetadata();
                base.add(new TableColumnMetadata("k", ColumnType.LONG));
                base.add(new TableColumnMetadata("s", ColumnType.SYMBOL, IndexType.NONE, 0, true, null));
                base.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP_MICRO));
                base.setTimestampIndex(2);

                final ObjList<Function> noArgs = new ObjList<>(0);
                final IntList noPos = new IntList(0);
                final FunctionFactoryDescriptor rankOverload = resolver.selectOverload("rank", 0, noArgs, noPos, sqlExecutionContext);

                // 4a. rank() OVER (ORDER BY k) -> exercises WindowPeerKeys.store() and WindowPeerKeys.isPeer() on fixed LONG
                final WindowPlan longRankPlan = new WindowPlan().of(scan, 0);
                longRankPlan.getOutput().copyFrom(scan.getOutput());
                final WindowSpec longSpec = new WindowSpec().ofUnboundedFrame();
                longSpec.addOrderBy(0, SortDirection.ASCENDING, "k", 0);
                longRankPlan.getFunctions().add(new FunctionExpression().of(rankOverload, new ObjList<>(0), noPos, ColumnType.LONG, 0, 0));
                longRankPlan.getSpecs().add(longSpec);
                longRankPlan.getFunctionColumnIds().add(10);
                longRankPlan.getOutput().add(10, "r", ColumnType.LONG, true);

                try (LiveViewWindowKernels kernels = LiveViewWindowKernels.compile(configuration, longRankPlan, base, scope)) {
                    kernels.open(EMPTY_SYMBOLS, sqlExecutionContext);
                    final int stateBytes = Math.max(64, kernels.getStateSize(0));
                    final long stateMem = Unsafe.malloc(stateBytes, MemoryTag.NATIVE_DEFAULT);
                    final long statesPtr = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                    final long outMem = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                    final long keyMem = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                    try (BatchView batch = new BatchView(3)) {
                        Unsafe.putLong(statesPtr, stateMem);
                        Unsafe.putLong(keyMem, 7L);

                        // First row unread -> WindowPeerKeys.store() throws fail-fast
                        kernels.initialize(0, stateMem);
                        batch.getColumn(0).ofUnread();
                        batch.getColumn(1).ofAbsent();
                        batch.getColumn(2).ofAbsent();
                        batch.setRowCount(1);
                        kernels.prepare(batch, 0, 1);
                        assertThrowsUnread(() -> kernels.stream(0, 0, 1, statesPtr, outMem, 0, null));

                        // Seed valid row 0, then pass unread row -> WindowPeerKeys.isPeer() throws fail-fast
                        kernels.initialize(0, stateMem);
                        batch.getColumn(0).of(ColumnView.LAYOUT_FIXED, keyMem, Long.BYTES, 0, 0, null);
                        batch.getColumn(0).mapIdentity(0);
                        kernels.prepare(batch, 0, 1);
                        Assert.assertEquals(1, kernels.stream(0, 0, 1, statesPtr, outMem, 0, null));
                        Assert.assertEquals(1L, Unsafe.getLong(outMem));

                        batch.getColumn(0).ofUnread();
                        kernels.prepare(batch, 0, 1);
                        assertThrowsUnread(() -> kernels.stream(0, 0, 1, statesPtr, outMem, 0, null));
                    } finally {
                        kernels.release(null);
                        Unsafe.free(keyMem, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                        Unsafe.free(outMem, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                        Unsafe.free(statesPtr, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                        Unsafe.free(stateMem, stateBytes, MemoryTag.NATIVE_DEFAULT);
                    }
                }

                // 4b. rank() OVER (ORDER BY s) -> exercises WindowPeerKeys.symbolKey() on SYMBOL
                final WindowPlan symRankPlan = new WindowPlan().of(scan, 0);
                symRankPlan.getOutput().copyFrom(scan.getOutput());
                final WindowSpec symSpec = new WindowSpec().ofUnboundedFrame();
                symSpec.addOrderBy(1, SortDirection.ASCENDING, "s", 0);
                symRankPlan.getFunctions().add(new FunctionExpression().of(rankOverload, new ObjList<>(0), noPos, ColumnType.LONG, 0, 0));
                symRankPlan.getSpecs().add(symSpec);
                symRankPlan.getFunctionColumnIds().add(11);
                symRankPlan.getOutput().add(11, "rs", ColumnType.LONG, true);

                try (LiveViewWindowKernels kernels = LiveViewWindowKernels.compile(configuration, symRankPlan, base, scope)) {
                    kernels.open(EMPTY_SYMBOLS, sqlExecutionContext);
                    final int stateBytes = Math.max(64, kernels.getStateSize(0));
                    final long stateMem = Unsafe.malloc(stateBytes, MemoryTag.NATIVE_DEFAULT);
                    final long statesPtr = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                    final long outMem = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                    try (BatchView batch = new BatchView(3)) {
                        Unsafe.putLong(statesPtr, stateMem);
                        kernels.initialize(0, stateMem);
                        batch.getColumn(0).ofAbsent();
                        batch.getColumn(1).ofUnread();
                        batch.getColumn(2).ofAbsent();
                        batch.setRowCount(1);
                        kernels.prepare(batch, 0, 1);
                        assertThrowsUnread(() -> kernels.stream(0, 0, 1, statesPtr, outMem, 0, null));
                    } finally {
                        kernels.release(null);
                        Unsafe.free(outMem, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                        Unsafe.free(statesPtr, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                        Unsafe.free(stateMem, stateBytes, MemoryTag.NATIVE_DEFAULT);
                    }
                }

                // 4c. first_value(k) OVER (ORDER BY ts RANGE BETWEEN 1s PRECEDING AND CURRENT ROW) -> AggregateArguments + LiveViewWindowKernels ts guard
                final ObjList<Function> fvProbes = new ObjList<>(1);
                fvProbes.add(FunctionResolver.createColumn(0, 0, ColumnType.LONG, false));
                final IntList fvPos = new IntList(1);
                fvPos.add(0);
                final FunctionFactoryDescriptor fvOverload = resolver.selectOverload("first_value", 0, fvProbes, fvPos, sqlExecutionContext);
                final ObjList<BoundExpression> fvArgs = new ObjList<>(1);
                fvArgs.add(new ColumnExpression().of(0, ColumnType.LONG, 0));

                final WindowPlan rangeFvPlan = new WindowPlan().of(scan, 0);
                rangeFvPlan.getOutput().copyFrom(scan.getOutput());
                final WindowSpec rangeSpec = new WindowSpec().ofUnboundedFrame();
                rangeSpec.addOrderBy(2, SortDirection.ASCENDING, "ts", 0);
                rangeSpec.setLegacyRangeBounds(-1_000_000L, WindowSpec.BOUND_PRECEDING, 0L, WindowSpec.BOUND_CURRENT_ROW);
                rangeFvPlan.getFunctions().add(new FunctionExpression().of(fvOverload, fvArgs, fvPos, ColumnType.LONG, 0, 0));
                rangeFvPlan.getSpecs().add(rangeSpec);
                rangeFvPlan.getFunctionColumnIds().add(12);
                rangeFvPlan.getOutput().add(12, "fv", ColumnType.LONG, true);

                try (LiveViewWindowKernels kernels = LiveViewWindowKernels.compile(configuration, rangeFvPlan, base, scope)) {
                    kernels.open(EMPTY_SYMBOLS, sqlExecutionContext);
                    final long valMem2 = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                    try (BatchView batch = new BatchView(3)) {
                        Unsafe.putLong(valMem2, 10L);
                        // Unread argument k -> AggregateArguments rejects fail-fast
                        batch.getColumn(0).ofUnread();
                        batch.getColumn(1).ofAbsent();
                        batch.getColumn(2).of(ColumnView.LAYOUT_FIXED, valMem2, Long.BYTES, 0, 0, null);
                        batch.getColumn(2).mapIdentity(0);
                        batch.setRowCount(1);
                        assertThrowsUnread(() -> kernels.prepare(batch, 0, 1));

                        // Valid argument k, unread timestamp ts -> LiveViewWindowKernels rejects fail-fast
                        batch.getColumn(0).of(ColumnView.LAYOUT_FIXED, valMem2, Long.BYTES, 0, 0, null);
                        batch.getColumn(0).mapIdentity(0);
                        batch.getColumn(2).ofUnread();
                        assertThrowsUnread(() -> kernels.prepare(batch, 0, 1));
                    } finally {
                        kernels.release(null);
                        Unsafe.free(valMem2, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                    }
                }
            }

            // 5. NativeExecutionValues.describeField rejects unread records column AND unread nested field column.
            {
                final OutputSchema fieldSchema = new OutputSchema();
                fieldSchema.add(0, "f", ColumnType.INT, true);
                final OutputSchema inputSchema = new OutputSchema();
                inputSchema.add(0, "rec", ColumnType.RECORD, fieldSchema, true);

                final IntList positions = new IntList(2);
                positions.add(0);
                positions.add(0);
                final ObjList<FunctionFactoryDescriptor> dotOverloads = engine.getFunctionFactoryCache().getOverloadList(".");
                FunctionFactoryDescriptor deref = null;
                for (int i = 0, n = dotOverloads.size(); i < n; i++) {
                    final FunctionFactoryDescriptor d = dotOverloads.getQuick(i);
                    if (d.getScalarLowering() == ScalarLowering.Operation.RECORD_FIELD) {
                        deref = d;
                        break;
                    }
                }
                Assert.assertNotNull("expected RECORD_FIELD overload for '.'", deref);
                final ObjList<BoundExpression> args = new ObjList<>(2);
                args.add(new ColumnExpression().of(0, ColumnType.RECORD, 0));
                args.add(new ConstantExpression().ofString("f", 0));
                final FunctionExpression expr = new FunctionExpression().of(deref, args, positions, ColumnType.INT, 0, 0);

                final NativeBindings bindings = new NativeBindings();
                try (NativeProgramWriter writer = new NativeProgramWriter()) {
                    final NativeLoweringScope loweringScope = new NativeLoweringScope(inputSchema, writer, bindings, instantiator, sqlExecutionContext);
                    NativeExpressionLowering.lower(expr, loweringScope);
                }
                Assert.assertEquals(1, bindings.getFieldCount());

                final long desc = Unsafe.malloc(NativeExpressions.COLUMN_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
                final long recIdx = Unsafe.malloc(Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                try (
                        NativeExecutionValues values = new NativeExecutionValues(bindings, instantiator, inputSchema, sqlExecutionContext);
                        BatchView recordFields = new BatchView(1)
                ) {
                    values.open(EMPTY_SYMBOLS, sqlExecutionContext);
                    Unsafe.putInt(recIdx, 0);

                    // 5a. Unread outer records column
                    final ColumnView unreadRecords = new ColumnView();
                    unreadRecords.ofUnread();
                    assertThrowsUnread(() -> values.describeField(0, unreadRecords, 1, desc));

                    // 5b. Valid outer records column whose nested INT field column is LAYOUT_UNREAD
                    recordFields.getColumn(0).ofUnread();
                    recordFields.setRowCount(1);
                    final ColumnView validRecordsUnreadField = new ColumnView();
                    validRecordsUnreadField.of(ColumnView.LAYOUT_FIXED, recIdx, Integer.BYTES, 0, 0, null);
                    validRecordsUnreadField.mapIdentity(0);
                    validRecordsUnreadField.setRecords(recordFields, null);
                    assertThrowsUnread(() -> values.describeField(0, validRecordsUnreadField, 1, desc));
                } finally {
                    Unsafe.free(recIdx, Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
                    Unsafe.free(desc, NativeExpressions.COLUMN_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
                }
            }
        });
    }

    @Test
    public void testUnreadColumnLayoutRejectedFailFast() throws Exception {
        assertMemoryLeak(() -> {
            final ColumnView unread = new ColumnView();
            unread.ofUnread();
            Assert.assertEquals(ColumnView.LAYOUT_UNREAD, unread.getLayout());
            Assert.assertTrue(unread.isUnread());
            Assert.assertTrue(unread.isConstant());
            Assert.assertEquals(0, unread.getIdentityStep());
            Assert.assertEquals(0L, unread.getIndexAddress());
            Assert.assertTrue(unread.canRetain());

            assertThrowsUnread(() -> unread.fixedAddress(0, 3));
            assertThrowsUnread(() -> unread.arrayAt(0, ColumnType.encodeArrayType(ColumnType.DOUBLE, 1), new BorrowedArray()));
            assertThrowsUnread(() -> unread.variableAddress(0));
            assertThrowsUnread(() -> unread.varchar(0, new Utf8SplitString()));
            assertThrowsUnread(() -> unread.recordIndex(0));

            // ColumnView.ofPicked must short-circuit LAYOUT_UNREAD and never attach a non-zero indexAddress.
            final long fakeDesc = Unsafe.malloc(NativeExpressions.COLUMN_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
            final long fakeIdx = Unsafe.malloc(16, MemoryTag.NATIVE_DEFAULT);
            try {
                Unsafe.getUnsafe().setMemory(fakeDesc, NativeExpressions.COLUMN_DESC_SIZE, (byte) 0);
                Unsafe.putLong(fakeDesc + NativeExpressions.COLUMN_DESC_INDEX_OFFSET, fakeIdx);
                Unsafe.putInt(fakeDesc + NativeExpressions.COLUMN_DESC_IDENTITY_STEP_OFFSET, 1);
                final ColumnView picked = new ColumnView();
                picked.ofPicked(unread, 4, fakeDesc, null);
                Assert.assertEquals(ColumnView.LAYOUT_UNREAD, picked.getLayout());
                Assert.assertTrue(picked.isConstant());
                Assert.assertEquals(0, picked.getIdentityStep());
                Assert.assertEquals(0L, picked.getIndexAddress());
            } finally {
                Unsafe.free(fakeIdx, 16, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(fakeDesc, NativeExpressions.COLUMN_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
            }

            // BatchRecord rejects unread columns across all getters while still returning NULL for LAYOUT_ABSENT.
            try (BatchView batch = new BatchView(2); BatchRecord record = new BatchRecord()) {
                batch.getColumn(0).ofUnread();
                batch.getColumn(1).ofAbsent();
                batch.setRowCount(1);
                record.of(batch);
                record.setRow(0);

                // Absent column -> NULL/default semantics preserved
                Assert.assertEquals(Long.MIN_VALUE, record.getLong(1));
                Assert.assertNull(record.getStrA(1));
                Assert.assertNull(record.getVarcharA(1));
                Assert.assertEquals(-1, record.getVarcharSize(1));

                // Unread column -> fail-fast CairoException on every getter
                assertThrowsUnread(() -> record.getLong(0));
                assertThrowsUnread(() -> record.getInt(0));
                assertThrowsUnread(() -> record.getShort(0));
                assertThrowsUnread(() -> record.getByte(0));
                assertThrowsUnread(() -> record.getBool(0));
                assertThrowsUnread(() -> record.getChar(0));
                assertThrowsUnread(() -> record.getFloat(0));
                assertThrowsUnread(() -> record.getDouble(0));
                assertThrowsUnread(() -> record.getDate(0));
                assertThrowsUnread(() -> record.getTimestamp(0));
                assertThrowsUnread(() -> record.getIPv4(0));
                assertThrowsUnread(() -> record.getGeoByte(0));
                assertThrowsUnread(() -> record.getGeoShort(0));
                assertThrowsUnread(() -> record.getGeoInt(0));
                assertThrowsUnread(() -> record.getGeoLong(0));
                assertThrowsUnread(() -> record.getLong128Lo(0));
                assertThrowsUnread(() -> record.getLong128Hi(0));
                assertThrowsUnread(() -> record.getLong256A(0));
                assertThrowsUnread(() -> record.getDecimal8(0));
                assertThrowsUnread(() -> record.getDecimal16(0));
                assertThrowsUnread(() -> record.getDecimal32(0));
                assertThrowsUnread(() -> record.getDecimal64(0));
                assertThrowsUnread(() -> record.getDecimal128(0, new Decimal128()));
                assertThrowsUnread(() -> record.getDecimal256(0, new Decimal256()));
                assertThrowsUnread(() -> record.getInterval(0));
                assertThrowsUnread(() -> record.getSymA(0));
                assertThrowsUnread(() -> record.getSymB(0));
                assertThrowsUnread(() -> record.getStrA(0));
                assertThrowsUnread(() -> record.getStrLen(0));
                assertThrowsUnread(() -> record.getVarcharA(0));
                assertThrowsUnread(() -> record.getVarcharSize(0));
                assertThrowsUnread(() -> record.getBin(0));
                assertThrowsUnread(() -> record.getBinLen(0));
                assertThrowsUnread(() -> record.getArray(0, ColumnType.encodeArrayType(ColumnType.DOUBLE, 1)));
                assertThrowsUnread(() -> record.getRecord(0));
            }

            // ColumnBuffer rejects LAYOUT_UNREAD without mutating appended bytes (while accepting LAYOUT_ABSENT).
            final int[] types = {
                    ColumnType.LONG,
                    ColumnType.INT,
                    ColumnType.VARCHAR,
                    ColumnType.STRING,
                    ColumnType.BINARY,
                    ColumnType.encodeArrayType(ColumnType.DOUBLE, 1)
            };
            final ColumnView absent = new ColumnView();
            absent.ofAbsent();
            for (int type : types) {
                try (ColumnBuffer buf = new ColumnBuffer(type, null, 16)) {
                    buf.appendColumn(absent, 0, 2);
                    final long bytesBefore = buf.getAppendedBytes();
                    assertThrowsUnread(() -> buf.appendColumn(unread, 0, 2));
                    Assert.assertEquals("ColumnBuffer must not mutate appended bytes before throwing on LAYOUT_UNREAD",
                            bytesBefore, buf.getAppendedBytes());
                }
            }

            // BatchView.select preserves LAYOUT_UNREAD with constant mapping (identityStep == 0, indexAddress == 0).
            final long raw = Unsafe.malloc(16, MemoryTag.NATIVE_DEFAULT);
            try (BatchView src = new BatchView(2); BatchView dst = new BatchView(2)) {
                Unsafe.putLong(raw, 42L);
                Unsafe.putLong(raw + 8, 99L);
                src.getColumn(0).of(ColumnView.LAYOUT_FIXED, raw, 16, 0, 0, null);
                src.getColumn(0).mapIdentity(0);
                src.getColumn(1).ofUnread();
                src.setRowCount(2);
                final BatchMapping sel = dst.getIntList(0);
                sel.clear();
                sel.add(1);
                BatchView.select(src, sel, dst, new LongList());
                Assert.assertEquals(1, dst.getRowCount());
                Assert.assertEquals(99L, Unsafe.getLong(dst.getColumn(0).fixedAddress(0, 3)));
                Assert.assertEquals(ColumnView.LAYOUT_UNREAD, dst.getColumn(1).getLayout());
                Assert.assertTrue(dst.getColumn(1).isConstant());
                Assert.assertEquals(0, dst.getColumn(1).getIdentityStep());
                Assert.assertEquals(0L, dst.getColumn(1).getIndexAddress());
                assertThrowsUnread(() -> dst.getColumn(1).fixedAddress(0, 3));
            } finally {
                Unsafe.free(raw, 16, MemoryTag.NATIVE_DEFAULT);
            }

            // End-to-end indexed Parquet scan + ORDER BY LIMIT (exercises ScanRows recording guard with LAYOUT_UNREAD).
            execute("CREATE TABLE t_idx_pq (sym SYMBOL INDEX, v LONG, payload VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t_idx_pq SELECT ('s' || (x % 5))::SYMBOL, (1000 - x)::LONG, ('p_' || x)::VARCHAR, timestamp_sequence('2024-01-01', 1_000_000) FROM long_sequence(500)");
            execute("INSERT INTO t_idx_pq VALUES ('s0', 1, 'd2', '2024-01-02')");
            execute("ALTER TABLE t_idx_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                assertMatchesLegacy(
                        compiler,
                        sqlExecutionContext,
                        "SELECT sym, v, payload FROM t_idx_pq WHERE sym = 's0' ORDER BY v LIMIT 5"
                );
            }
        });
    }

    @Test
    public void testWindowOverFilteredNativeTablePassThroughColumns() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_MATERIALIZATION_ENABLED, "true");
        for (int workers : new int[]{1, 4}) {
            assertMemoryLeak(() -> TestUtils.execute(
                    new TestWorkerPool("win-passthrough", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                    (engine, compiler, context) -> {
                        engine.getBatchTestHooks().setSmallDataShared(workers > 1);
                        // > 2,048 rows and > 64 KiB of STRING / long VARCHAR in one native partition
                        engine.execute(
                                """
                                        CREATE TABLE t_win_filter AS (
                                            SELECT
                                                x,
                                                (x % 20)::INT k20,
                                                (x % 4)::INT k4,
                                                (x % 2 = 0) b,
                                                (x % 127)::BYTE by,
                                                (x % 1000)::SHORT sh,
                                                (x * 1.25) d,
                                                rpad('s_' || x || '_', 24, 't') st,
                                                rpad('v_' || x || '_', 24, 'u')::VARCHAR vc,
                                                (x * 1_000_000)::TIMESTAMP ts
                                            FROM long_sequence(20_000)
                                        ) TIMESTAMP(ts) PARTITION BY MONTH BYPASS WAL
                                        """,
                                context
                        );

                        final String[] queries = {
                                // Low selectivity (5% < 20%) over STRING key with multiple pass-through column types
                                "SELECT x, b, by, sh, d, vc, row_number() OVER (ORDER BY st) rn FROM t_win_filter WHERE k20 = 1 ORDER BY rn",
                                // Low selectivity (5% < 20%) over long VARCHAR key
                                "SELECT x, b, by, sh, d, st, row_number() OVER (ORDER BY vc) rn FROM t_win_filter WHERE k20 = 1 ORDER BY rn",
                                // Medium selectivity (25% >= 20%) over STRING key
                                "SELECT x, b, by, sh, d, vc, row_number() OVER (ORDER BY st) rn FROM t_win_filter WHERE k4 = 1 ORDER BY rn",
                                // Partitioned stored window over low-selectivity filter
                                "SELECT x, b, by, sh, sum(d) OVER (PARTITION BY k4 ORDER BY st) sd FROM t_win_filter WHERE k20 = 1 ORDER BY st, x"
                        };
                        for (String sql : queries) {
                            assertMatchesLegacy(compiler, context, sql);
                        }

                        // CTAS over filtered window must not persist NULL pass-through values.
                        final String ctasInner = "SELECT x, vc, row_number() OVER (ORDER BY st) rn FROM t_win_filter WHERE k20 = 1";
                        final String expectedCtas = printLegacy(compiler, context, "SELECT x, vc, rn FROM (" + ctasInner + ") ORDER BY rn");
                        final QueryEngine prev = context.getQueryEngine();
                        context.setQueryEngine(QueryEngine.BATCH);
                        try {
                            engine.execute("CREATE TABLE ctas_win_filter AS (" + ctasInner + ")", context);
                        } finally {
                            context.setQueryEngine(prev);
                        }
                        TestUtils.assertEquals("CTAS filtered window", expectedCtas, printLegacy(compiler, context, "SELECT x, vc, rn FROM ctas_win_filter ORDER BY rn"));
                        engine.execute("DROP TABLE t_win_filter", context);
                        engine.execute("DROP TABLE ctas_win_filter", context);
                    },
                    configuration,
                    LOG
            ));
        }
    }

    private static void assertBatchMatchesExact(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected
    ) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            final StringSink actual = new StringSink();
            CursorPrinter.println(cursor, factory.getMetadata(), actual, false, false);
            TestUtils.assertEquals(sql, expected, actual);
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static void assertKeptFactoryMatchesLegacy(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            RecordCursorFactory batchFactory,
            String label
    ) throws Exception {
        final String expected = printLegacy(compiler, context, sql);
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursor cursor = batchFactory.getCursor(context)) {
            final StringSink actual = new StringSink();
            CursorPrinter.println(cursor, batchFactory.getMetadata(), actual, false, false);
            TestUtils.assertEquals(label + ": " + sql, expected, actual);
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static void assertMatchesLegacy(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws Exception {
        final String expected = printLegacy(compiler, context, sql);
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            final StringSink actual = new StringSink();
            CursorPrinter.println(cursor, factory.getMetadata(), actual, false, false);
            TestUtils.assertEquals(sql, expected, actual);
            cursor.toTop();
            actual.clear();
            CursorPrinter.println(cursor, factory.getMetadata(), actual, false, false);
            TestUtils.assertEquals(sql + " (toTop)", expected, actual);
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static void assertThrowsUnread(Runnable action) {
        try {
            action.run();
            Assert.fail("expected CairoException when reading LAYOUT_UNREAD column");
        } catch (CairoException e) {
            final String msg = e.getFlyweightMessage().toString();
            Assert.assertTrue(
                    "unexpected error message: " + msg,
                    msg.contains("cannot read unread column")
            );
        }
    }

    private static void copySingleBatchToSink(TableWriterAPI writer, BatchView batch) {
        try (
                SingleBatchCursor cursor = new SingleBatchCursor(batch);
                BatchRecord record = new BatchRecord()
        ) {
            final ResultBatch resultBatch = ResultBatch.of(cursor);
            Assert.assertNotNull(resultBatch);
            ColumnarTableSink.tryCopy(
                    sqlExecutionContext,
                    writer,
                    writer.getMetadata(),
                    null,
                    resultBatch,
                    batch.getRowCount(),
                    record,
                    (ctx, from, to) -> {
                    },
                    r -> r.getTimestamp(1),
                    1,
                    null,
                    0,
                    0,
                    CopyDataProgressReporter.NOOP,
                    0
            );
        }
    }

    private static void exportTableToParquet(
            CairoEngine engine,
            String tableName,
            String fileName,
            long rowGroupSize,
            long dataPageSize,
            int compression
    ) {
        final int level = compression == ParquetCompression.COMPRESSION_ZSTD ? 1 : 0;
        try (
                Path outPath = new Path().of(root).concat(fileName);
                TableReader reader = engine.getReader(tableName);
                PartitionDescriptor descriptor = new PartitionDescriptor()
        ) {
            PartitionEncoder.populateFromTableReader(reader, descriptor, 0);
            PartitionEncoder.encodeWithOptions(
                    descriptor,
                    outPath,
                    ParquetCompression.packCompressionCodecLevel(compression, level),
                    true,
                    false,
                    rowGroupSize,
                    dataPageSize,
                    ParquetVersion.PARQUET_VERSION_V1,
                    0.0
            );
        }
    }

    private static String printLegacy(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.LEGACY);
        try (
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            final StringSink sink = new StringSink();
            CursorPrinter.println(cursor, factory.getMetadata(), sink, false, false);
            return sink.toString();
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static boolean runBatchOrOomMatches(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected
    ) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            final StringSink actual = new StringSink();
            CursorPrinter.println(cursor, factory.getMetadata(), actual, false, false);
            TestUtils.assertEquals(sql, expected, actual);
            return true;
        } catch (CairoException e) {
            if (!e.isOutOfMemory()) {
                throw e;
            }
            return false;
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static final class SingleBatchCursor implements RecordCursor, ResultBatch.Source {
        private final BatchView batch;
        private final ResultBatch.Output output = new ResultBatch.Output(null, true, true) {
            @Override
            public SymbolTable getSymbolTable(int columnIndex) {
                return null;
            }

            @Override
            public Record newFacade(BatchRecord record) {
                return record;
            }

            @Override
            public SymbolTable newSymbolTable(int columnIndex) {
                return null;
            }

            @Override
            public void open(SqlExecutionContext executionContext) {
            }
        };
        private boolean isDelivered;

        private SingleBatchCursor(BatchView batch) {
            this.batch = batch;
        }

        @Override
        public void close() {
            output.close();
        }

        @Override
        public @Nullable TableScan getProjectionScan() {
            return null;
        }

        @Override
        public Record getRecord() {
            throw new UnsupportedOperationException();
        }

        @Override
        public Record getRecordB() {
            throw new UnsupportedOperationException();
        }

        @Override
        public ResultBatch.Output getResultOutput() {
            return output;
        }

        @Override
        public boolean hasNext() {
            return false;
        }

        @Override
        public boolean isOpenPending() {
            return false;
        }

        @Override
        public ResultBatch.Status pollResult(ResultBatch sink, long rows, @Nullable TaskWait.Sink waitSink) {
            if (isDelivered) {
                return ResultBatch.Status.END;
            }
            isDelivered = true;
            sink.accept(batch);
            return ResultBatch.Status.READY;
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public void recordAt(Record record, long atRowId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ResultBatch.Status settleOpen(ResultBatch sink, @Nullable TaskWait.Sink waitSink) {
            return ResultBatch.Status.READY;
        }

        @Override
        public long size() {
            return batch.getRowCount();
        }

        @Override
        public void toTop() {
            isDelivered = false;
        }
    }
}
