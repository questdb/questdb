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
import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.EmptyTableRecordCursorFactory;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.columns.IntColumn;
import io.questdb.griffin.engine.functions.groupby.CountLongConstGroupByFunction;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.groupby.GroupByRecordCursorFactory;
import io.questdb.griffin.engine.groupby.vect.CountVectorAggregateFunction;
import io.questdb.griffin.engine.groupby.vect.VectorAggregateFunction;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * SQL-level tests that exercise the per-query memory limit through the
 * tracker-aware GROUP BY function-state allocator:
 * {@link io.questdb.griffin.engine.groupby.FastGroupByAllocator} and the
 * {@link io.questdb.std.DirectLongLongHashMap} chunk index it owns.
 * <p>
 * The synchronous keyed GROUP BY factory
 * ({@link io.questdb.griffin.engine.groupby.GroupByRecordCursorFactory})
 * constructs its allocator in lazy mode and binds the active workload's
 * MemoryTracker before the first cursor open. GROUP BY functions that hold
 * per-group state allocate it through the bound allocator, so a runaway
 * aggregate crosses the per-query limit at the offending allocation site.
 * <p>
 * {@code count_distinct} is the vehicle here. With an outer GROUP BY key its
 * per-group set state
 * ({@link io.questdb.griffin.engine.groupby.GroupByLongHashSet}) is allocated
 * through the GROUP BY allocator. Without an outer key the optimiser rewrites
 * {@code count_distinct(v)} to {@code count(*)} over {@code SELECT DISTINCT v},
 * so the plan is a
 * {@link io.questdb.griffin.engine.groupby.CountRecordCursorFactory} over a
 * keyed {@code GroupByRecordCursorFactory} whose data map of distinct values
 * grows through the same allocator. Both shapes breach inside
 * {@code GroupByRecordCursorFactory}, which is what the routing guards pin.
 * <p>
 * The per-query limit and the allocator's default chunk size are applied per
 * test in {@link #setUp()} via {@code setProperty}, re-applied because
 * {@code AbstractCairoTest.tearDown} clears property overrides between tests;
 * the provider reads the limit live on each tracker acquisition. The shrunk
 * chunk size keeps small workloads comfortably under the limit so a runaway
 * aggregate breaches only after a few set doublings.
 * <p>
 * Parallel GROUP BY is disabled per test via
 * {@code sqlExecutionContext.setParallelGroupByEnabled(false)} to pin the breach
 * to a single deterministic allocation site. The parallel path
 * ({@code AsyncGroupByAtom} / {@code GroupByMapFragment}) is tracker-aware too,
 * but a breach inside its shard-merge job surfaces as a cancellation rather than
 * the per-query OOM.
 */
public class GroupByAllocatorMemoryTrackerTest extends AbstractCairoTest {

    @Before
    public void setUp() {
        super.setUp();
        // 512 KiB: large enough for the small initial set allocations to fit
        // comfortably, small enough that a runaway count_distinct breaches
        // after a few set doublings.
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512 * 1024L);
        // Shrink the GROUP BY allocator's default chunk size so the initial
        // per-group set allocations sit well under the 512 KiB per-query limit
        // and the breach tests can grow the set by doubling. The default
        // (128 KiB) would round small initial allocations up to a coarse chunk.
        setProperty(PropertyKey.CAIRO_SQL_GROUPBY_ALLOCATOR_DEFAULT_CHUNK_SIZE, 4 * 1024L);
    }

    @Test
    public void testApproxPercentileSampleByReusesHistograms() throws Exception {
        // ALIGN TO FIRST OBSERVATION streams the buckets: every bucket reads its histograms only until the
        // next bucket starts, so the histograms of 1,500 buckets must fit the memory of one. Keyed GROUP BY
        // over the bucket keeps a fresh histogram per group: run without the limit, it is the reference for
        // the values, and the reference rows give the FILL(PREV) rows; every fourth second has no row.
        assertMemoryLeak(() -> {
            sqlExecutionContext.setParallelGroupByEnabled(false);
            execute("""
                    CREATE TABLE tab AS (
                        SELECT (x * 7_919 % 1_000)::DOUBLE / (x % 13 + 1) d, x * 104_729 % 100_000 l,
                            dateadd('T', 200 * (x - 1)::INT, '2024-01-01')::TIMESTAMP ts
                        FROM long_sequence(10_000)
                        WHERE ((x - 1) / 5) % 4 != 3
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            drainWalQueue();
            final String aggregates = """
                    approx_percentile(d, 0.5) a1, approx_percentile(d, 0.9, 3) a3,
                    approx_percentile(d, ARRAY[0.25, 0.75]) am, approx_percentile(d, ARRAY[0.5], 4) amp,
                    approx_percentile(l, 0.5, 3) l3, approx_percentile(l, ARRAY[0.5]) lm, approx_percentile(l, ARRAY[0.5], 4) lmp
                    """;
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            execute("CREATE TABLE ref AS (SELECT timestamp_floor('1s', ts) ts, " + aggregates + " FROM tab GROUP BY 1 ORDER BY 1)");
            final StringSink refRows = new StringSink();
            printSql("ref", refRows);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512 * 1024L);
            assertSqlCursors("ref", "SELECT ts, " + aggregates + " FROM tab SAMPLE BY 1s ALIGN TO FIRST OBSERVATION");

            final String[] lines = refRows.toString().split("\n");
            final StringSink expected = new StringSink();
            expected.put(lines[0]).put('\n');
            long nextTs = Long.MIN_VALUE;
            String previous = null;
            for (int i = 1; i < lines.length; i++) {
                final int tab = lines[i].indexOf('\t');
                final long ts = MicrosFormatUtils.parseUTCTimestamp(lines[i].substring(0, tab));
                for (; previous != null && nextTs < ts; nextTs += Micros.SECOND_MICROS) {
                    expected.putISODate(nextTs).put(previous).put('\n');
                }
                expected.put(lines[i]).put('\n');
                previous = lines[i].substring(tab);
                nextTs = ts + Micros.SECOND_MICROS;
            }
            assertQuery("SELECT ts, " + aggregates + " FROM tab SAMPLE BY 1s FILL(PREV) ALIGN TO FIRST OBSERVATION")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .withPlanContaining("Sample By\n")
                    .withBatchPlanContaining("Fill", "Sample By", "fill: [PREV")
                    .returns(expected);
        });
    }

    @Test
    public void testApproxPercentileWindowJoinReusesHistograms() throws Exception {
        // A WINDOW JOIN reads the histograms of a master row only until it moves to the next row, so the
        // histograms of 2,000 master rows must fit the memory of one. Keyed GROUP BY over a filtered cross
        // join keeps a fresh histogram per group: run without the limit, it is the reference.
        assertMemoryLeak(() -> {
            sqlExecutionContext.setParallelGroupByEnabled(false);
            execute("CREATE TABLE m AS (SELECT x, dateadd('s', 3 * x::INT, '2024-01-01')::TIMESTAMP ts FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    CREATE TABLE p AS (
                        SELECT (x * 7_919 % 1_000)::DOUBLE / (x % 13 + 1) d, x * 104_729 % 100_000 l,
                            dateadd('s', x::INT, '2024-01-01')::TIMESTAMP ts
                        FROM long_sequence(6_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            drainWalQueue();
            final String aggregates = """
                    approx_percentile(p.d, 0.5) a1, approx_percentile(p.d, 0.9, 3) a3,
                    approx_percentile(p.d, ARRAY[0.25, 0.75]) am, approx_percentile(p.d, ARRAY[0.5], 4) amp,
                    approx_percentile(p.l, 0.5, 3) l3, approx_percentile(p.l, ARRAY[0.5]) lm, approx_percentile(p.l, ARRAY[0.5], 4) lmp
                    """;
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            execute("""
                    CREATE TABLE ref AS (
                        SELECT m.x, %s
                        FROM m CROSS JOIN p
                        WHERE p.ts >= dateadd('s', -20, m.ts) AND p.ts <= m.ts
                        GROUP BY m.x
                        ORDER BY m.x
                    )
                    """.formatted(aggregates));
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512 * 1024L);
            assertSqlCursors(
                    "ref",
                    """
                            SELECT m.x, %s
                            FROM m WINDOW JOIN p
                            RANGE BETWEEN 20 SECONDS PRECEDING AND CURRENT ROW
                            EXCLUDE PREVAILING
                            """.formatted(aggregates)
            );
        });
    }

    @Test
    public void testKeyedCountDistinctFailsOnLargeSets() throws Exception {
        // Sync keyed GROUP BY with few keys but many distinct values per key.
        // The per-key count_distinct sets are allocated through the GROUP BY
        // allocator; their combined growth trips the per-query limit. The data
        // map carries only two keys, so the breach is attributable to the
        // allocator rather than the (tracker-aware, but tiny) map.
        assertMemoryLeak(() -> {
            sqlExecutionContext.setParallelGroupByEnabled(false);
            execute("CREATE TABLE tab AS (SELECT x % 2 AS k, x AS v FROM long_sequence(100_000))");
            drainWalQueue();
            final String sql = "SELECT k, count_distinct(v) FROM tab GROUP BY k";
            final long batchLimit = 128 * 1024L;
            if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                // BATCH uses a dense 1-byte-per-value set for small positive LONGs (~256 KiB for two groups of 1..100_000).
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, batchLimit);
            }
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile(sql, sqlExecutionContext);
                try (RecordCursorFactory factory = cq.getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertInTree(factory, GroupByRecordCursorFactory.class);
                    //noinspection StatementWithEmptyBody
                    while (cursor.hasNext()) {
                        // drain until breach
                    }
                    Assert.fail("expected per-query memory breach");
                } catch (CairoException e) {
                    Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                    TestUtils.assertContains(e.getFlyweightMessage(), "workload=QUERY");
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512 * 1024L);
            }
            assertBatchMemoryLimit(sql, batchLimit);
        });
    }

    @Test
    public void testKeyedCountDistinctSucceedsOnSmallSets() throws Exception {
        // Sync keyed GROUP BY on a small distinct set fits the per-query limit;
        // the allocator accounting holds malloc/free in balance and the query
        // returns the expected aggregates.
        assertMemoryLeak(() -> {
            sqlExecutionContext.setParallelGroupByEnabled(false);
            execute("CREATE TABLE tab AS (SELECT x % 2 AS k, x % 10 AS v FROM long_sequence(100))");
            drainWalQueue();
            assertQuery("SELECT k, count_distinct(v) cnt FROM tab GROUP BY k ORDER BY k")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tcnt
                            0\t5
                            1\t5
                            """);
        });
    }

    @Test
    public void testNotKeyedCountDistinctFailsOnLargeSet() throws Exception {
        // count_distinct(v) with no outer key is rewritten to count(*) over
        // SELECT DISTINCT v, so the plan is a CountRecordCursorFactory over a
        // keyed GroupByRecordCursorFactory. The distinct values grow that keyed
        // GROUP BY's data map through the allocator; the map's doublings cross
        // the per-query limit, charged to the allocator-bound tracker.
        assertMemoryLeak(() -> {
            sqlExecutionContext.setParallelGroupByEnabled(false);
            execute("CREATE TABLE tab AS (SELECT x AS v FROM long_sequence(50_000))");
            drainWalQueue();
            final String sql = "SELECT count_distinct(v) FROM tab";
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile(sql, sqlExecutionContext);
                try (RecordCursorFactory factory = cq.getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertInTree(factory, GroupByRecordCursorFactory.class);
                    //noinspection StatementWithEmptyBody
                    while (cursor.hasNext()) {
                        // drain until breach
                    }
                    Assert.fail("expected per-query memory breach");
                } catch (CairoException e) {
                    Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                    TestUtils.assertContains(e.getFlyweightMessage(), "workload=QUERY");
                }
            }
            assertBatchMemoryLimit(sql, 512 * 1024L);
        });
    }

    @Test
    public void testNotKeyedCountDistinctOpenFailureReleasesAllocations() throws Exception {
        // getCursor() must null cursor.baseCursor on a breach so a reused open does not read a freed
        // cursor. A tiny limit breaches the first open at allocator.reopen(); raising it must recover.
        assertMemoryLeak(() -> {
            sqlExecutionContext.setParallelGroupByEnabled(false);
            execute("CREATE TABLE tab AS (SELECT x % 1_000 AS v FROM long_sequence(10_000))");
            drainWalQueue();
            final String sql = "SELECT count_distinct(v) FROM tab";
            // Arm the 64-byte limit after CREATE TABLE AS so BATCH DDL execution does not trip it first.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L);
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                assertInTree(factory, GroupByRecordCursorFactory.class);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                        // BATCH allocates aggregation hash tables lazily on cursor pull rather than at open.
                        //noinspection StatementWithEmptyBody
                        while (cursor.hasNext()) {
                        }
                    }
                    Assert.fail("expected a per-query memory breach during cursor open");
                } catch (CairoException e) {
                    Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                    TestUtils.assertContains(e.getFlyweightMessage(), "workload=QUERY");
                }
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1_000, cursor.getRecord().getLong(0));
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512 * 1024L);
            }
            assertBatchMemoryLimit(sql, 64L);
        });
    }

    @Test
    public void testNotKeyedCountDistinctSucceedsOnSmallSet() throws Exception {
        // Sync non-keyed GROUP BY on a small distinct set fits the per-query
        // limit and returns the expected count.
        assertMemoryLeak(() -> {
            sqlExecutionContext.setParallelGroupByEnabled(false);
            execute("CREATE TABLE tab AS (SELECT x % 5 AS v FROM long_sequence(100))");
            drainWalQueue();
            assertQuery("SELECT count_distinct(v) cnt FROM tab")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("cnt\n5\n");
        });
    }

    @Test
    public void testKeyedSharedCursorClosedByItsOpener() throws Exception {
        assertMemoryLeak(() -> {
            final OpenCountingFactory base = new OpenCountingFactory(select("SELECT (x % 3)::INT k FROM long_sequence(9)"));
            final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
            final CountLongConstGroupByFunction count = new CountLongConstGroupByFunction();
            count.initValueTypes(valueTypes);
            final ObjList<GroupByFunction> groupByFunctions = new ObjList<>();
            groupByFunctions.add(count);
            final ObjList<Function> recordFunctions = new ObjList<>();
            recordFunctions.add(IntColumn.newInstance(valueTypes.getColumnCount()));
            recordFunctions.add(count);
            final ObjList<ObjList<Function>> sharedRecordFunctions = new ObjList<>();
            for (int i = 0; i < 2; i++) {
                final CountLongConstGroupByFunction sharedCount = new CountLongConstGroupByFunction();
                sharedCount.initSharedFrom(count);
                final ObjList<Function> shared = new ObjList<>();
                shared.add(IntColumn.newInstance(valueTypes.getColumnCount()));
                shared.add(sharedCount);
                sharedRecordFunctions.add(shared);
            }
            final ListColumnFilter keyColumns = new ListColumnFilter();
            keyColumns.add(1);
            final ArrayColumnTypes keyTypes = new ArrayColumnTypes();
            keyTypes.add(ColumnType.INT);
            try (GroupByRecordCursorFactory factory = new GroupByRecordCursorFactory(
                    new BytecodeAssembler(),
                    configuration,
                    base,
                    keyColumns,
                    keyTypes,
                    valueTypes,
                    groupMetadata(true),
                    groupByFunctions,
                    new ObjList<>(),
                    recordFunctions,
                    sharedRecordFunctions
            )) {
                assertClosedByOpener(factory, base, 1, 3);
            }
        });
    }

    @Test
    public void testNotKeyedSharedCursorClosedByItsOpener() throws Exception {
        assertMemoryLeak(() -> {
            final OpenCountingFactory base = new OpenCountingFactory(select("SELECT (x % 3)::INT k FROM long_sequence(9)"));
            final CountLongConstGroupByFunction count = new CountLongConstGroupByFunction();
            count.initValueTypes(new ArrayColumnTypes());
            final ObjList<GroupByFunction> groupByFunctions = new ObjList<>();
            groupByFunctions.add(count);
            final ObjList<ObjList<Function>> sharedRecordFunctions = new ObjList<>();
            for (int i = 0; i < 2; i++) {
                final CountLongConstGroupByFunction sharedCount = new CountLongConstGroupByFunction();
                sharedCount.initSharedFrom(count);
                final ObjList<Function> shared = new ObjList<>();
                shared.add(sharedCount);
                sharedRecordFunctions.add(shared);
            }
            try (GroupByNotKeyedRecordCursorFactory factory = new GroupByNotKeyedRecordCursorFactory(
                    new BytecodeAssembler(),
                    configuration,
                    base,
                    groupMetadata(false),
                    groupByFunctions,
                    1,
                    sharedRecordFunctions
            )) {
                assertClosedByOpener(factory, base, 0, 9);
            }
        });
    }

    @Test
    public void testVectorisedSharedCursorClosedByItsOpener() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT (x % 3)::INT k FROM long_sequence(9))");
            // LEGACY vect.GroupByRecordCursorFactory requires a LEGACY page-frame base factory.
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            final OpenCountingFactory base;
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            try {
                base = new OpenCountingFactory(select("tab"));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            final ArrayColumnTypes columnTypes = new ArrayColumnTypes();
            columnTypes.add(ColumnType.INT);
            final ObjList<VectorAggregateFunction> functions = new ObjList<>();
            final CountVectorAggregateFunction count = new CountVectorAggregateFunction(VectorAggregateFunction.GKK_VANILLA_INT);
            count.pushValueTypes(columnTypes);
            functions.add(count);
            try (io.questdb.griffin.engine.groupby.vect.GroupByRecordCursorFactory factory = new io.questdb.griffin.engine.groupby.vect.GroupByRecordCursorFactory(
                    engine,
                    configuration,
                    base,
                    groupMetadata(true),
                    columnTypes,
                    1,
                    functions,
                    0,
                    0,
                    null
            )) {
                assertClosedByOpener(factory, base, 1, 3);
            }
        });
    }

    @Test
    public void testNotKeyedSharedCursorIsUnsupportedWithoutFunctions() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata baseMetadata = new GenericRecordMetadata();
            baseMetadata.add(new TableColumnMetadata("x", ColumnType.LONG));
            final GenericRecordMetadata groupByMetadata = new GenericRecordMetadata();
            groupByMetadata.add(new TableColumnMetadata("c", ColumnType.LONG));

            final ObjList<GroupByFunction> groupByFunctions = new ObjList<>();
            groupByFunctions.add(new CountLongConstGroupByFunction());

            try (GroupByNotKeyedRecordCursorFactory factory = new GroupByNotKeyedRecordCursorFactory(
                    new BytecodeAssembler(),
                    configuration,
                    new EmptyTableRecordCursorFactory(baseMetadata),
                    groupByMetadata,
                    groupByFunctions,
                    1,
                    null
            )) {
                Assert.assertFalse(factory.supportsSharedCursors());
                Assert.assertThrows(
                        UnsupportedOperationException.class,
                        () -> factory.getSharedCursor(sqlExecutionContext, 1)
                );
            }
        });
    }

    @Test
    public void testNotKeyedSharedCursorOpenFailureReleasesAllocator() throws Exception {
        // Regression test for the non-keyed GROUP BY shared-cursor open path.
        //
        // In a lateral-join decorrelation the outer non-keyed GROUP BY becomes the primary
        // factory and the lateral subquery references it through a SharedRecordCursorFactory.
        // When that reference sits on the build (Hash) side of a hash join, getSharedCursor()
        // runs before the primary getCursor(). It opens cursor.baseCursor and initializes the
        // owner GROUP BY functions so they can donate state to their shared clones. Function.init()
        // can throw after cursor.of() has reopened the GROUP BY allocator. getSharedCursor() must
        // close the primary cursor on that failure; otherwise the allocator lingers until factory
        // close, by which point the per-query tracker may have been recycled to a different query
        // and the deferred free corrupts that query's counter.
        //
        // This drives the factory directly. The primary GROUP BY function allocates state and
        // throws from init() after allocator.reopen(), and the native allocation must be balanced
        // across the failed shared-cursor open.
        assertMemoryLeak(() -> {
            final GenericRecordMetadata baseMetadata = new GenericRecordMetadata();
            baseMetadata.add(new TableColumnMetadata("x", ColumnType.LONG));
            final GenericRecordMetadata groupByMetadata = new GenericRecordMetadata();
            groupByMetadata.add(new TableColumnMetadata("c", ColumnType.LONG));

            final ObjList<GroupByFunction> groupByFunctions = new ObjList<>();
            groupByFunctions.add(new ThrowingInitCountGroupByFunction());

            final ObjList<ObjList<Function>> sharedRecordFunctions = new ObjList<>();
            final ObjList<Function> sharedDependent = new ObjList<>();
            sharedDependent.add(new CountLongConstGroupByFunction());
            sharedRecordFunctions.add(sharedDependent);

            try (GroupByNotKeyedRecordCursorFactory factory = new GroupByNotKeyedRecordCursorFactory(
                    new BytecodeAssembler(),
                    configuration,
                    new EmptyTableRecordCursorFactory(baseMetadata),
                    groupByMetadata,
                    groupByFunctions,
                    1,
                    sharedRecordFunctions
            )) {
                final long memBefore = Unsafe.getMemUsed();
                try {
                    factory.getSharedCursor(sqlExecutionContext, 1);
                    Assert.fail("expected the primary group-by function init to throw");
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "init boom");
                }
                final long memAfter = Unsafe.getMemUsed();
                Assert.assertEquals(
                        "group-by allocator leaked when getSharedCursor failed",
                        memBefore,
                        memAfter
                );
            }
        });
    }

    @Test
    public void testRepeatedCursorRunsReleaseAllocations() throws Exception {
        // Repeat the same non-keyed count_distinct many times to verify that
        // close/reopen cycles through the allocator release every byte they
        // allocated. assertMemoryLeak around the loop is the load-bearing
        // check; a malloc/free asymmetry would manifest as a residual native
        // allocation count at the end of the test.
        assertMemoryLeak(() -> {
            sqlExecutionContext.setParallelGroupByEnabled(false);
            execute("CREATE TABLE tab AS (SELECT x % 1_000 AS v FROM long_sequence(10_000))");
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile("SELECT count_distinct(v) FROM tab", sqlExecutionContext).getRecordCursorFactory()) {
                assertInTree(factory, GroupByRecordCursorFactory.class);
                for (int i = 0; i < 20; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        long rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals(1, rows);
                    }
                }
            }
        });
    }

    private static void assertInTree(RecordCursorFactory factory, Class<?> factoryClass) {
        if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
            // BATCH wraps the compiled Rust pipeline in BatchRecordCursorFactory; pin the operator via TextPlanSink.
            final TextPlanSink sink = new TextPlanSink();
            sink.of(factory, sqlExecutionContext);
            TestUtils.assertContains(sink.getSink(), "Group By");
            return;
        }
        RecordCursorFactory cur = factory;
        while (cur != null) {
            if (factoryClass.isInstance(cur)) {
                return;
            }
            RecordCursorFactory next = cur.getBaseFactory();
            if (next == cur) {
                break;
            }
            cur = next;
        }
        Assert.fail("expected " + factoryClass.getSimpleName() + " in base chain of " + factory.getClass().getSimpleName());
    }

    /**
     * The factory's first shared cursor opens the primary and owns it until getCursor() takes it over: a second shared
     * cursor that closes first leaves the primary open, so getCursor() opens the base no second time, and the owner
     * closes a primary nobody took over. Each cursor reads every group of the base, (x % 3) over 1..9, whose count
     * column {@code countIndex} holds {@code groupCount} for each.
     */
    private static void assertClosedByOpener(RecordCursorFactory factory, OpenCountingFactory base, int countIndex, long groupCount) throws SqlException {
        try (RecordCursor opener = factory.getSharedCursor(sqlExecutionContext, 1)) {
            factory.getSharedCursor(sqlExecutionContext, 2).close();
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                Assert.assertEquals(1, base.openCount);
                assertGroups(cursor, countIndex, groupCount);
                assertGroups(opener, countIndex, groupCount);
            }
        }
        Assert.assertEquals(1, base.openCount);
        try (RecordCursor opener = factory.getSharedCursor(sqlExecutionContext, 1)) {
            Assert.assertEquals(2, base.openCount);
            assertGroups(opener, countIndex, groupCount);
        }
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            Assert.assertEquals(3, base.openCount);
            assertGroups(cursor, countIndex, groupCount);
        }
    }

    private static void assertGroups(RecordCursor cursor, int countIndex, long groupCount) {
        long rows = 0;
        long total = 0;
        while (cursor.hasNext()) {
            Assert.assertEquals(groupCount, cursor.getRecord().getLong(countIndex));
            total += groupCount;
            rows++;
        }
        Assert.assertEquals(9, total);
        Assert.assertEquals(9 / groupCount, rows);
    }

    private static GenericRecordMetadata groupMetadata(boolean isKeyed) {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        if (isKeyed) {
            metadata.add(new TableColumnMetadata("k", ColumnType.INT));
        }
        metadata.add(new TableColumnMetadata("count", ColumnType.LONG));
        return metadata;
    }

    private static class OpenCountingFactory extends AbstractRecordCursorFactory {
        private final RecordCursorFactory base;
        private int openCount;

        private OpenCountingFactory(RecordCursorFactory base) {
            super(base.getMetadata());
            this.base = base;
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
            openCount++;
            return base.getCursor(executionContext);
        }

        @Override
        public PageFrameCursor getPageFrameCursor(SqlExecutionContext executionContext, int order) throws SqlException {
            openCount++;
            return base.getPageFrameCursor(executionContext, order);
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
            Misc.free(base);
        }
    }

    // A GROUP BY function whose init() allocates state and then throws after the cursor has
    // reopened its allocator, standing in for any Function.init failure on the cursor open path.
    // Everything else behaves like count(*).
    private static class ThrowingInitCountGroupByFunction extends CountLongConstGroupByFunction {
        private GroupByAllocator allocator;

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            allocator.malloc(Long.BYTES);
            throw SqlException.$(0, "init boom");
        }

        @Override
        public void setAllocator(GroupByAllocator allocator) {
            this.allocator = allocator;
        }
    }
}
