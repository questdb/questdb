/*******************************************************************************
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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.pool.ex.EntryLockedException;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.engine.table.LatestByCompiledFilter;
import io.questdb.jit.JitUtil;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

public class LatestByJitTest extends AbstractCairoTest {
    private final BatchCounter batchCounter = new BatchCounter();

    @Override
    @Before
    public void setUp() {
        LatestByCompiledFilter.setBatchObserverForTesting(batchCounter);
        batchCounter.reset();
        super.setUp();
        // These tests observe the batches of the serial scan's compiled filter; the parallel LATEST ON filters
        // through the page frame reduce tasks instead.
        sqlExecutionContext.setParallelLatestByEnabled(false);
    }

    @Override
    @After
    public void tearDown() throws Exception {
        LatestByCompiledFilter.clearBatchObserverForTesting();
        super.tearDown();
    }

    @Test
    public void testBatchesAcrossManySmallFrames() throws Exception {
        assertJitBatchesAfterSmallFrames(16, 32);
    }

    @Test
    public void testBatchesAcrossMultipleSmallFrames() throws Exception {
        assertJitBatchesAfterSmallFrames(4, 32);
    }

    @Test
    public void testBatchesAfterSmallNewestFrame() throws Exception {
        assertJitBatchesAfterSmallFrames(1, 32);
    }

    @Test
    public void testBatchesForLargeFirstParquetFrame() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1024 * 1024L);
            setProperty(PropertyKey.CAIRO_PAGE_FRAME_ROWID_LIST_CAPACITY, 262_144);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4096);
            execute("""
                    CREATE TABLE jit_large_parquet AS (
                      SELECT (x % 2)::STRING::SYMBOL s, 'a'::SYMBOL t, 'b'::SYMBOL u, x v, timestamp_sequence(0, 1) ts
                      FROM long_sequence(4096)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("INSERT INTO jit_large_parquet VALUES ('0', 'a', 'b', 0, '1970-01-02')");
            execute("ALTER TABLE jit_large_parquet CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-02'");
            try {
                // Exclude the active native partition so the first frame is a Parquet row group.
                // Its newest two rows complete every query, even when maxRows is only one or two.
                for (int maxRows : new int[]{1, 2}) {
                    sqlExecutionContext.changePageFrameSizes(1, maxRows);
                    for (String interval : new String[]{"ts < '1970-01-02'",
                            "ts >= '1970-01-01T00:00:00.002048' AND ts < '1970-01-02'"}) {
                        String prefix = "SELECT v FROM jit_large_parquet WHERE v > 0 AND " + interval;
                        ObjList<String> queries = new ObjList<>();
                        queries.add(prefix + " LATEST ON ts PARTITION BY s");
                        queries.add(prefix + " LATEST ON ts PARTITION BY s,t");
                        queries.add(prefix + " LATEST ON ts PARTITION BY s,t,u");
                        queries.add(prefix + " AND s IN ('0','1') LATEST ON ts PARTITION BY s");
                        queries.add(prefix + " AND s = '1' LATEST ON ts PARTITION BY s");
                        queries.add(prefix + " AND s != '0' LATEST ON ts PARTITION BY s");
                        queries.add(prefix + " AND s IN (SELECT '1'::STRING) LATEST ON ts PARTITION BY s");
                        for (int mode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_FORCE_SCALAR, SqlJitMode.JIT_MODE_ENABLED}) {
                            sqlExecutionContext.setJitMode(mode);
                            for (int queryIndex = 0; queryIndex < queries.size(); queryIndex++) {
                                try (RecordCursorFactory factory = select(queries.getQuick(queryIndex))) {
                                    Assert.assertEquals(mode != SqlJitMode.JIT_MODE_DISABLED, factory.usesCompiledFilter());
                                    for (int attempt = 0; attempt < 3; attempt++) {
                                        assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary()
                                                .returns(queryIndex < 4 ? "v\n4095\n4096\n" : "v\n4095\n");
                                        Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                                        assertCompiledFilterRan(mode);
                                    }
                                }
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testBatchesWhenNewestFrameCannotCoverTargets() throws Exception {
        assertJitBatchesAfterSmallFrames(1, 1);
    }

    @Test
    public void testCompileBorrowsNoReaderForTheFilter() throws Exception {
        // Every SYMBOL column of the table has its symbol table when the cursor runs a LATEST BY filter, so the JIT
        // compiles the filter from the plan alone: the compile borrows as many readers of the table with the JIT as
        // without it, and a reader pool that lends no more fails neither.
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE jit_readers AS (
                      SELECT (x % 3)::STRING::SYMBOL s, (x % 5)::STRING::SYMBOL t, x v, (x * 1_000_000)::TIMESTAMP ts
                      FROM long_sequence(100)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String sql = "SELECT v FROM jit_readers WHERE v > 90 AND t = '1' LATEST ON ts PARTITION BY s";
            final AtomicInteger borrowCount = new AtomicInteger();
            final AtomicInteger borrowLimit = new AtomicInteger(Integer.MAX_VALUE);
            try (
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1) {
                        @Override
                        public TableReader getReader(TableToken tableToken, long version) {
                            onBorrow(tableToken);
                            return super.getReader(tableToken, version);
                        }

                        @Override
                        public TableReader getReader(TableToken tableToken) {
                            onBorrow(tableToken);
                            return super.getReader(tableToken);
                        }

                        private void onBorrow(TableToken tableToken) {
                            if (tableToken.getTableName().equals("jit_readers") && borrowCount.incrementAndGet() > borrowLimit.get()) {
                                throw EntryLockedException.instance("test");
                            }
                        }
                    }.with(AllowAllSecurityContext.INSTANCE);
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine)
            ) {
                context.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    Assert.assertFalse(factory.usesCompiledFilter());
                }
                final int javaFilterBorrowCount = borrowCount.getAndSet(0);
                borrowLimit.set(javaFilterBorrowCount);
                context.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    Assert.assertTrue(factory.usesCompiledFilter());
                    Assert.assertEquals(javaFilterBorrowCount, borrowCount.get());
                    borrowLimit.set(Integer.MAX_VALUE);
                    assertFactory(factory).withContext(context).sizeMayVary().returns("v\n91\n96\n");
                    assertCompiledFilterRan(SqlJitMode.JIT_MODE_ENABLED);
                }
            }
        });
    }

    @Test
    public void testDeclinedFilterDoesNotAffectNextCompilation() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE jit_reuse AS (
                      SELECT (x % 2)::STRING::SYMBOL s, x v, timestamp_sequence(0, 1) ts
                      FROM long_sequence(10)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            bindVariableService.setLong("min", 0);
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                for (int mode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_FORCE_SCALAR, SqlJitMode.JIT_MODE_ENABLED}) {
                    sqlExecutionContext.setJitMode(mode);
                    for (int attempt = 0; attempt < 2; attempt++) {
                        try (RecordCursorFactory factory = compiler.compile(
                                "SELECT v FROM jit_reuse WHERE v > :min AND length(v::STRING) > 0 LATEST ON ts PARTITION BY s",
                                sqlExecutionContext).getRecordCursorFactory()) {
                            Assert.assertFalse(factory.usesCompiledFilter());
                            assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns("v\n9\n10\n");
                        }
                        try (RecordCursorFactory factory = compiler.compile(
                                "SELECT v FROM jit_reuse WHERE v > :min AND s IN (SELECT s FROM jit_reuse WHERE v < 10 LATEST ON ts PARTITION BY s) LATEST ON ts PARTITION BY s",
                                sqlExecutionContext).getRecordCursorFactory()) {
                            Assert.assertEquals(mode != SqlJitMode.JIT_MODE_DISABLED, factory.usesCompiledFilter());
                            assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns("v\n9\n10\n");
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testBindVarMemoryFollowsFactoryLifetime() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_JIT_BIND_VARS_MEMORY_PAGE_SIZE, 256 * 1024);
            execute("""
                    CREATE TABLE jit_open AS (
                      SELECT (x % 3)::STRING::SYMBOL s, (x % 5)::STRING::SYMBOL t, x v, (x * 1_000_000)::TIMESTAMP ts
                      FROM long_sequence(100)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            final String[] clauses = {"", " AND s='1'", " AND s=:key", " AND s IN ('1','2')"};
            final long[] mins = {0, 99, 0};
            final String[] keys = {"1", "2", "2"};
            final String[][] expected = {
                    {"v\n98\n99\n100\n", "v\n100\n", "v\n98\n99\n100\n"},
                    {"v\n100\n", "v\n100\n", "v\n100\n"},
                    {"v\n100\n", "v\n", "v\n98\n"},
                    {"v\n98\n100\n", "v\n100\n", "v\n98\n100\n"},
            };
            for (int clause = 0; clause < clauses.length; clause++) {
                final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JIT);
                bindVariableService.setStr("key", keys[0]);
                bindVariableService.setLong("min", mins[0]);
                try (RecordCursorFactory factory = select("SELECT v FROM jit_open WHERE v > :min" + clauses[clause]
                        + " LATEST ON ts PARTITION BY s")) {
                    Assert.assertTrue(factory.usesCompiledFilter());
                    for (int i = 0; i < mins.length; i++) {
                        bindVariableService.setLong("min", mins[i]);
                        bindVariableService.setStr("key", keys[i]);
                        assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns(expected[clause][i]);
                        Assert.assertTrue(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JIT) >= before + 256 * 1024L);
                        Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                        assertCompiledFilterRan(SqlJitMode.JIT_MODE_ENABLED);
                    }
                }
                Assert.assertEquals(before, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_JIT));
            }
        });
    }

    @Test
    public void testBuffersAllocatedOnCursorOpen() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertMemoryLeak(() -> {
            sqlExecutionContext.changePageFrameSizes(1, 32);
            try {
                setProperty(PropertyKey.CAIRO_PAGE_FRAME_COLUMN_LIST_CAPACITY, 32_768);
                execute("""
                        CREATE TABLE jit_lazy AS (
                          SELECT (x % 3)::STRING::SYMBOL s, x v, (x * 1_000_000)::TIMESTAMP ts
                          FROM long_sequence(100)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """);
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                for (String predicate : new String[]{"v > 0", "v < 50"}) {
                    final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD);
                    try (RecordCursorFactory factory = select("SELECT v FROM jit_lazy WHERE " + predicate
                            + " LATEST ON ts PARTITION BY s")) {
                        Assert.assertTrue(factory.usesCompiledFilter());
                        Assert.assertEquals(before, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD));
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertNotNull(cursor);
                            Assert.assertTrue(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) > before);
                        }
                        final long allocated = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD);
                        Assert.assertTrue(allocated > before);
                        for (int attempt = 0; attempt < 3; attempt++) {
                            assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary()
                                    .returns(predicate.equals("v > 0") ? "v\n98\n99\n100\n" : "v\n47\n48\n49\n");
                            Assert.assertEquals(allocated, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD));
                            Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                            assertCompiledFilterRan(SqlJitMode.JIT_MODE_ENABLED);
                        }
                    }
                    Assert.assertEquals(before, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD));
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testBuffersRetainedAcrossBreachAndCancel() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertMemoryLeak(() -> {
            sqlExecutionContext.changePageFrameSizes(1, 512);
            final SqlExecutionCircuitBreaker original = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            try {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4 * 1024 * 1024L);
                execute("""
                        CREATE TABLE jit_memory AS (
                          SELECT (x % 11)::STRING::SYMBOL s, (x % 13)::STRING::SYMBOL t, (x % 17)::STRING::SYMBOL u,
                            x v, (x * 1_000_000)::TIMESTAMP ts
                          FROM long_sequence(10_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """);
                bindVariableService.setLong("min", 100);
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                for (String keys : new String[]{"s", "s,t", "s,t,u"}) {
                    try (RecordCursorFactory factory = select("SELECT v FROM jit_memory WHERE v > :min AND v < 9000 LATEST ON ts PARTITION BY " + keys)) {
                        Assert.assertTrue(factory.usesCompiledFilter());
                        for (int iteration = 0; iteration < 6; iteration++) {
                            final long retained = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD);
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, iteration == 3 ? 1 : 4 * 1024 * 1024L);
                            MemoryTracker tracker = null;
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                tracker = sqlExecutionContext.getMemoryTracker();
                                Assert.assertNotNull(tracker);
                                if (iteration == 3) {
                                    Assert.fail("expected a per-query memory breach during cursor open");
                                }
                                if (iteration == 4) {
                                    breaker.cancel();
                                }
                                if (iteration % 3 == 1) {
                                    Assert.assertTrue(cursor.hasNext());
                                    Assert.assertNotEquals("expected query cancellation", 4, iteration);
                                } else if (iteration % 3 == 2) {
                                    while (cursor.hasNext()) {
                                    }
                                }
                                Assert.assertTrue(tracker.getUsed() > 0);
                            } catch (CairoException e) {
                                if (iteration == 3) {
                                    Assert.assertTrue(e.isOutOfMemory());
                                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                                } else if (iteration == 4) {
                                    Assert.assertTrue(e.isCancellation());
                                } else {
                                    throw e;
                                }
                            } finally {
                                breaker.reset();
                            }
                            if (tracker != null) {
                                Assert.assertEquals(0, tracker.getUsed());
                            }
                            if (iteration == 3 || iteration == 4) {
                                Assert.assertEquals(retained, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD));
                            }
                            Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                        }
                    }
                }
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(original);
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testColumnTopFramesFallBackToJavaFilter() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertMemoryLeak(() -> {
            execute("CREATE TABLE jit_tops (s SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO jit_tops VALUES ('a', 1, '2024-01-01'), ('b', 2, '2024-01-01')");
            execute("ALTER TABLE jit_tops ADD COLUMN w LONG");
            execute("INSERT INTO jit_tops VALUES ('a', 3, '2024-01-02', 30), ('b', 4, '2024-01-02', 40)");
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            final String[] queries = {
                    "SELECT v, w FROM jit_tops WHERE v < 4 LATEST ON ts PARTITION BY s",
                    "SELECT v FROM jit_tops WHERE v < 4 LATEST ON ts PARTITION BY s",
                    "SELECT v, w FROM jit_tops WHERE w > 35 OR v = 1 LATEST ON ts PARTITION BY s",
            };
            final String[] expected = {"v\tw\n2\tnull\n3\t30\n", "v\n2\n3\n", "v\tw\n1\tnull\n4\t40\n"};
            final long[] expectedJitBatches = {2, 2, 1};
            final long[] expectedFallbackFrames = {0, 0, 1};
            for (int i = 0; i < queries.length; i++) {
                try (RecordCursorFactory factory = select(queries[i])) {
                    Assert.assertTrue(factory.usesCompiledFilter());
                    batchCounter.reset();
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                        }
                    }
                    Assert.assertEquals(expectedJitBatches[i], batchCounter.jitBatches);
                    Assert.assertEquals(expectedFallbackFrames[i], batchCounter.javaFallbackFrames);
                    batchCounter.reset();
                    assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary().returns(expected[i]);
                }
            }
        });
    }

    @Test
    public void testIndexedSubQueryUsesJavaFilter() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1024 * 1024L);
            execute("CREATE TABLE t (s SYMBOL INDEX, f SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE k (s SYMBOL)");
            execute("""
                    INSERT INTO t VALUES
                    ('a', 'nope', 10, 0), ('b', 'nope', 20, 1), (NULL, 'nope', 30, 2),
                    ('z', 'nope', 40, 3), ('a', NULL, NULL, 4)
                    """);
            execute("INSERT INTO k VALUES ('a'), ('b'), (NULL), ('z')");
            bindVariableService.setInt("min", 0);
            final ObjList<String> predicates = new ObjList<>();
            predicates.add("s NOT IN ('z') AND s IN (SELECT s FROM k) AND v > :min");
            predicates.add("s != 'z' AND s IN (SELECT s FROM k) AND v > :min");
            predicates.add("s NOT IN ('z') AND s IN (SELECT s FROM k) AND f = 'nope'");
            predicates.add("s NOT IN ('z', NULL) AND s IN (SELECT s FROM k) AND v > :min");
            for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_FORCE_SCALAR, SqlJitMode.JIT_MODE_DISABLED}) {
                sqlExecutionContext.setJitMode(mode);
                for (int i = 0; i < predicates.size(); i++) {
                    try (RecordCursorFactory factory = select("SELECT s, v FROM t WHERE " + predicates.getQuick(i)
                            + " LATEST ON ts PARTITION BY s")) {
                        Assert.assertFalse(factory.usesCompiledFilter());
                        for (int attempt = 0; attempt < 3; attempt++) {
                            assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary()
                                    .returns(i == 3 ? "s\tv\na\t10\nb\t20\n" : "s\tv\na\t10\nb\t20\n\t30\n");
                            Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testResultBufferBoundedAcrossLargeFrames() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertMemoryLeak(() -> {
            sqlExecutionContext.changePageFrameSizes(65_537, 65_537);
            try {
                setProperty(PropertyKey.CAIRO_PAGE_FRAME_ROWID_LIST_CAPACITY, 131_072);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1024 * 1024L);
                execute("""
                        CREATE TABLE jit_bound AS (
                          SELECT (x % 2)::STRING::SYMBOL s, (x % 2)::INT k, x v, timestamp_sequence(0, 1) ts
                          FROM long_sequence(65_537)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """);
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                for (String keys : new String[]{"k", "s"}) {
                    long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD);
                    try (RecordCursorFactory factory = select("SELECT v FROM jit_bound WHERE v > 0"
                            + " LATEST ON ts PARTITION BY " + keys)) {
                        Assert.assertTrue(factory.usesCompiledFilter());
                        for (int attempt = 0; attempt < 3; attempt++) {
                            batchCounter.reset();
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                long count = 0;
                                long sum = 0;
                                while (cursor.hasNext()) {
                                    count++;
                                    sum += cursor.getRecord().getLong(0);
                                }
                                Assert.assertEquals(2, count);
                                Assert.assertEquals(131_073, sum);
                                Assert.assertEquals(keys.equals("k") ? 33 : 1, batchCounter.jitBatches);
                                Assert.assertEquals(0, batchCounter.javaFallbackFrames);
                                long allocated = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - before;
                                long pointerBytes = 2L * configuration.getPageFrameReduceColumnListCapacity() * Long.BYTES;
                                Assert.assertTrue("native batch buffers: " + allocated,
                                        allocated > pointerBytes && allocated <= 2048L * Long.BYTES + pointerBytes);
                                cursor.toTop();
                                Assert.assertTrue(cursor.hasNext());
                            }
                            Assert.assertTrue(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) > before);
                            Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                        }
                    }
                    Assert.assertEquals(before, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD));
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testWideProjectionWithSparseMetadataIndexes() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertMemoryLeak(() -> {
            StringBuilder ddl = new StringBuilder("CREATE TABLE jit_sparse AS (SELECT (x % 2)::INT k, timestamp_sequence(0, 1) ts");
            for (int i = 0; i < 40; i++) {
                ddl.append(", x + ").append(i).append(" c").append(i);
            }
            ddl.append(" FROM long_sequence(4097)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute(ddl);
            sqlExecutionContext.changePageFrameSizes(4097, 4097);
            try {
                for (boolean isReversed : new boolean[]{false, true}) {
                    StringBuilder query = new StringBuilder("SELECT ");
                    StringBuilder expected = new StringBuilder();
                    for (int i = 0; i < 40; i++) {
                        int column = isReversed ? 39 - i : i;
                        if (i > 0) {
                            query.append(',');
                            expected.append('\t');
                        }
                        query.append('c').append(column);
                        expected.append('c').append(column);
                    }
                    expected.append('\n');
                    // Put both predicate columns late in query metadata, but change their physical indexes.
                    int first = isReversed ? 7 : 32;
                    int second = isReversed ? 0 : 39;
                    query.append(" FROM jit_sparse WHERE c").append(first).append(" > 0 AND c")
                            .append(second).append(" < ").append(4097 + second)
                            .append(" AND c").append(first).append(" != 0 LATEST ON ts PARTITION BY k");
                    for (long x = 4095; x <= 4096; x++) {
                        for (int i = 0; i < 40; i++) {
                            if (i > 0) {
                                expected.append('\t');
                            }
                            expected.append(x + (isReversed ? 39 - i : i));
                        }
                        expected.append('\n');
                    }
                    for (int mode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_FORCE_SCALAR, SqlJitMode.JIT_MODE_ENABLED}) {
                        sqlExecutionContext.setJitMode(mode);
                        try (RecordCursorFactory factory = select(query)) {
                            Assert.assertEquals(mode != SqlJitMode.JIT_MODE_DISABLED, factory.usesCompiledFilter());
                            batchCounter.reset();
                            assertFactory(factory).withContext(sqlExecutionContext).expectSize().returns(expected);
                            assertCompiledFilterRan(mode);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testSparseVarSizePredicatesWithIntervalAndReopen() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertMemoryLeak(() -> {
            StringBuilder ddl = new StringBuilder("CREATE TABLE jit_sparse_var AS (SELECT (x % 2)::INT k, timestamp_sequence(0, 1) ts");
            for (int i = 0; i < 32; i++) {
                ddl.append(", x + ").append(i).append(" c").append(i);
            }
            ddl.append("""
                    , CASE WHEN x % 2 = 0 THEN NULL ELSE 'abcdefghijklmno' END::VARCHAR vc,
                    CASE WHEN x % 2 = 0 THEN NULL ELSE 'str' END::STRING st,
                    from_base64(CASE WHEN x % 2 = 0 THEN NULL ELSE 'Ymlu' END) bn,
                    CASE WHEN x % 2 = 0 THEN 'x' ELSE 'y' END::CHAR ch,
                    '11111111-1111-1111-1111-111111111111'::UUID u
                    FROM long_sequence(6145)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute(ddl);
            StringBuilder query = new StringBuilder("SELECT ");
            StringBuilder header = new StringBuilder();
            for (int i = 0; i < 32; i++) {
                query.append('c').append(i).append(',');
                header.append('c').append(i).append('\t');
            }
            query.append("""
                    vc, st, bn, ch, u FROM jit_sparse_var
                    WHERE ts >= '1970-01-01T00:00:00.001024' AND ts < '1970-01-02'
                      AND ((vc IS NULL AND st IS NULL AND bn IS NULL AND ch = 'x')
                        OR (vc IS NOT NULL AND st IS NOT NULL AND bn IS NOT NULL AND ch = 'y'))
                      AND u = '11111111-1111-1111-1111-111111111111' AND c31 < :max
                    LATEST ON ts PARTITION BY k
                    """);
            header.append("vc\tst\tbn\tch\tu\n");
            sqlExecutionContext.changePageFrameSizes(8192, 8192);
            try {
                for (int mode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_FORCE_SCALAR, SqlJitMode.JIT_MODE_ENABLED}) {
                    sqlExecutionContext.setJitMode(mode);
                    bindVariableService.setLong("max", 6177);
                    try (RecordCursorFactory factory = select(query)) {
                        Assert.assertEquals(mode != SqlJitMode.JIT_MODE_DISABLED, factory.usesCompiledFilter());
                        for (long max : new long[]{6177, 4130, 6177}) {
                            bindVariableService.setLong("max", max);
                            StringBuilder expected = new StringBuilder(header);
                            for (long x = max - 33; x <= max - 32; x++) {
                                for (int i = 0; i < 32; i++) {
                                    expected.append(x + i).append('\t');
                                }
                                expected.append(x % 2 == 0 ? "\t\t\tx\t" : "abcdefghijklmno\tstr\t00000000 62 69 6e\ty\t")
                                        .append("11111111-1111-1111-1111-111111111111\n");
                            }
                            batchCounter.reset();
                            assertFactory(factory).withContext(sqlExecutionContext).expectSize().returns(expected);
                            assertCompiledFilterRan(mode);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    private void assertCompiledFilterRan(int jitMode) {
        if (jitMode == SqlJitMode.JIT_MODE_DISABLED) {
            Assert.assertEquals(0, batchCounter.jitBatches);
        } else {
            Assert.assertTrue(batchCounter.jitBatches > 0);
        }
        Assert.assertEquals(0, batchCounter.javaFallbackFrames);
        batchCounter.reset();
    }

    private void assertJitBatchesAfterSmallFrames(int smallPartitionCount, int smallPartitionRows) throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertMemoryLeak(() -> {
            sqlExecutionContext.changePageFrameSizes(1, 512);
            try {
                setProperty(PropertyKey.CAIRO_PAGE_FRAME_ROWID_LIST_CAPACITY, 32_768);
                execute("""
                        CREATE TABLE jit_small_frames AS (
                          SELECT (x % 2)::STRING::SYMBOL s, 'a'::SYMBOL t, 'b'::SYMBOL u, x v, timestamp_sequence(0, 1) ts
                          FROM long_sequence(4096)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """);
                for (int i = 0; i < smallPartitionCount; i++) {
                    execute("INSERT INTO jit_small_frames SELECT '0', 'a', 'b', x + "
                            + (4096 + i * smallPartitionRows) + ", timestamp_sequence("
                            + (i + 1) * 86_400_000_000L + ", 1) FROM long_sequence(" + smallPartitionRows + ")");
                }
                final String expected = "v\n4095\n" + (4096 + smallPartitionCount * smallPartitionRows) + "\n";
                ObjList<String> queries = new ObjList<>();
                queries.add("SELECT v FROM jit_small_frames WHERE v > 0 LATEST ON ts PARTITION BY s");
                queries.add("SELECT v FROM jit_small_frames WHERE v > 0 LATEST ON ts PARTITION BY s,t");
                queries.add("SELECT v FROM jit_small_frames WHERE v > 0 LATEST ON ts PARTITION BY s,t,u");
                queries.add("SELECT v FROM jit_small_frames WHERE v > 0 AND s IN ('0','1') LATEST ON ts PARTITION BY s");
                queries.add("SELECT v FROM jit_small_frames WHERE v > 0 AND s = '1' LATEST ON ts PARTITION BY s");
                queries.add("SELECT v FROM jit_small_frames WHERE v > 0 AND s != '0' LATEST ON ts PARTITION BY s");
                queries.add("SELECT v FROM jit_small_frames WHERE v > 0 AND s IN (SELECT '1'::STRING) LATEST ON ts PARTITION BY s");
                for (int mode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_FORCE_SCALAR, SqlJitMode.JIT_MODE_ENABLED}) {
                    sqlExecutionContext.setJitMode(mode);
                    for (int queryIndex = 0; queryIndex < queries.size(); queryIndex++) {
                        try (RecordCursorFactory factory = select(queries.getQuick(queryIndex))) {
                            Assert.assertEquals(mode != SqlJitMode.JIT_MODE_DISABLED, factory.usesCompiledFilter());
                            for (int attempt = 0; attempt < 3; attempt++) {
                                assertFactory(factory).withContext(sqlExecutionContext).sizeMayVary()
                                        .returns(queryIndex < 4 ? expected : "v\n4095\n");
                                Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                                assertCompiledFilterRan(mode);
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    private static class BatchCounter implements LatestByCompiledFilter.BatchObserver {
        private long javaFallbackFrames;
        private long jitBatches;

        @Override
        public void onJavaFallbackFrame() {
            javaFallbackFrames++;
        }

        @Override
        public void onJitBatch() {
            jitBatches++;
        }

        private void reset() {
            javaFallbackFrames = 0;
            jitBatches = 0;
        }
    }
}
