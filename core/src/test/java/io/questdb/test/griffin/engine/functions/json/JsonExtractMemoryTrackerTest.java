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

package io.questdb.test.griffin.engine.functions.json;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryRegistry;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.constants.VarcharConstant;
import io.questdb.griffin.engine.functions.json.JsonExtractFunction;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * Verifies per-query {@link MemoryTracker} accounting and {@link io.questdb.griffin.SqlExecutionResource}
 * cleanup for {@link JsonExtractFunction} across operators that omit {@link Function#cursorClosed()},
 * parallel scan filters, LATERAL re-initialization, and suspended/stale registry owners.
 */
public class JsonExtractMemoryTrackerTest extends AbstractCairoTest {

    @Test
    public void testCachedGroupByDeflatesAndEnforcesMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            createLargeJsonTable("tg", 512 * 1024, 4);

            final String sumSql = "SELECT sum(json_extract(d, '$.n')::long) total FROM tg";
            final String keyedSql = "SELECT json_extract(d, '$.k') k, count() cnt FROM tg GROUP BY 1";

            // First exercise Async Group By (parallel group-by enabled by default) on sumSql.
            assertQuery(sumSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Async Group By workers: 1
                              vectorized: false
                              values: [sum(json_extract())]
                              filter: null
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: tg
                            """)
                    .returns("""
                            total
                            4
                            """);
            assertCachedGroupByTrackingAndOom(sumSql, "total\n4\n");

            // Now disable parallel group-by so both non-keyed GroupByNotKeyedRecordCursorFactory
            // and keyed GroupByRecordCursorFactory (neither of which calls cursorClosed()) are covered.
            final boolean prevParallelGroupBy = sqlExecutionContext.isParallelGroupByEnabled();
            sqlExecutionContext.setParallelGroupByEnabled(false);
            try {
                assertQuery(sumSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlan("""
                                GroupBy vectorized: false
                                  values: [sum(json_extract())]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: tg
                                """)
                        .returns("""
                                total
                                4
                                """);

                assertQuery(keyedSql)
                        .noLeakCheck()
                        .expectSize()
                        .withPlan("""
                                VirtualRecord
                                  functions: [k,cnt]
                                    GroupBy vectorized: false
                                      keys: [k]
                                      values: [count(*)]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: tg
                                """)
                        .returns("""
                                k\tcnt
                                hit\t4
                                """);

                assertCachedGroupByTrackingAndOom(sumSql, "total\n4\n");
                assertCachedGroupByTrackingAndOom(keyedSql, "k\tcnt\nhit\t4\n");
            } finally {
                sqlExecutionContext.setParallelGroupByEnabled(prevParallelGroupBy);
            }
        });
    }

    @Test
    public void testExecutionWithoutRegistryDoesNotChargeTracker() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_048_576L);
            final MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(
                    sqlExecutionContext.getSecurityContext(),
                    1L,
                    MemoryTrackerWorkload.QUERY
            );
            sqlExecutionContext.setMemoryTracker(tracker);
            try (Function function = newExtract(ColumnType.VARCHAR, "{\"k\":\"hello\"}", "$.k")) {
                Assert.assertNull(sqlExecutionContext.getExecutionResources());
                function.init(null, sqlExecutionContext);
                final Utf8Sequence value = function.getVarcharA(null);
                Assert.assertNotNull(value);
                TestUtils.assertEquals("hello", value.toString());
                // No SqlExecutionResources owns cleanup before the tracker closes,
                // so the function must not charge an unmanaged tracker.
                Assert.assertEquals(0L, tracker.getUsed());
            } finally {
                sqlExecutionContext.setMemoryTracker(null);
                tracker.close();
            }
        });
    }

    @Test
    public void testParallelWhereFilterChargesMemoryTracker() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 100);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool(4);
            TestUtils.setupWorkerPool(pool, engine);
            pool.start();
            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 4)
                    .with(AllowAllSecurityContext.INSTANCE, bindVariableService, null, -1, null)) {
                createLargeJsonTable("tw_json", 512 * 1024, 8);

                final String sql = "SELECT x FROM tw_json WHERE json_extract(d, '$.k') = 'hit'";
                final String expected = """
                        x
                        1
                        2
                        3
                        4
                        5
                        6
                        7
                        8
                        """;
                assertQuery(sql)
                        .withContext(ctx)
                        .noLeakCheck()
                        .withPlan("""
                                SelectedRecord
                                    Async Filter workers: 4
                                      filter: json_extract()='hit'
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: tw_json
                                """)
                        .returns(expected);

                try (RecordCursorFactory factory = select(sql, ctx)) {
                    final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                    final long defBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);

                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512 * 1024L);
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        //noinspection StatementWithEmptyBody
                        while (cursor.hasNext()) {
                        }
                        Assert.fail("expected query memory limit exceeded in parallel WHERE json_extract");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isOutOfMemory());
                        TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                    }
                    Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                    Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);

                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        assertCursorTwoPass(expected, cursor, factory.getMetadata());
                    }
                    Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                    Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
                }
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testRepeatedInitWithinSameExecutionReusesAndReleasesBuffers() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Direct repeated init() within one registered execution must keep warm buffers intact
            //    (no deflate/realloc churn) and must not duplicate-register with SqlExecutionResources.
            final QueryRegistry registry = engine.getQueryRegistry();
            final long sinkBeforeDirect = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
            final long defBeforeDirect = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
            final String doc = buildStructuredDoc(64 * 1024);

            final long queryId = registry.registerOwner("reinit", sqlExecutionContext);
            try {
                final MemoryTracker tracker = sqlExecutionContext.getMemoryTracker();
                Assert.assertNotNull(tracker);
                try (Function fn = newExtract(ColumnType.VARCHAR, doc, "$.k")) {
                    fn.init(null, sqlExecutionContext);
                    TestUtils.assertEquals("hit", fn.getVarcharA(null).toString());
                    final long usedAfterFirst = tracker.getUsed();
                    final int registeredAfterFirst = sqlExecutionContext.getExecutionResources().size();
                    Assert.assertTrue(usedAfterFirst > 0L);
                    Assert.assertEquals(2, registeredAfterFirst);

                    // Re-initializing within the same execution leaves buffers warm and charged once.
                    fn.init(null, sqlExecutionContext);
                    Assert.assertEquals(usedAfterFirst, tracker.getUsed());
                    Assert.assertEquals(registeredAfterFirst, sqlExecutionContext.getExecutionResources().size());
                    TestUtils.assertEquals("hit", fn.getVarcharA(null).toString());
                    Assert.assertEquals(usedAfterFirst, tracker.getUsed());

                    // cursorClosed() deflates, and a subsequent init() in the same execution re-attaches the tracker.
                    fn.cursorClosed();
                    Assert.assertEquals(0L, tracker.getUsed());
                    fn.init(null, sqlExecutionContext);
                    Assert.assertEquals(registeredAfterFirst, sqlExecutionContext.getExecutionResources().size());
                    TestUtils.assertEquals("hit", fn.getVarcharA(null).toString());
                    Assert.assertEquals(usedAfterFirst, tracker.getUsed());
                }
                Assert.assertEquals(0L, tracker.getUsed());
            } finally {
                if (registry.getEntry(queryId) != null) {
                    registry.unregister(queryId, sqlExecutionContext);
                }
            }
            Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBeforeDirect);
            Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBeforeDirect);

            // 2. End-to-end correlated LATERAL query with json_extract() deflates cleanly across runs.
            execute("CREATE TABLE outer_t AS (SELECT x::INT id FROM long_sequence(5))");
            createLargeJsonTable("inner_t", 64 * 1024, 3);

            final String sql = """
                    SELECT o.id, s.total
                    FROM outer_t o
                    CROSS JOIN LATERAL (
                        SELECT sum(json_extract(i.d, '$.n')::long) total
                        FROM inner_t i
                        WHERE i.x <= o.id
                    ) s
                    ORDER BY o.id
                    """;
            final String expected = """
                    id\ttotal
                    1\t1
                    2\t2
                    3\t3
                    4\t3
                    5\t3
                    """;
            assertQuery(sql)
                    .noLeakCheck()
                    .withPlanContaining("GroupBy", "sum(json_extract())")
                    .returns(expected);

            final long sinkBeforeFactory = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
            final long defBeforeFactory = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
            try (RecordCursorFactory factory = select(sql)) {
                final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                final long defBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
                for (int run = 0; run < 2; run++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertCursorTwoPass(expected, cursor, factory.getMetadata());
                    }
                    Assert.assertTrue(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore <= 64L);
                    Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
                }
            }
            Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBeforeFactory);
            Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBeforeFactory);
        });
    }

    @Test
    public void testStaleAndSuspendedOwnersKeepSeparateTrackers() throws Exception {
        assertMemoryLeak(() -> {
            final QueryRegistry registry = engine.getQueryRegistry();
            final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
            final long defBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
            final String doc = buildStructuredDoc(64 * 1024);

            final long first = registry.registerOwner("first", sqlExecutionContext);
            final MemoryTracker firstTracker = sqlExecutionContext.getMemoryTracker();
            long second = -1;
            try (Function fn = newExtract(ColumnType.VARCHAR, doc, "$.k")) {
                fn.init(null, sqlExecutionContext);
                TestUtils.assertEquals("hit", fn.getVarcharA(null).toString());
                TestUtils.assertEquals("hit", fn.getVarcharB(null).toString());
                Assert.assertTrue(firstTracker.getUsed() > 0L);
                registry.unmountOwner(first, sqlExecutionContext);

                // Second execution re-initializes the same function while the first owner is unmounted:
                // init() must deflate against firstTracker before binding secondTracker.
                second = registry.registerOwner("second", sqlExecutionContext);
                final MemoryTracker secondTracker = sqlExecutionContext.getMemoryTracker();
                fn.init(null, sqlExecutionContext);
                Assert.assertEquals(0L, firstTracker.getUsed());
                TestUtils.assertEquals("hit", fn.getVarcharA(null).toString());
                final long secondUsed = secondTracker.getUsed();
                Assert.assertTrue(secondUsed > 0L);
                registry.unmountOwner(second, sqlExecutionContext);

                // Unregistering first owner must not disturb second owner's buffers or tracker.
                registry.mountOwner(first, sqlExecutionContext);
                registry.unregister(first, sqlExecutionContext);
                Assert.assertEquals(secondUsed, secondTracker.getUsed());

                registry.mountOwner(second, sqlExecutionContext);
                registry.unregister(second, sqlExecutionContext);
                Assert.assertEquals(0L, secondTracker.getUsed());
                Assert.assertTrue(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore <= 64L);
                Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
            } finally {
                if (registry.getEntry(first) != null) {
                    registry.unregister(first, sqlExecutionContext);
                }
                if (second > -1 && registry.getEntry(second) != null) {
                    registry.unregister(second, sqlExecutionContext);
                }
            }
            Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
            Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);

            // Closing the function before its registered execution ends must leave
            // SqlExecutionResources.close() -> state.clear() -> deflate() safe (no NPE, 0 tracker usage).
            final long third = registry.registerOwner("third", sqlExecutionContext);
            final MemoryTracker thirdTracker = sqlExecutionContext.getMemoryTracker();
            try {
                try (Function fn = newExtract(ColumnType.VARCHAR, doc, "$.k")) {
                    fn.init(null, sqlExecutionContext);
                    TestUtils.assertEquals("hit", fn.getVarcharA(null).toString());
                    Assert.assertTrue(thirdTracker.getUsed() > 0L);
                }
                Assert.assertEquals(0L, thirdTracker.getUsed());
            } finally {
                if (registry.getEntry(third) != null) {
                    registry.unregister(third, sqlExecutionContext);
                }
            }
            Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
            Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
        });
    }

    @Test
    public void testStateBAndTypedExtractionsChargeMemoryTracker() throws Exception {
        assertMemoryLeak(() -> {
            createLargeJsonTable("tt", 256 * 1024, 3);

            // Self-comparison / ORDER BY exercises stateB (getVarcharB); typed casts exercise
            // TIMESTAMP/DATE/IPv4/INT/DOUBLE stateA paths.
            final String sql = """
                    SELECT
                        x,
                        json_extract(d, '$.k') k,
                        json_extract(d, '$.n')::int ni,
                        json_extract(d, '$.ts')::timestamp tsv,
                        json_extract(d, '$.ip')::ipv4 ipv
                    FROM tt
                    WHERE json_extract(d, '$.k') = json_extract(d, '$.k2')
                    ORDER BY k, x
                    """;
            final String expected = """
                    x\tk\tni\ttsv\tipv
                    1\thit\t1\t2024-01-01T00:00:00.000000Z\t10.0.0.1
                    2\thit\t1\t2024-01-01T00:00:00.000000Z\t10.0.0.1
                    3\thit\t1\t2024-01-01T00:00:00.000000Z\t10.0.0.1
                    """;
            assertQuery(sql)
                    .noLeakCheck()
                    .returns(expected);

            try (RecordCursorFactory factory = select(sql)) {
                final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                final long defBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);

                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256 * 1024L);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    //noinspection StatementWithEmptyBody
                    while (cursor.hasNext()) {
                    }
                    Assert.fail("expected query memory limit exceeded");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                }
                Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);

                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertCursorTwoPass(expected, cursor, factory.getMetadata());
                }
                Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
            }
        });
    }

    @Test
    public void testSwitchFunctionDeflatesAndRecyclesMemoryTracker() throws Exception {
        assertMemoryLeak(() -> {
            createLargeJsonTable("tsw", 256 * 1024, 3);
            final String sql = "SELECT x, switch(x, 1, json_extract(d, '$.k'), 2, json_extract(d, '$.k2'), 'other') v FROM tsw";
            final String expected = """
                    x\tv
                    1\thit
                    2\thit
                    3\tother
                    """;
            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);

            final long sinkBeforeFactory = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
            final long defBeforeFactory = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
            try (RecordCursorFactory factory = select(sql)) {
                final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                final long defBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
                for (int run = 0; run < 3; run++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertCursorTwoPass(expected, cursor, factory.getMetadata());
                    }
                    // SwitchFunction does not forward cursorClosed(), so only the two 32 B path pointers
                    // remain until factory.close() while the 256 KiB+ document buffers deflate via SqlExecutionResource.
                    Assert.assertTrue(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore <= 128L);
                    Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
                }
            }
            Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBeforeFactory);
            Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBeforeFactory);
        });
    }

    private static String buildStructuredDoc(int targetBytes) {
        final StringBuilder sb = new StringBuilder(targetBytes + 128);
        sb.append("{\"rows\":[");
        final String item = "{\"a\":1,\"b\":\"xy\"}";
        for (int i = 0; sb.length() + item.length() + 120 < targetBytes; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(item);
        }
        sb.append("],\"n\":1,\"k\":\"hit\",\"k2\":\"hit\",\"ts\":\"2024-01-01T00:00:00.000000Z\",\"ip\":\"10.0.0.1\"}");
        return sb.toString();
    }

    private static void createLargeJsonTable(String tableName, int docBytes, int partitionCount) throws Exception {
        execute("CREATE TABLE " + tableName + " (x INT, d VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        final Utf8String doc = new Utf8String(buildStructuredDoc(docBytes));
        final TableToken token = engine.verifyTableName(tableName);
        final long baseDay = 1_704_067_200_000_000L;
        try (TableWriter writer = engine.getWriter(token, "test-json-extract-mt")) {
            for (int p = 0; p < partitionCount; p++) {
                final TableWriter.Row row = writer.newRow(baseDay + p * 86_400_000_000L);
                row.putInt(0, p + 1);
                row.putVarchar(1, doc);
                row.append();
            }
            writer.commit();
        }
    }

    private static Function newExtract(int targetType, String json, String path) {
        return new JsonExtractFunction(
                targetType,
                new VarcharConstant(new Utf8String(json)),
                new VarcharConstant(new Utf8String(path)),
                configuration.getStrFunctionMaxBufferLength()
        );
    }

    private void assertCachedGroupByTrackingAndOom(String sql, String expected) throws Exception {
        final long sinkBeforeFactory = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
        final long defBeforeFactory = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
        try (RecordCursorFactory factory = select(sql)) {
            final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
            final long defBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);

            // Repeated executions reuse the cached factory and recycle the pooled PerQueryMemoryTracker;
            // SqlExecutionResource must deflate document buffers even when GroupBy omits cursorClosed().
            for (int run = 0; run < 3; run++) {
                long usedWhileOpen;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertCursorTwoPass(expected, cursor, factory.getMetadata());
                    final MemoryTracker tracker = sqlExecutionContext.getMemoryTracker();
                    Assert.assertNotNull(tracker);
                    usedWhileOpen = tracker.getUsed();
                }
                Assert.assertTrue("expected tracked JSON buffers while open, used=" + usedWhileOpen, usedWhileOpen > 2L * 1024 * 1024);
                // Only the tiny constant path pointer sink(s) may remain until factory.close().
                final long retainedSink = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore;
                Assert.assertTrue("unexpected retained UTF8 sink bytes=" + retainedSink, retainedSink <= 128L);
                Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
            }

            // A 512 KiB limit rejects the 512 KiB JSON document (parser alone requires ~2.5 MiB)
            // and leaves the cached factory reusable after lifting the limit.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512 * 1024L);
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                //noinspection StatementWithEmptyBody
                while (cursor.hasNext()) {
                }
                Assert.fail("expected query memory limit exceeded for " + sql);
            } catch (CairoException e) {
                Assert.assertTrue(e.isOutOfMemory());
                TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
            }
            Assert.assertTrue(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore <= 128L);
            Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);

            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                assertCursorTwoPass(expected, cursor, factory.getMetadata());
            }
            Assert.assertTrue(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore <= 128L);
            Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
        }
        Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBeforeFactory);
        Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBeforeFactory);
    }
}
