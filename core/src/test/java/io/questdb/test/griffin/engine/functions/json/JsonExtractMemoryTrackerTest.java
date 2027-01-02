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
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryRegistry;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.IntFunction;
import io.questdb.griffin.engine.functions.MultiArgFunction;
import io.questdb.griffin.engine.functions.QuaternaryFunction;
import io.questdb.griffin.engine.functions.TernaryFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.VarcharFunction;
import io.questdb.griffin.engine.functions.constants.VarcharConstant;
import io.questdb.griffin.engine.functions.json.JsonExtractFunction;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.json.SimdJsonParser;
import io.questdb.std.json.SimdJsonResult;
import io.questdb.std.str.DirectUtf8Sink;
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
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |  1 | └─Table Scan | tg    |       1 |
                            ---------------------------------------
                            
                              0 - values: [sum(json_extract(d, '$.n', 6)) AS total]
                            """)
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
                        .withBatchPlan("""
                                ---------------------------------------
                                | Id | Operation    | Table | Workers |
                                ---------------------------------------
                                |  0 | Group By     |       |       1 |
                                |  1 | └─Table Scan | tg    |       1 |
                                ---------------------------------------
                                
                                  0 - values: [sum(json_extract(d, '$.n', 6)) AS total]
                                """)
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
                        .withBatchPlan("""
                                ---------------------------------------
                                | Id | Operation    | Table | Workers |
                                ---------------------------------------
                                |  0 | Group By     |       |       1 |
                                |  1 | └─Table Scan | tg    |       1 |
                                ---------------------------------------
                                
                                  0 - keys: [json_extract(d, '$.k') AS k]
                                      values: [count() AS cnt]
                                """)
                        .withPlan("""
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
    public void testPaddedJsonOver2GiBThrowsOverflowWithoutAllocating() throws Exception {
        assertMemoryLeak(() -> {
            final int maxPaddedInput = Integer.MAX_VALUE - SimdJsonParser.SIMDJSON_PADDING;
            final Utf8String smallDoc = new Utf8String("{\"a\":42,\"k\":\"hit\"}");
            final Utf8Sequence[] activeDoc = new Utf8Sequence[1];
            final Function docFn = new VarcharFunction() {
                @Override
                public Utf8Sequence getVarcharA(Record rec) {
                    return activeDoc[0];
                }

                @Override
                public Utf8Sequence getVarcharB(Record rec) {
                    return activeDoc[0];
                }
            };

            final QueryRegistry registry = engine.getQueryRegistry();
            final long sinkBeforeAll = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
            final long defBeforeAll = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);

            // Exercise both untracked (default config) and tracked (64 KiB limit) executions,
            // covering Row 1 (jsonSink == null) and Row 2+ (jsonSink != null) across stateA and stateB.
            for (long memLimit : new long[]{0L, 64L * 1024}) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, memLimit);
                final long queryId = memLimit > 0 ? registry.registerOwner("json-extract-2gib", sqlExecutionContext) : -1L;
                try {
                    final MemoryTracker tracker = memLimit > 0 ? sqlExecutionContext.getMemoryTracker() : null;
                    for (boolean isWarmFirstRow : new boolean[]{false, true}) {
                        for (int overflowSize : new int[]{maxPaddedInput + 1, 2_147_483_600, Integer.MAX_VALUE}) {
                            // 1. Typed INT extraction (stateA)
                            try (JsonExtractFunction fn = new JsonExtractFunction(
                                    ColumnType.INT,
                                    docFn,
                                    new VarcharConstant(new Utf8String("$.a")),
                                    4096
                            )) {
                                fn.init(null, sqlExecutionContext);
                                if (isWarmFirstRow) {
                                    activeDoc[0] = smallDoc;
                                    Assert.assertEquals(42, fn.getInt(null));
                                }
                                final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                                final long usedBefore = tracker != null ? tracker.getUsed() : 0L;
                                activeDoc[0] = syntheticJsonSequence(overflowSize, "{\"a\":1}");
                                try {
                                    fn.getInt(null);
                                    Assert.fail("expected buffer overflow for size=" + overflowSize + ", warm=" + isWarmFirstRow);
                                } catch (CairoException e) {
                                    Assert.assertTrue(e.isCritical());
                                    TestUtils.assertContains(e.getFlyweightMessage(), "buffer overflow, buffer capacity is requested to be over 2 GiB");
                                }
                                Assert.assertEquals(sinkBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK));
                                if (tracker != null) {
                                    Assert.assertEquals(usedBefore, tracker.getUsed());
                                }
                                // Function stays usable after the overflow error.
                                activeDoc[0] = smallDoc;
                                Assert.assertEquals(42, fn.getInt(null));
                            }

                            // 2. VARCHAR extraction via stateB (getVarcharB)
                            try (JsonExtractFunction fn = new JsonExtractFunction(
                                    ColumnType.VARCHAR,
                                    docFn,
                                    new VarcharConstant(new Utf8String("$.k")),
                                    4096
                            )) {
                                fn.init(null, sqlExecutionContext);
                                if (isWarmFirstRow) {
                                    activeDoc[0] = smallDoc;
                                    TestUtils.assertEquals("hit", fn.getVarcharB(null).toString());
                                }
                                final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                                activeDoc[0] = syntheticJsonSequence(overflowSize, "{\"k\":\"v\"}");
                                try {
                                    fn.getVarcharB(null);
                                    Assert.fail("expected buffer overflow on stateB for size=" + overflowSize + ", warm=" + isWarmFirstRow);
                                } catch (CairoException e) {
                                    Assert.assertTrue(e.isCritical());
                                    TestUtils.assertContains(e.getFlyweightMessage(), "buffer overflow, buffer capacity is requested to be over 2 GiB");
                                }
                                // Only destUtf8Sink (<= 4096 B) may have opened before initPaddedJsonSlow; jsonSink must not allocate.
                                Assert.assertTrue(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore <= 4096L);
                                activeDoc[0] = smallDoc;
                                TestUtils.assertEquals("hit", fn.getVarcharB(null).toString());
                            }
                        }

                        // Exact boundary Integer.MAX_VALUE - SIMDJSON_PADDING fits within 2 GiB:
                        // under a 64 KiB tracker it passes the overflow check and fails on MemoryTracker
                        // without allocating native memory.
                        if (tracker != null) {
                            try (JsonExtractFunction fn = new JsonExtractFunction(
                                    ColumnType.INT,
                                    docFn,
                                    new VarcharConstant(new Utf8String("$.a")),
                                    4096
                            )) {
                                fn.init(null, sqlExecutionContext);
                                if (isWarmFirstRow) {
                                    activeDoc[0] = smallDoc;
                                    Assert.assertEquals(42, fn.getInt(null));
                                }
                                final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                                activeDoc[0] = syntheticJsonSequence(maxPaddedInput, "{\"a\":1}");
                                try {
                                    fn.getInt(null);
                                    Assert.fail("expected query memory limit exceeded at exact max boundary, warm=" + isWarmFirstRow);
                                } catch (CairoException e) {
                                    Assert.assertTrue(e.isOutOfMemory());
                                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                                }
                                Assert.assertEquals(sinkBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK));
                                activeDoc[0] = smallDoc;
                                Assert.assertEquals(42, fn.getInt(null));
                            }
                        }
                    }
                    if (tracker != null) {
                        Assert.assertEquals(0L, tracker.getUsed());
                    }
                } finally {
                    if (queryId >= 0 && registry.getEntry(queryId) != null) {
                        registry.unregister(queryId, sqlExecutionContext);
                    }
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                }
            }

            Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBeforeAll);
            Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBeforeAll);
        });
    }

    @Test
    public void testParallelWhereAndGroupByBindJsonExtractParsesOnceAndDeflatesInInit() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 8);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 8);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE tb AS (
                        SELECT
                            x::int x,
                            (x % 4)::int k,
                            (1_704_067_200_000_000L + (x - 1) * 1_000_000L)::timestamp ts2,
                            (1_704_067_200_000_000L + (x - 1) * 1_000_000L)::timestamp ts
                        FROM long_sequence(64)
                    ) TIMESTAMP(ts) PARTITION BY NONE
                    """);
            execute("CREATE TABLE tb_empty (x INT, ts2 TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY NONE");

            final String doc192k = buildBindDoc(196_608, 42, true, "2024-01-01T00:00:05.000000Z", "not_a_byte");
            final String doc192kAlt = buildBindDoc(196_608, 7, false, "2024-01-01T00:00:02.000000Z", "12");

            final TestWorkerPool pool4 = new TestWorkerPool(4);
            TestUtils.setupWorkerPool(pool4, engine);
            pool4.start();
            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 4)
                    .with(AllowAllSecurityContext.INSTANCE, bindVariableService, null, -1, null)) {
                bindVariableService.clear();
                bindVariableService.setVarchar(0, new Utf8String(doc192k));

                // 2 MiB fits one 192 KiB JSON parse (~1.2 MiB peak) but rejects 5x parallel parses (~5.9 MiB).
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L * 1024 * 1024);
                try {
                    for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                        ctx.setJitMode(jitMode);

                        assertBindQueryParsesOnceAndDeflatesInInit(
                                ctx,
                                "SELECT x FROM tb WHERE x = json_extract($1, '$.a')::int",
                                "Async",
                                "x\n42\n",
                                true,
                                false
                        );
                        assertBindQueryParsesOnceAndDeflatesInInit(
                                ctx,
                                "SELECT x FROM tb_empty WHERE x = json_extract($1, '$.a')::int",
                                "Async",
                                "x\n",
                                true,
                                false
                        );
                        assertBindQueryParsesOnceAndDeflatesInInit(
                                ctx,
                                "SELECT x FROM tb WHERE ts2 = json_extract($1, '$.ts')::timestamp",
                                "Async",
                                "x\n6\n",
                                true,
                                false
                        );
                        assertBindQueryParsesOnceAndDeflatesInInit(
                                ctx,
                                "SELECT x FROM tb WHERE x = json_extract($1, '$.a')::int + 1",
                                "Async",
                                "x\n43\n",
                                true,
                                false
                        );
                        assertBindQueryParsesOnceAndDeflatesInInit(
                                ctx,
                                "SELECT x FROM tb WHERE x < 0 AND json_extract($1, '$.b')::boolean",
                                "Async",
                                "x\n",
                                true,
                                false
                        );
                    }

                    ctx.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                    assertBindQueryParsesOnceAndDeflatesInInit(
                            ctx,
                            "SELECT CASE WHEN x < 0 THEN json_extract($1, '$.a')::int ELSE 0 END r FROM tb LIMIT 3",
                            null,
                            "r\n0\n0\n0\n",
                            true,
                            true
                    );
                    assertBindQueryParsesOnceAndDeflatesInInit(
                            ctx,
                            "SELECT k, sum(x + json_extract($1, '$.a')::int) s FROM tb GROUP BY k ORDER BY k",
                            "Async Group By",
                            """
                                    k\ts
                                    0\t1216
                                    1\t1168
                                    2\t1184
                                    3\t1200
                                    """,
                            false,
                            true
                    );

                    // Rebind a single compiled parallel WHERE factory across OK -> deferred ERR -> OK.
                    final boolean isBatch = ctx.getQueryEngine() == QueryEngine.BATCH;
                    try (RecordCursorFactory factory = select(
                            "SELECT x FROM tb WHERE x = 100 AND json_extract($1, '$.s')::decimal(4, 0) > 0m",
                            ctx
                    )) {
                        bindVariableService.setVarchar(0, new Utf8String(doc192kAlt));
                        long parsersBefore = SimdJsonParser.getTotalOpenCount();
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            assertCursorTwoPass("x\n", cursor, factory.getMetadata());
                        }
                        if (isBatch) {
                            // Batch evaluates json_extract natively in Rust without opening Java SimdJsonParser.
                            Assert.assertEquals(0L, SimdJsonParser.getTotalOpenCount() - parsersBefore);
                        } else {
                            Assert.assertEquals(1L, SimdJsonParser.getTotalOpenCount() - parsersBefore);
                        }

                        // Deferred ImplicitCastException on unreached branch: owner parses once, workers skip eval.
                        bindVariableService.setVarchar(0, new Utf8String(doc192k));
                        parsersBefore = SimdJsonParser.getTotalOpenCount();
                        final long openParsersBefore = SimdJsonParser.getOpenCount();
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            assertCursorTwoPass("x\n", cursor, factory.getMetadata());
                        }
                        if (isBatch) {
                            Assert.assertEquals(0L, SimdJsonParser.getTotalOpenCount() - parsersBefore);
                        } else {
                            Assert.assertEquals(1L, SimdJsonParser.getTotalOpenCount() - parsersBefore);
                        }
                        Assert.assertEquals(openParsersBefore, SimdJsonParser.getOpenCount());

                        // Back to OK on the same compiled factory.
                        bindVariableService.setVarchar(0, new Utf8String(doc192kAlt));
                        parsersBefore = SimdJsonParser.getTotalOpenCount();
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            assertCursorTwoPass("x\n", cursor, factory.getMetadata());
                        }
                        if (isBatch) {
                            Assert.assertEquals(0L, SimdJsonParser.getTotalOpenCount() - parsersBefore);
                        } else {
                            Assert.assertEquals(1L, SimdJsonParser.getTotalOpenCount() - parsersBefore);
                        }
                    }

                    // Reached deferred error across parallel workers throws ImplicitCastException and leaks nothing.
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16L * 1024 * 1024);
                    bindVariableService.setVarchar(0, new Utf8String(doc192k));
                    try (RecordCursorFactory factory = select(
                            "SELECT x FROM tb WHERE x > 0 AND json_extract($1, '$.s')::decimal(4, 0) > 0m",
                            ctx
                    )) {
                        final long openParsersBefore = SimdJsonParser.getOpenCount();
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            //noinspection StatementWithEmptyBody
                            while (cursor.hasNext()) {
                            }
                            Assert.fail("expected ImplicitCastException on reached parallel bind cast");
                        } catch (ImplicitCastException expected) {
                            TestUtils.assertContains(expected.getFlyweightMessage(), "not_a_byte");
                        }
                        Assert.assertEquals(openParsersBefore, SimdJsonParser.getOpenCount());
                    }
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L * 1024 * 1024);

                    // Correlated LATERAL re-init with folded bind json_extract returns exact rows and leaks nothing.
                    bindVariableService.setVarchar(0, new Utf8String(doc192k));
                    assertQuery("""
                            SELECT o.x, s.cnt
                            FROM (SELECT x FROM tb WHERE x <= 3) o
                            CROSS JOIN LATERAL (
                                SELECT count() cnt
                                FROM tb i
                                WHERE i.x <= o.x + json_extract($1, '$.a')::int
                            ) s
                            ORDER BY o.x
                            """)
                            .withContext(ctx)
                            .noLeakCheck()
                            .returns("""
                                    x\tcnt
                                    1\t43
                                    2\t44
                                    3\t45
                                    """);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                }
            } finally {
                pool4.halt();
            }

            // 16 workers with a 950 KiB JSON bind doc under a 16 MiB query memory limit:
            // previously needed 17 * ~6.5 MiB (~110 MiB) and OOM'd; now parses once (~6.5 MiB peak, 0 while open).
            final String doc950k = buildBindDoc(972_800, 42, true, "2024-01-01T00:00:05.000000Z", "12");
            final TestWorkerPool pool16 = new TestWorkerPool(16);
            TestUtils.setupWorkerPool(pool16, engine);
            pool16.start();
            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 16)
                    .with(AllowAllSecurityContext.INSTANCE, bindVariableService, null, -1, null)) {
                ctx.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                bindVariableService.clear();
                bindVariableService.setVarchar(0, new Utf8String(doc950k));
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16L * 1024 * 1024);
                try {
                    assertBindQueryParsesOnceAndDeflatesInInit(
                            ctx,
                            "SELECT x FROM tb WHERE ts2 = json_extract($1, '$.ts')::timestamp",
                            "Async",
                            "x\n6\n",
                            true,
                            false
                    );
                    assertBindQueryParsesOnceAndDeflatesInInit(
                            ctx,
                            "SELECT x FROM tb_empty WHERE ts2 = json_extract($1, '$.ts')::timestamp",
                            "Async",
                            "x\n",
                            true,
                            false
                    );
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                }
            } finally {
                pool16.halt();
            }
        });
    }

    @Test
    public void testTypedDateTimestampIPv4DestSinkBoundedAndRejectsTruncatedStrings() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Direct padded 256 KiB JSON input: destUtf8Sink stays capped at 128 bytes instead of
            //    growing to 256 KiB for DATE, TIMESTAMP, TIMESTAMP_NS, and IPv4.
            final String largeDoc = buildBindDoc(262_144, 1, true, "2024-01-01T00:00:00.123456Z", "10.20.30.40");
            try (DirectUtf8Sink paddedJson = new DirectUtf8Sink(largeDoc.length() + SimdJsonParser.SIMDJSON_PADDING)) {
                paddedJson.put(largeDoc);
                final Function paddedJsonFn = new VarcharFunction() {
                    @Override
                    public Utf8Sequence getVarcharA(Record rec) {
                        return paddedJson;
                    }

                    @Override
                    public Utf8Sequence getVarcharB(Record rec) {
                        return paddedJson;
                    }
                };
                final int maxBuf = configuration.getStrFunctionMaxBufferLength();
                for (int targetType : new int[]{ColumnType.DATE, ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO, ColumnType.IPv4}) {
                    final String path = targetType == ColumnType.IPv4 ? "$.s" : "$.ts";
                    final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                    try (JsonExtractFunction fn = new JsonExtractFunction(
                            targetType,
                            paddedJsonFn,
                            new VarcharConstant(new Utf8String(path)),
                            maxBuf
                    )) {
                        fn.init(null, sqlExecutionContext);
                        switch (targetType) {
                            case ColumnType.DATE -> Assert.assertEquals(1_704_067_200_123L, fn.getDate(null));
                            case ColumnType.TIMESTAMP_MICRO ->
                                    Assert.assertEquals(1_704_067_200_123_456L, fn.getTimestamp(null));
                            case ColumnType.TIMESTAMP_NANO ->
                                    Assert.assertEquals(1_704_067_200_123_456_000L, fn.getTimestamp(null));
                            case ColumnType.IPv4 ->
                                    Assert.assertEquals(Numbers.parseIPv4("10.20.30.40"), fn.getIPv4(null));
                            default -> Assert.fail("unexpected type: " + targetType);
                        }
                        final long sinkDelta = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore;
                        Assert.assertTrue(
                                "expected bounded destUtf8Sink for " + ColumnType.nameOf(targetType) + ", got " + sinkDelta,
                                sinkDelta <= 512L
                        );
                    }
                    Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                }
            }

            // 2. Truncated strings with valid date/timestamp/IPv4 prefixes must return NULL rather
            //    than silently parsing a truncated prefix (both at the 128-byte cap and small maxSize).
            final String longDate = "2024-01-01T12:00:00Z" + "x".repeat(120);
            final String longIp = "10.20.30.40" + "x".repeat(120);
            final String truncatedJson = "{\"d\":\"" + longDate + "\",\"ip\":\"" + longIp + "\"}";
            final int maxBuf = configuration.getStrFunctionMaxBufferLength();
            try (
                    JsonExtractFunction dateFn = new JsonExtractFunction(
                            ColumnType.DATE,
                            new VarcharConstant(new Utf8String(truncatedJson)),
                            new VarcharConstant(new Utf8String("$.d")),
                            maxBuf
                    );
                    JsonExtractFunction tsFn = new JsonExtractFunction(
                            ColumnType.TIMESTAMP_MICRO,
                            new VarcharConstant(new Utf8String(truncatedJson)),
                            new VarcharConstant(new Utf8String("$.d")),
                            maxBuf
                    );
                    JsonExtractFunction tsNsFn = new JsonExtractFunction(
                            ColumnType.TIMESTAMP_NANO,
                            new VarcharConstant(new Utf8String(truncatedJson)),
                            new VarcharConstant(new Utf8String("$.d")),
                            maxBuf
                    );
                    JsonExtractFunction ipFn = new JsonExtractFunction(
                            ColumnType.IPv4,
                            new VarcharConstant(new Utf8String(truncatedJson)),
                            new VarcharConstant(new Utf8String("$.ip")),
                            maxBuf
                    )
            ) {
                dateFn.init(null, sqlExecutionContext);
                tsFn.init(null, sqlExecutionContext);
                tsNsFn.init(null, sqlExecutionContext);
                ipFn.init(null, sqlExecutionContext);
                Assert.assertEquals(Numbers.LONG_NULL, dateFn.getDate(null));
                Assert.assertEquals(Numbers.LONG_NULL, tsFn.getTimestamp(null));
                Assert.assertEquals(Numbers.LONG_NULL, tsNsFn.getTimestamp(null));
                Assert.assertEquals(Numbers.IPv4_NULL, ipFn.getIPv4(null));
            }

            // Small maxSize cutting mid-value: "2024-01-01T12:00:00Z" at maxSize=10 would truncate
            // to "2024-01-01" (midnight), and "10.0.0.100" at maxSize=8 would truncate to "10.0.0.1"
            // (wrong host). Both must return NULL, while exact-fit literals still parse.
            try (
                    JsonExtractFunction truncDate = new JsonExtractFunction(
                            ColumnType.DATE,
                            new VarcharConstant(new Utf8String("{\"v\":\"2024-01-01T12:00:00Z\"}")),
                            new VarcharConstant(new Utf8String("$.v")),
                            10
                    );
                    JsonExtractFunction exactDate = new JsonExtractFunction(
                            ColumnType.DATE,
                            new VarcharConstant(new Utf8String("{\"v\":\"2024-01-01\"}")),
                            new VarcharConstant(new Utf8String("$.v")),
                            10
                    );
                    JsonExtractFunction truncTs = new JsonExtractFunction(
                            ColumnType.TIMESTAMP_MICRO,
                            new VarcharConstant(new Utf8String("{\"v\":\"2024-01-01T12:00:00Z\"}")),
                            new VarcharConstant(new Utf8String("$.v")),
                            10
                    );
                    JsonExtractFunction exactTs = new JsonExtractFunction(
                            ColumnType.TIMESTAMP_MICRO,
                            new VarcharConstant(new Utf8String("{\"v\":\"2024-01-01\"}")),
                            new VarcharConstant(new Utf8String("$.v")),
                            10
                    );
                    JsonExtractFunction truncIp = new JsonExtractFunction(
                            ColumnType.IPv4,
                            new VarcharConstant(new Utf8String("{\"v\":\"10.0.0.100\"}")),
                            new VarcharConstant(new Utf8String("$.v")),
                            8
                    );
                    JsonExtractFunction exactIp = new JsonExtractFunction(
                            ColumnType.IPv4,
                            new VarcharConstant(new Utf8String("{\"v\":\"10.0.0.1\"}")),
                            new VarcharConstant(new Utf8String("$.v")),
                            8
                    )
            ) {
                truncDate.init(null, sqlExecutionContext);
                exactDate.init(null, sqlExecutionContext);
                truncTs.init(null, sqlExecutionContext);
                exactTs.init(null, sqlExecutionContext);
                truncIp.init(null, sqlExecutionContext);
                exactIp.init(null, sqlExecutionContext);

                Assert.assertEquals(Numbers.LONG_NULL, truncDate.getDate(null));
                Assert.assertEquals(1_704_067_200_000L, exactDate.getDate(null));
                Assert.assertEquals(Numbers.LONG_NULL, truncTs.getTimestamp(null));
                Assert.assertEquals(1_704_067_200_000_000L, exactTs.getTimestamp(null));
                Assert.assertEquals(Numbers.IPv4_NULL, truncIp.getIPv4(null));
                Assert.assertEquals(Numbers.parseIPv4("10.0.0.1"), exactIp.getIPv4(null));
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
                        .withBatchPlan("""
                                -----------------------------------------
                                | Id | Operation    | Table   | Workers |
                                -----------------------------------------
                                |  0 | Projection   |         |       1 |
                                |* 1 | └─Table Scan | tw_json |       1 |
                                -----------------------------------------
                                
                                  0 - columns: [x]
                                  1 - filter: json_extract(d, '$.k') = 'hit'
                                """)
                        .withPlan("""
                                SelectedRecord
                                    Async Filter workers: 4
                                      filter: json_extract()='hit'
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: tw_json
                                """)
                        .returns(expected);

                final boolean isBatch = ctx.getQueryEngine() == QueryEngine.BATCH;
                final long sinkBeforeFactory = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                final long defBeforeFactory = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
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
                    if (isBatch) {
                        // Batch retains a small fixed native runtime handle on the factory until factory.close(), not the 512 KiB+ JSON buffers.
                        Assert.assertTrue(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore <= 16 * 1024L);
                    } else {
                        Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
                    }

                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        assertCursorTwoPass(expected, cursor, factory.getMetadata());
                    }
                    Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                    if (isBatch) {
                        Assert.assertTrue(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore <= 16 * 1024L);
                    } else {
                        Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
                    }
                }
                Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBeforeFactory);
                Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBeforeFactory);
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testReleaseOversizedBuffersPreservesPointerTrackerAndCompositeForwarding() throws Exception {
        assertMemoryLeak(() -> {
            final long openBefore = SimdJsonParser.getOpenCount();
            final String largeInner = "{\"a\":\"[10]\",\"pad\":\"" + "x".repeat(70 * 1024) + "\"}";
            final String largeOuter = "{\"inner\":" + largeInner + ",\"pad\":\"" + "y".repeat(70 * 1024) + "\"}";
            final String smallDoc = "{\"inner\":{\"a\":\"[20]\"}}";
            final String smallIntDoc = "{\"n\":7}";
            final String largeIntDoc = "{\"n\":42,\"pad\":\"" + "z".repeat(70 * 1024) + "\"}";
            final String largePathDoc = "{\"p\":\"$.a\",\"pad\":\"" + "p".repeat(70 * 1024) + "\"}";
            final String nonPow2Doc = "{\"k\":\"ok\",\"pad\":\"" + "q".repeat(513 * 1024) + "\"}";

            final Utf8Sequence[] currentDoc = new Utf8Sequence[1];
            final VarcharFunction docFn = new VarcharFunction() {
                @Override
                public Utf8Sequence getVarcharA(Record rec) {
                    return currentDoc[0];
                }

                @Override
                public Utf8Sequence getVarcharB(Record rec) {
                    return currentDoc[0];
                }
            };
            final VarcharFunction runtimeConstPathDocFn = new VarcharFunction() {
                @Override
                public Utf8Sequence getVarcharA(Record rec) {
                    return new Utf8String(largePathDoc);
                }

                @Override
                public Utf8Sequence getVarcharB(Record rec) {
                    return new Utf8String(largePathDoc);
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }
            };

            final QueryRegistry registry = engine.getQueryRegistry();
            final JsonExtractFunction outer = new JsonExtractFunction(
                    ColumnType.VARCHAR,
                    docFn,
                    new VarcharConstant(new Utf8String("$.inner")),
                    1024 * 1024
            );
            // Path child is itself a runtime-constant JsonExtractFunction so path.releaseOversizedBuffers() is verified.
            final JsonExtractFunction pathExtract = new JsonExtractFunction(
                    ColumnType.VARCHAR,
                    runtimeConstPathDocFn,
                    new VarcharConstant(new Utf8String("$.p")),
                    1024 * 1024
            );
            final JsonExtractFunction nested = new JsonExtractFunction(
                    ColumnType.VARCHAR,
                    outer,
                    pathExtract,
                    1024 * 1024
            );
            final JsonExtractFunction intExtract = new JsonExtractFunction(
                    ColumnType.INT,
                    docFn,
                    new VarcharConstant(new Utf8String("$.n")),
                    1024 * 1024
            );
            // Distinct JsonExtractFunction instances in every Ternary/Quaternary slot so omitting any single
            // forwarding call leaves non-zero tracked buffers and fails the assertion.
            final JsonExtractFunction ternaryLeft = new JsonExtractFunction(
                    ColumnType.INT,
                    docFn,
                    new VarcharConstant(new Utf8String("$.n")),
                    1024 * 1024
            );
            final JsonExtractFunction ternaryRight = new JsonExtractFunction(
                    ColumnType.INT,
                    docFn,
                    new VarcharConstant(new Utf8String("$.n")),
                    1024 * 1024
            );
            final JsonExtractFunction quat0 = new JsonExtractFunction(
                    ColumnType.INT,
                    docFn,
                    new VarcharConstant(new Utf8String("$.n")),
                    1024 * 1024
            );
            final JsonExtractFunction quat2 = new JsonExtractFunction(
                    ColumnType.INT,
                    docFn,
                    new VarcharConstant(new Utf8String("$.n")),
                    1024 * 1024
            );
            final JsonExtractFunction quat3 = new JsonExtractFunction(
                    ColumnType.INT,
                    docFn,
                    new VarcharConstant(new Utf8String("$.n")),
                    1024 * 1024
            );

            class UnaryWrapper extends IntFunction implements UnaryFunction {
                @Override
                public Function getArg() {
                    return nested;
                }

                @Override
                public int getInt(Record rec) {
                    return 0;
                }
            }
            final UnaryFunction unary = new UnaryWrapper();
            class BinaryWrapper extends IntFunction implements BinaryFunction {
                @Override
                public int getInt(Record rec) {
                    return 0;
                }

                @Override
                public Function getLeft() {
                    return unary;
                }

                @Override
                public Function getRight() {
                    return intExtract;
                }
            }
            final BinaryFunction binary = new BinaryWrapper();
            class TernaryWrapper extends IntFunction implements TernaryFunction {
                @Override
                public Function getCenter() {
                    return binary;
                }

                @Override
                public int getInt(Record rec) {
                    return 0;
                }

                @Override
                public Function getLeft() {
                    return ternaryLeft;
                }

                @Override
                public Function getRight() {
                    return ternaryRight;
                }
            }
            final TernaryFunction ternary = new TernaryWrapper();
            class QuaternaryWrapper extends IntFunction implements QuaternaryFunction {
                @Override
                public Function getFunc0() {
                    return quat0;
                }

                @Override
                public Function getFunc1() {
                    return ternary;
                }

                @Override
                public Function getFunc2() {
                    return quat2;
                }

                @Override
                public Function getFunc3() {
                    return quat3;
                }

                @Override
                public int getInt(Record rec) {
                    return 0;
                }
            }
            final QuaternaryFunction quaternary = new QuaternaryWrapper();
            final ObjList<Function> multiArgs = new ObjList<>();
            multiArgs.add(quaternary);
            class MultiArgWrapper extends IntFunction implements MultiArgFunction {
                @Override
                public ObjList<Function> args() {
                    return multiArgs;
                }

                @Override
                public int getInt(Record rec) {
                    return 0;
                }
            }
            final MultiArgFunction multi = new MultiArgWrapper();

            long queryId = -1L;
            long queryId2 = -1L;
            boolean isQueryIdUnmounted = false;
            try {
                queryId = registry.registerOwner("deflate-oversized", sqlExecutionContext);
                final MemoryTracker tracker = sqlExecutionContext.getMemoryTracker();
                Assert.assertNotNull(tracker);
                multi.init(null, sqlExecutionContext);
                // init() evaluated pathExtract (70 KiB doc); deflate it before checking the small-doc baseline.
                Assert.assertTrue(tracker.getUsed() > 64 * 1024L);
                multi.releaseOversizedBuffers(64 * 1024L);
                Assert.assertEquals(0L, tracker.getUsed());
                Assert.assertEquals(openBefore, SimdJsonParser.getOpenCount());

                // Small docs stay warm when below maxBytes (both fast-path zero-copy and slow-path).
                try (DirectUtf8Sink prePadded = new DirectUtf8Sink(smallDoc.length() + SimdJsonParser.SIMDJSON_PADDING)) {
                    prePadded.put(smallDoc);
                    currentDoc[0] = prePadded;
                    TestUtils.assertEquals("[20]", nested.getVarcharA(null));
                }
                currentDoc[0] = new Utf8String(smallIntDoc);
                Assert.assertEquals(7, intExtract.getInt(null));
                final long smallUsed = tracker.getUsed();
                Assert.assertTrue(smallUsed > 0 && smallUsed < 64 * 1024L);
                multi.releaseOversizedBuffers(64 * 1024L);
                Assert.assertEquals(smallUsed, tracker.getUsed());

                // Large docs inflate every slot's parser/sinks above 64 KiB (including outer/nested stateA + stateB).
                currentDoc[0] = new Utf8String(largeOuter);
                TestUtils.assertEquals("[10]", nested.getVarcharA(null));
                TestUtils.assertEquals("[10]", nested.getVarcharB(null));
                currentDoc[0] = new Utf8String(largeIntDoc);
                Assert.assertEquals(42, intExtract.getInt(null));
                Assert.assertEquals(42, ternaryLeft.getInt(null));
                Assert.assertEquals(42, ternaryRight.getInt(null));
                Assert.assertEquals(42, quat0.getInt(null));
                Assert.assertEquals(42, quat2.getInt(null));
                Assert.assertEquals(42, quat3.getInt(null));
                Assert.assertTrue(tracker.getUsed() > 1024 * 1024L);

                // Releasing oversized buffers through the composite tree deflates every parser/jsonSink/destUtf8Sink
                // back to 0 while keeping pointer and memoryTracker intact for immediate reuse without init().
                multi.releaseOversizedBuffers(64 * 1024L);
                Assert.assertEquals(0L, tracker.getUsed());
                Assert.assertEquals(openBefore, SimdJsonParser.getOpenCount());

                // Reopening a deflated destUtf8Sink on a 513 KiB pre-padded doc allocates exact reserveCapacity
                // (513 KiB + 64 B) in a single malloc rather than rounding up to next_pow2 (1 MiB).
                try (
                        JsonExtractFunction exactDestFn = new JsonExtractFunction(
                                ColumnType.VARCHAR,
                                docFn,
                                new VarcharConstant(new Utf8String("$.k")),
                                1024 * 1024
                        );
                        DirectUtf8Sink prePaddedNonPow2 = new DirectUtf8Sink(nonPow2Doc.length() + SimdJsonParser.SIMDJSON_PADDING)
                ) {
                    prePaddedNonPow2.put(nonPow2Doc);
                    exactDestFn.init(null, sqlExecutionContext);
                    currentDoc[0] = prePaddedNonPow2;
                    TestUtils.assertEquals("ok", exactDestFn.getVarcharA(null));
                    final long expectedParser = 5L * nonPow2Doc.length() + SimdJsonParser.SIMDJSON_PADDING;
                    final long expectedDest = nonPow2Doc.length() + SimdJsonParser.SIMDJSON_PADDING;
                    Assert.assertEquals(expectedParser + expectedDest, tracker.getUsed());
                    exactDestFn.releaseOversizedBuffers(64 * 1024L);
                    Assert.assertEquals(0L, tracker.getUsed());
                    TestUtils.assertEquals("ok", exactDestFn.getVarcharA(null));
                    Assert.assertEquals(expectedParser + expectedDest, tracker.getUsed());
                    exactDestFn.cursorClosed();
                    Assert.assertEquals(0L, tracker.getUsed());
                }

                currentDoc[0] = new Utf8String(smallDoc);
                TestUtils.assertEquals("[20]", nested.getVarcharA(null));
                TestUtils.assertEquals("[20]", nested.getVarcharB(null));
                currentDoc[0] = new Utf8String(smallIntDoc);
                Assert.assertEquals(7, intExtract.getInt(null));
                Assert.assertTrue(tracker.getUsed() > 0 && tracker.getUsed() < 64 * 1024L);

                multi.cursorClosed();
                Assert.assertEquals(0L, tracker.getUsed());

                // Keep queryId mounted-off (unregistered only at teardown) so queryId2 receives a distinct
                // MemoryTracker instance, verifying persistent jsonSink re-binds from tracker to tracker2.
                registry.unmountOwner(queryId, sqlExecutionContext);
                isQueryIdUnmounted = true;
                queryId2 = registry.registerOwner("deflate-oversized-2", sqlExecutionContext);
                final MemoryTracker tracker2 = sqlExecutionContext.getMemoryTracker();
                Assert.assertNotNull(tracker2);
                Assert.assertNotSame(tracker, tracker2);

                multi.init(null, sqlExecutionContext);
                multi.releaseOversizedBuffers(64 * 1024L);
                Assert.assertEquals(0L, tracker.getUsed());
                Assert.assertEquals(0L, tracker2.getUsed());

                currentDoc[0] = new Utf8String(largeIntDoc);
                Assert.assertEquals(42, intExtract.getInt(null));
                final long expectedParser = 5L * largeIntDoc.length() + SimdJsonParser.SIMDJSON_PADDING;
                final long expectedJsonSink = largeIntDoc.length() + SimdJsonParser.SIMDJSON_PADDING;
                Assert.assertEquals(0L, tracker.getUsed());
                Assert.assertEquals(expectedParser + expectedJsonSink, tracker2.getUsed());

                multi.cursorClosed();
                Assert.assertEquals(0L, tracker.getUsed());
                Assert.assertEquals(0L, tracker2.getUsed());
            } finally {
                multi.close();
                if (queryId2 > -1L && registry.getEntry(queryId2) != null) {
                    registry.unregister(queryId2, sqlExecutionContext);
                }
                if (queryId > -1L && registry.getEntry(queryId) != null) {
                    if (isQueryIdUnmounted) {
                        registry.mountOwner(queryId, sqlExecutionContext);
                    }
                    registry.unregister(queryId, sqlExecutionContext);
                }
            }

            // Calling releaseOversizedBuffers() after close() (null MultiArg entries and null parser/sinks)
            // is a safe no-op.
            multi.releaseOversizedBuffers(0L);
            nested.releaseOversizedBuffers(0L);
            Assert.assertEquals(openBefore, SimdJsonParser.getOpenCount());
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
                    .withBatchPlanContaining("Group By", "sum(json_extract(d, '$.n', 6)) AS total")
                    .withPlanContaining("GroupBy", "sum(json_extract())")
                    .returns(expected);

            final boolean isBatch = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH;
            final long sinkBeforeFactory = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
            final long defBeforeFactory = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
            try (RecordCursorFactory factory = select(sql)) {
                final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                final long defBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
                long batchRetainedAfterFirst = -1L;
                for (int run = 0; run < 2; run++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertCursorTwoPass(expected, cursor, factory.getMetadata());
                    }
                    Assert.assertTrue(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore <= 64L);
                    final long retainedDef = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore;
                    if (isBatch) {
                        // Batch retains a small fixed native runtime handle on the factory until factory.close().
                        Assert.assertTrue("unexpected retained native bytes=" + retainedDef, retainedDef <= 32 * 1024L);
                        if (batchRetainedAfterFirst < 0) {
                            batchRetainedAfterFirst = retainedDef;
                        } else {
                            Assert.assertEquals(batchRetainedAfterFirst, retainedDef);
                        }
                    } else {
                        Assert.assertEquals(0L, retainedDef);
                    }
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

            final boolean isBatch = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH;
            final long sinkBeforeFactory = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
            final long defBeforeFactory = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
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
                if (isBatch) {
                    // Batch retains a small fixed native runtime handle on the factory until factory.close(), not the 256 KiB+ JSON buffers.
                    Assert.assertTrue(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore <= 16 * 1024L);
                } else {
                    Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
                }

                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertCursorTwoPass(expected, cursor, factory.getMetadata());
                }
                Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                if (isBatch) {
                    Assert.assertTrue(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore <= 16 * 1024L);
                } else {
                    Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
                }
            }
            Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBeforeFactory);
            Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBeforeFactory);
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

            final boolean isBatch = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH;
            final long sinkBeforeFactory = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
            final long defBeforeFactory = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
            try (RecordCursorFactory factory = select(sql)) {
                final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                final long defBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
                long batchRetainedAfterFirst = -1L;
                for (int run = 0; run < 3; run++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertCursorTwoPass(expected, cursor, factory.getMetadata());
                    }
                    // SwitchFunction does not forward cursorClosed(), so only the two 32 B path pointers
                    // remain until factory.close() while the 256 KiB+ document buffers deflate via SqlExecutionResource.
                    Assert.assertTrue(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore <= 128L);
                    final long retainedDef = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore;
                    if (isBatch) {
                        // Batch retains a small fixed native runtime handle on the factory until factory.close().
                        Assert.assertTrue("unexpected retained native bytes=" + retainedDef, retainedDef <= 16 * 1024L);
                        if (batchRetainedAfterFirst < 0) {
                            batchRetainedAfterFirst = retainedDef;
                        } else {
                            Assert.assertEquals(batchRetainedAfterFirst, retainedDef);
                        }
                    } else {
                        Assert.assertEquals(0L, retainedDef);
                    }
                }
            }
            Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBeforeFactory);
            Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBeforeFactory);
        });
    }

    private static String buildBindDoc(int targetBytes, int a, boolean b, String ts, String s) {
        final StringBuilder sb = new StringBuilder(targetBytes + 128);
        sb.append("{\"a\":").append(a)
                .append(",\"b\":").append(b)
                .append(",\"ts\":\"").append(ts)
                .append("\",\"s\":\"").append(s)
                .append("\",\"pad\":\"");
        final int padLen = Math.max(0, targetBytes - sb.length() - 2);
        for (int i = 0; i < padLen; i++) {
            sb.append('p');
        }
        sb.append("\"}");
        return sb.toString();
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

    private static Utf8Sequence syntheticJsonSequence(int size, String prefix) {
        return new Utf8Sequence() {
            @Override
            public CharSequence asAsciiCharSequence() {
                throw new UnsupportedOperationException();
            }

            @Override
            public byte byteAt(int index) {
                return index < prefix.length() ? (byte) prefix.charAt(index) : (byte) ' ';
            }

            @Override
            public boolean isAscii() {
                return true;
            }

            @Override
            public int size() {
                return size;
            }

            @Override
            public void writeTo(long addr, int lo, int hi) {
                throw new AssertionError("unexpected writeTo [lo=" + lo + ", hi=" + hi + "]");
            }
        };
    }

    private void assertBindQueryParsesOnceAndDeflatesInInit(
            SqlExecutionContextImpl ctx,
            String sql,
            String expectedPlanSubstring,
            String expected,
            boolean isExpectZeroTrackerWhileOpen,
            boolean isExpectSize
    ) throws Exception {
        if (expectedPlanSubstring != null) {
            final var query = assertQuery(sql)
                    .withContext(ctx)
                    .noLeakCheck()
                    .withBatchPlanContaining(
                            "Async Group By".equals(expectedPlanSubstring) ? "Group By" : "Table Scan",
                            "json_extract($1,"
                    )
                    .withPlanContaining(expectedPlanSubstring);
            if (isExpectSize) {
                query.expectSize();
            }
            query.returns(expected);
        }

        final boolean isBatch = ctx.getQueryEngine() == QueryEngine.BATCH;
        final long sinkBeforeFactory = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
        final long defBeforeFactory = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
        final long openParsersBefore = SimdJsonParser.getOpenCount();
        final long openResultsBefore = SimdJsonResult.getOpenCount();
        try (RecordCursorFactory factory = select(sql, ctx)) {
            final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
            final long parserOpensBefore = SimdJsonParser.getTotalOpenCount();
            try (RecordCursor cursor = factory.getCursor(ctx)) {
                if (isBatch) {
                    // Batch evaluates json_extract natively in Rust without opening Java SimdJsonParser.
                    Assert.assertEquals(0L, SimdJsonParser.getTotalOpenCount() - parserOpensBefore);
                    Assert.assertEquals(openParsersBefore, SimdJsonParser.getOpenCount());
                    Assert.assertEquals(openResultsBefore, SimdJsonResult.getOpenCount());
                    Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
                } else {
                    Assert.assertEquals(
                            "expected exactly 1 SimdJsonParser open for " + sql,
                            1L,
                            SimdJsonParser.getTotalOpenCount() - parserOpensBefore
                    );
                    Assert.assertEquals(
                            "expected SimdJsonParser deflated before cursor iteration for " + sql,
                            openParsersBefore,
                            SimdJsonParser.getOpenCount()
                    );
                    Assert.assertEquals(
                            "expected SimdJsonResult deflated before cursor iteration for " + sql,
                            openResultsBefore,
                            SimdJsonResult.getOpenCount()
                    );
                    Assert.assertEquals(
                            "expected zero retained UTF8 sink while cursor open for " + sql,
                            0L,
                            Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore
                    );
                    if (isExpectZeroTrackerWhileOpen) {
                        final MemoryTracker tracker = ctx.getMemoryTracker();
                        Assert.assertNotNull(tracker);
                        Assert.assertEquals("expected zero tracker usage while cursor open for " + sql, 0L, tracker.getUsed());
                    }
                }
                assertCursorTwoPass(expected, cursor, factory.getMetadata());
                Assert.assertEquals(
                        "expected no additional SimdJsonParser opens during iteration for " + sql,
                        isBatch ? 0L : 1L,
                        SimdJsonParser.getTotalOpenCount() - parserOpensBefore
                );
            }
            Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore);
            Assert.assertEquals(openParsersBefore, SimdJsonParser.getOpenCount());
            Assert.assertEquals(openResultsBefore, SimdJsonResult.getOpenCount());
        }
        Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBeforeFactory);
        Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBeforeFactory);
    }

    private void assertCachedGroupByTrackingAndOom(String sql, String expected) throws Exception {
        final boolean isBatch = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH;
        final long sinkBeforeFactory = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
        final long defBeforeFactory = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
        try (RecordCursorFactory factory = select(sql)) {
            final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
            final long defBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
            long batchRetainedAfterFirst = -1L;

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
                final long retainedDef = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore;
                if (isBatch) {
                    // Batch retains a small fixed native runtime handle on the factory until factory.close().
                    Assert.assertTrue("unexpected retained native bytes=" + retainedDef, retainedDef <= 16 * 1024L);
                    if (batchRetainedAfterFirst < 0) {
                        batchRetainedAfterFirst = retainedDef;
                    } else {
                        Assert.assertEquals(batchRetainedAfterFirst, retainedDef);
                    }
                } else {
                    Assert.assertEquals(0L, retainedDef);
                }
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
            if (isBatch) {
                Assert.assertTrue(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore <= 16 * 1024L);
            } else {
                Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
            }

            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                assertCursorTwoPass(expected, cursor, factory.getMetadata());
            }
            Assert.assertTrue(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBefore <= 128L);
            if (isBatch) {
                Assert.assertTrue(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore <= 16 * 1024L);
            } else {
                Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
            }
        }
        Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBeforeFactory);
        Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBeforeFactory);
    }
}
