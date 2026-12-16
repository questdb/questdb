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

package io.questdb.test.griffin.engine.table;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.join.UnnestRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncJitFilteredRecordCursorFactory;
import io.questdb.jit.JitUtil;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;

/**
 * Verifies that negative-LIMIT async filtered scans allocate their row-id buffer before opening
 * their PageFrameSequence, so an OOM during getCursor() neither leaks a TableReader/PageFrameSequence
 * nor leaves worker fan-out buffers inflated, and leaves cached factories reusable.
 */
public class AsyncFilterNegativeLimitOomTest extends AbstractCairoTest {

    @Test
    public void testArrayUnnestFanOutJavaFilterNegativeLimitOom() throws Exception {
        assertArrayUnnestFanOutNegativeLimitOom(SqlJitMode.JIT_MODE_DISABLED);
    }

    @Test
    public void testArrayUnnestFanOutJitFilterNegativeLimitOom() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertArrayUnnestFanOutNegativeLimitOom(SqlJitMode.JIT_MODE_ENABLED);
    }

    @Test
    public void testIntervalScanJavaFilterNegativeLimitOom() throws Exception {
        assertIntervalScanNegativeLimitOom(SqlJitMode.JIT_MODE_DISABLED);
    }

    @Test
    public void testIntervalScanJitFilterNegativeLimitOom() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertIntervalScanNegativeLimitOom(SqlJitMode.JIT_MODE_ENABLED);
    }

    @Test
    public void testJitBindVarInitFailureClearsFanOutSinks() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_JIT_BIND_VARS_MEMORY_PAGE_SIZE, 256 * 1024);
            execute(
                    """
                            CREATE TABLE tj AS (
                                SELECT
                                    x,
                                    '{"items":[1,2]}'::VARCHAR AS j,
                                    timestamp_sequence('2026-01-01T00:00:00.000000Z', 1_000_000L) AS ts
                                FROM long_sequence(100)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """
            );
            TableToken token = engine.verifyTableName("tj");
            try (TableReader warm = engine.getReader(token)) {
                Assert.assertTrue(warm.isActive());
            }

            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 4)) {
                ctx.with(sqlExecutionContext.getSecurityContext(), bindVariableService);
                ctx.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                bindVariableService.setLong(0, 0L);

                final String sql = "SELECT t.x, u.v FROM tj t, UNNEST(json_extract(t.j, '$.items') COLUMNS(v INT)) u WHERE t.x > $1 LIMIT -5";
                try (RecordCursorFactory factory = engine.select(sql, ctx)) {
                    assertFactoryType(factory, SqlJitMode.JIT_MODE_ENABLED);
                    final long rssAfterCompile = Unsafe.getRssMemUsed();
                    final long sinkAfterCompile = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                    final long leakBefore = engine.getMetrics().healthMetrics().readerLeakCounter();

                    // Allow enough headroom for negativeLimitRows (80 KB) and worker fan-out init
                    // (pointer sinks) to succeed, while AsyncFilterUtils.prepareBindVarMemory()
                    // hits OOM allocating its 256 KB bindVarMemory page.
                    Unsafe.setRssMemLimit(rssAfterCompile + 128 * 1024L);
                    try {
                        try (RecordCursor ignore = factory.getCursor(ctx)) {
                            Assert.fail("Expected OOM during JIT bind-variable memory preparation");
                        }
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isOutOfMemory());
                    } finally {
                        Unsafe.setRssMemLimit(0);
                    }

                    // AsyncJitFilterAtom.init() must clear() its fan-out so all worker JsonExtractFunction
                    // cursor-scoped sinks are released immediately instead of remaining allocated on the factory.
                    // Only the factory-owned negativeLimitRows buffer (80_000 bytes) remains allocated.
                    final long rssAfterFail = Unsafe.getRssMemUsed();
                    Assert.assertEquals(0, engine.getMetrics().healthMetrics().readerLeakCounter() - leakBefore);
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                    Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkAfterCompile);
                    Assert.assertTrue(
                            "Expected fan-out sinks to deflate on bindVar init failure, delta=" + (rssAfterFail - rssAfterCompile),
                            rssAfterFail - rssAfterCompile <= 128 * 1024L
                    );

                    // The factory remains reusable after restoring memory headroom.
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        assertCursor(
                                """
                                        x\tv
                                        98\t2
                                        99\t1
                                        99\t2
                                        100\t1
                                        100\t2
                                        """,
                                cursor,
                                factory.getMetadata(),
                                true
                        );
                    }
                }
            }
        });
    }

    @Test
    public void testJsonUnnestFanOutJavaFilterNegativeLimitOom() throws Exception {
        assertJsonUnnestFanOutNegativeLimitOom(SqlJitMode.JIT_MODE_DISABLED);
    }

    @Test
    public void testJsonUnnestFanOutJitFilterNegativeLimitOom() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertJsonUnnestFanOutNegativeLimitOom(SqlJitMode.JIT_MODE_ENABLED);
    }

    @Test
    public void testPlainJavaFilterNegativeLimitOom() throws Exception {
        assertPlainNegativeLimitOom(SqlJitMode.JIT_MODE_DISABLED, false);
    }

    @Test
    public void testPlainJavaFilterNegativeLimitOomFreeLeakedReaders() throws Exception {
        assertPlainNegativeLimitOom(SqlJitMode.JIT_MODE_DISABLED, true);
    }

    @Test
    public void testPlainJitFilterNegativeLimitOom() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertPlainNegativeLimitOom(SqlJitMode.JIT_MODE_ENABLED, false);
    }

    @Test
    public void testPlainJitFilterNegativeLimitOomFreeLeakedReaders() throws Exception {
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertPlainNegativeLimitOom(SqlJitMode.JIT_MODE_ENABLED, true);
    }

    private static void assertFactoryType(RecordCursorFactory factory, int jitMode) {
        RecordCursorFactory f = factory;
        while (f != null) {
            if (f instanceof AsyncJitFilteredRecordCursorFactory) {
                Assert.assertEquals(SqlJitMode.JIT_MODE_ENABLED, jitMode);
                return;
            }
            if (f instanceof AsyncFilteredRecordCursorFactory) {
                Assert.assertEquals(SqlJitMode.JIT_MODE_DISABLED, jitMode);
                return;
            }
            if (f instanceof UnnestRecordCursorFactory uf) {
                f = uf.getUnnestBaseFactory();
            } else {
                f = f.getBaseFactory();
            }
        }
        Assert.fail("Expected AsyncFilteredRecordCursorFactory or AsyncJitFilteredRecordCursorFactory in plan");
    }

    private void assertArrayUnnestFanOutNegativeLimitOom(int jitMode) throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE tarr AS (
                                SELECT
                                    x,
                                    ARRAY[1.0, 2.0] AS arr,
                                    timestamp_sequence('2026-01-01T00:00:00.000000Z', 1_000_000L) AS ts
                                FROM long_sequence(100)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """
            );
            TableToken token = engine.verifyTableName("tarr");
            try (TableReader warm = engine.getReader(token)) {
                Assert.assertTrue(warm.isActive());
            }

            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 4)) {
                ctx.with(sqlExecutionContext.getSecurityContext(), null);
                ctx.setJitMode(jitMode);

                final String sql = "SELECT t.x, u.v FROM tarr t, UNNEST(t.arr) u(v) WHERE t.x > 0 LIMIT -5";
                final long leakBefore = engine.getMetrics().healthMetrics().readerLeakCounter();
                try (RecordCursorFactory factory = engine.select(sql, ctx)) {
                    assertFactoryType(factory, jitMode);
                    Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + 32_768L);
                    try {
                        try (RecordCursor ignore = factory.getCursor(ctx)) {
                            Assert.fail("Expected OOM allocating negativeLimitRows");
                        }
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isOutOfMemory());
                    } finally {
                        Unsafe.setRssMemLimit(0);
                    }

                    Assert.assertEquals(0, engine.getMetrics().healthMetrics().readerLeakCounter() - leakBefore);
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        assertCursor(
                                """
                                        x\tv
                                        98\t2.0
                                        99\t1.0
                                        99\t2.0
                                        100\t1.0
                                        100\t2.0
                                        """,
                                cursor,
                                factory.getMetadata(),
                                true
                        );
                    }
                }
            }
        });
    }

    private void assertIntervalScanNegativeLimitOom(int jitMode) throws Exception {
        assertMemoryLeak(() -> {
            staticOverrides.freeLeakedReaders(true);
            createTcol();
            TableToken token = engine.verifyTableName("tcol");
            try (TableReader warm = engine.getReader(token)) {
                Assert.assertTrue(warm.isActive());
            }

            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 4)) {
                ctx.with(sqlExecutionContext.getSecurityContext(), null);
                ctx.setJitMode(jitMode);

                final String sql = "SELECT x FROM tcol WHERE ts >= '2026-01-01T00:00:00.000000Z' AND x > 0 LIMIT -5";
                final long leakBefore = engine.getMetrics().healthMetrics().readerLeakCounter();
                try (RecordCursorFactory factory = engine.select(sql, ctx)) {
                    assertFactoryType(factory, jitMode);
                    Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + 32_768L);
                    try {
                        try (RecordCursor ignore = factory.getCursor(ctx)) {
                            Assert.fail("Expected OOM allocating negativeLimitRows");
                        }
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isOutOfMemory());
                    } finally {
                        Unsafe.setRssMemLimit(0);
                    }

                    Assert.assertEquals(0, engine.getMetrics().healthMetrics().readerLeakCounter() - leakBefore);
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        assertCursor(
                                """
                                        x
                                        96
                                        97
                                        98
                                        99
                                        100
                                        """,
                                cursor,
                                factory.getMetadata(),
                                true
                        );
                    }
                }
            }
        });
    }

    private void assertJsonUnnestFanOutNegativeLimitOom(int jitMode) throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE tj AS (
                                SELECT
                                    x,
                                    '{"items":[1,2]}'::VARCHAR AS j,
                                    timestamp_sequence('2026-01-01T00:00:00.000000Z', 1_000_000L) AS ts
                                FROM long_sequence(100)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """
            );
            TableToken token = engine.verifyTableName("tj");
            try (TableReader warm = engine.getReader(token)) {
                Assert.assertTrue(warm.isActive());
            }

            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 4)) {
                ctx.with(sqlExecutionContext.getSecurityContext(), null);
                ctx.setJitMode(jitMode);

                final String sql = "SELECT t.x, u.v FROM tj t, UNNEST(json_extract(t.j, '$.items') COLUMNS(v INT)) u WHERE t.x > 0 LIMIT -5";
                final long leakBefore = engine.getMetrics().healthMetrics().readerLeakCounter();
                try (RecordCursorFactory factory = engine.select(sql, ctx)) {
                    assertFactoryType(factory, jitMode);
                    final long rssAfterCompile = Unsafe.getRssMemUsed();
                    Unsafe.setRssMemLimit(rssAfterCompile + 32_768L);
                    try {
                        try (RecordCursor ignore = factory.getCursor(ctx)) {
                            Assert.fail("Expected OOM allocating negativeLimitRows");
                        }
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isOutOfMemory());
                    } finally {
                        Unsafe.setRssMemLimit(0);
                    }

                    // OOM must fail before execute() opens a reader or inflates worker JsonExtractFunction sinks.
                    Assert.assertEquals(0, engine.getMetrics().healthMetrics().readerLeakCounter() - leakBefore);
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                    Assert.assertEquals(0, Unsafe.getRssMemUsed() - rssAfterCompile);

                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        assertCursor(
                                """
                                        x\tv
                                        98\t2
                                        99\t1
                                        99\t2
                                        100\t1
                                        100\t2
                                        """,
                                cursor,
                                factory.getMetadata(),
                                true
                        );
                    }
                }
            }
        });
    }

    private void assertPlainNegativeLimitOom(int jitMode, boolean freeLeakedReaders) throws Exception {
        assertMemoryLeak(() -> {
            staticOverrides.freeLeakedReaders(freeLeakedReaders);
            createTcol();
            TableToken token = engine.verifyTableName("tcol");
            try (TableReader warm = engine.getReader(token)) {
                Assert.assertTrue(warm.isActive());
            }

            try (
                    SqlExecutionContextImpl ctx1 = new SqlExecutionContextImpl(engine, 4);
                    SqlExecutionContextImpl ctx2 = new SqlExecutionContextImpl(engine, 4);
                    SqlExecutionContextImpl ctx3 = new SqlExecutionContextImpl(engine, 4)
            ) {
                ctx1.with(sqlExecutionContext.getSecurityContext(), null);
                ctx1.setJitMode(jitMode);
                ctx2.with(sqlExecutionContext.getSecurityContext(), null);
                ctx3.with(sqlExecutionContext.getSecurityContext(), null);

                final long leakBefore = engine.getMetrics().healthMetrics().readerLeakCounter();
                RecordCursorFactory f1 = engine.select("SELECT x FROM tcol WHERE x > 0 LIMIT -5", ctx1);
                try {
                    assertFactoryType(f1, jitMode);
                    Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + 32_768L);
                    try {
                        try (RecordCursor ignore = f1.getCursor(ctx1)) {
                            Assert.fail("Expected OOM allocating negativeLimitRows");
                        }
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isOutOfMemory());
                    } finally {
                        Unsafe.setRssMemLimit(0);
                    }

                    Assert.assertEquals(0, engine.getMetrics().healthMetrics().readerLeakCounter() - leakBefore);
                    Assert.assertEquals(0, engine.getBusyReaderCount());

                    // Reusing the failed factory must succeed instead of failing assert frameCursor == null.
                    try (RecordCursor cursor = f1.getCursor(ctx1)) {
                        assertCursor(
                                """
                                        x
                                        96
                                        97
                                        98
                                        99
                                        100
                                        """,
                                cursor,
                                f1.getMetadata(),
                                true
                        );
                    }
                } finally {
                    Misc.free(f1);
                }

                // Also verify that closing a failed factory while concurrent Q2 holds slot 0 does not
                // disturb Q2's reader, alias Q3 onto Q2, or allow DROP TABLE under Q2's open cursor.
                RecordCursorFactory failedFactory = engine.select("SELECT x FROM tcol WHERE x > 0 LIMIT -5", ctx1);
                Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + 32_768L);
                try {
                    try (RecordCursor ignore = failedFactory.getCursor(ctx1)) {
                        Assert.fail("Expected OOM allocating negativeLimitRows");
                    }
                } catch (CairoException e) {
                    Assert.assertTrue(e.isOutOfMemory());
                } finally {
                    Unsafe.setRssMemLimit(0);
                }
                Assert.assertEquals(0, engine.getMetrics().healthMetrics().readerLeakCounter() - leakBefore);

                try (
                        RecordCursorFactory q2Factory = engine.select("SELECT x FROM tcol", ctx2);
                        RecordCursor q2Cursor = q2Factory.getCursor(ctx2)
                ) {
                    Assert.assertEquals(1, engine.getBusyReaderCount());
                    failedFactory.close();
                    Assert.assertEquals(1, engine.getBusyReaderCount());

                    try (
                            RecordCursorFactory q3Factory = engine.select("SELECT x FROM tcol", ctx3);
                            RecordCursor q3Cursor = q3Factory.getCursor(ctx3)
                    ) {
                        Assert.assertEquals(2, engine.getBusyReaderCount());
                        Assert.assertTrue(q3Cursor.hasNext());
                    }
                    Assert.assertEquals(1, engine.getBusyReaderCount());

                    try {
                        execute("DROP TABLE tcol");
                        Assert.fail("Expected DROP TABLE to fail while Q2 holds an open cursor");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "busyReader");
                    }

                    Assert.assertTrue(q2Cursor.hasNext());
                }
                Assert.assertEquals(0, engine.getBusyReaderCount());
            }
        });
    }

    private void createTcol() throws Exception {
        execute(
                """
                        CREATE TABLE tcol AS (
                            SELECT
                                x,
                                timestamp_sequence('2026-01-01T00:00:00.000000Z', 1_000_000L) AS ts
                            FROM long_sequence(100)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """
        );
    }
}
