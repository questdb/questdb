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
// [pr7674-only]                     assertFactoryType(factory, SqlJitMode.JIT_MODE_ENABLED);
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
