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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.AsyncLatestByAtom;
import io.questdb.griffin.engine.table.AsyncLatestByRecordCursorFactory;
import io.questdb.mp.Sequence;
import io.questdb.test.AbstractTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicLong;

/**
 * The parallel LATEST ON over a high-cardinality key shards its maps and merges the shards on the query workers.
 * The merge queue here holds a task for every shard, so the owner queues them all before it waits for them, and
 * whatever stops a merge task reaches the owner through the post-aggregation circuit breaker.
 */
public class AsyncLatestByShardMergeTest extends AbstractTest {
    private static final int KEY_COUNT = 20_000;
    private static final String QUERY = "SELECT * FROM tab WHERE x > 1 LATEST ON ts PARTITION BY v";

    @Test
    public void testCancellationWhileShardsMerge() throws Exception {
        withEngine((engine, compiler, memoryLimit) -> {
            final Sequence mergePubSeq = engine.getMessageBus().getGroupByMergeShardPubSeq();
            final AtomicLong tripAfter = new AtomicLong(Long.MAX_VALUE);
            // Trips once the owner has queued the merge tasks.
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine) {
                @Override
                public boolean checkIfTripped() {
                    if (mergePubSeq.current() > tripAfter.get()) {
                        cancel();
                    }
                    return super.checkIfTripped();
                }
            };
            try (
                    SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine, 4).with(breaker);
                    RecordCursorFactory factory = compiler.compile(QUERY, ctx).getRecordCursorFactory()
            ) {
                final AsyncLatestByAtom atom = findAtom(factory);
                for (int i = 0; i < 2; i++) {
                    breaker.reset();
                    tripAfter.set(mergePubSeq.current());
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        //noinspection StatementWithEmptyBody
                        while (cursor.hasNext()) {
                        }
                        Assert.fail("expected the query to be cancelled");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
                        Assert.assertTrue(e.isInterruption());
                    }
                    Assert.assertEquals(0, atom.getPerWorkerLocks().getAcquiredSlotCount());
                }
                tripAfter.set(Long.MAX_VALUE);
                breaker.reset();
                Assert.assertEquals(KEY_COUNT, countRows(factory, ctx));
            }
        });
    }

    @Test
    public void testMemoryLimitWhileShardsMerge() throws Exception {
        withEngine((engine, compiler, memoryLimit) -> {
            try (
                    SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine, 4);
                    RecordCursorFactory factory = compiler.compile(QUERY, ctx).getRecordCursorFactory()
            ) {
                final AsyncLatestByAtom atom = findAtom(factory);
                // A limit that grows by a fourth at a time runs out at each stage in turn: the maps of the
                // reduce, the shards of the merge, the row ids and the rows read back. Every stage frees what it
                // took, and the factory serves the query once the limit allows it.
                int breachCount = 0;
                long limit = 64 * 1024;
                while (true) {
                    memoryLimit.set(limit);
                    try {
                        Assert.assertEquals(KEY_COUNT, countRows(factory, ctx));
                        break;
                    } catch (CairoException e) {
                        Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                        TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                        breachCount++;
                    }
                    Assert.assertEquals(0, atom.getPerWorkerLocks().getAcquiredSlotCount());
                    limit += limit / 4;
                }
                Assert.assertTrue(breachCount > 0);
            }
        });
    }

    private static long countRows(RecordCursorFactory factory, SqlExecutionContext ctx) throws Exception {
        long rowCount = 0;
        try (RecordCursor cursor = factory.getCursor(ctx)) {
            while (cursor.hasNext()) {
                rowCount++;
            }
        }
        return rowCount;
    }

    private static AsyncLatestByAtom findAtom(RecordCursorFactory factory) {
        for (RecordCursorFactory f = factory; f != null; f = f.getBaseFactory()) {
            if (f instanceof AsyncLatestByRecordCursorFactory asyncFactory) {
                return asyncFactory.getAtom();
            }
        }
        Assert.fail("expected the parallel LATEST ON");
        return null;
    }

    private static void withEngine(EngineCode code) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final AtomicLong memoryLimit = new AtomicLong();
            final CairoConfiguration configuration = new DefaultTestCairoConfiguration(root) {
                @Override
                public int getGroupByMergeShardQueueCapacity() {
                    return 1024;
                }

                @Override
                public int getGroupByShardingThreshold() {
                    return 10;
                }

                @Override
                public long getQueryMemoryLimitBytes() {
                    return memoryLimit.get();
                }
            };
            try (
                    CairoEngine engine = new CairoEngine(configuration);
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine, 4)
            ) {
                engine.execute("CREATE TABLE tab AS (SELECT ('k' || (x % " + KEY_COUNT + "))::VARCHAR v, x,"
                        + " timestamp_sequence(0, 100_000) ts FROM long_sequence(" + 3 * KEY_COUNT + "))"
                        + " TIMESTAMP(ts) PARTITION BY HOUR", ctx);
                code.run(engine, compiler, memoryLimit);
            }
        });
    }

    @FunctionalInterface
    private interface EngineCode {
        void run(CairoEngine engine, SqlCompiler compiler, AtomicLong memoryLimit) throws Exception;
    }
}
