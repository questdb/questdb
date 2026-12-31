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

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BufferPool;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativePipelines;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Concurrency, lifetime, and memory-accounting regression tests for {@link BufferPool},
 * {@link NativeOutputs}, {@link ExecutionMemory}, {@code NativeSlotValues},
 * {@code NativeCursorReader}, and {@code WindowCopier}.
 */
public class NativeOutputsLifetimeTest extends AbstractCairoTest {

    @Test(timeout = 60_000)
    public void testExecutionMemoryRemoveAndDestroyExcessHandleConcurrentShrink() throws Exception {
        assertMemoryLeak(() -> {
            final ExecutionMemory memory = new ExecutionMemory(null);
            try {
                memory.begin(null);
                final ExecutionMemory.Kept second = new ExecutionMemory.Kept() {
                    @Override
                    public void destroy() {
                        memory.remove(this);
                    }

                    @Override
                    public void renew() {
                    }
                };
                // Destroying `first` removes BOTH `first` and `second`, shrinking `objects` by 2 in one step.
                final ExecutionMemory.Kept first = new ExecutionMemory.Kept() {
                    @Override
                    public void destroy() {
                        memory.remove(second);
                        memory.remove(this);
                    }

                    @Override
                    public void renew() {
                    }
                };
                memory.add(second);
                memory.add(first);
                // Duplicate remove on a non-member must not throw ArrayIndexOutOfBoundsException.
                memory.remove(new ExecutionMemory.Kept() {
                    @Override
                    public void destroy() {
                    }

                    @Override
                    public void renew() {
                    }
                });
                // `end(true, null)` sets maxBytes=0 and invokes `destroyExcess` over `objects`.
                Assert.assertNull(memory.end(true, null));
                // Removing already-removed entries is a safe no-op.
                memory.remove(first);
                memory.remove(second);

                // Throwing destroy() in destroyExcess must still destroy sibling objects, end KeptMemory,
                // return idleRoom, and allow close() without tripping `KeptMemory.isOpen`.
                memory.setNext();
                memory.begin(null);
                final boolean[] siblingDestroyed = {false};
                final ExecutionMemory.Kept sibling = new ExecutionMemory.Kept() {
                    @Override
                    public void destroy() {
                        siblingDestroyed[0] = true;
                        memory.remove(this);
                    }

                    @Override
                    public void renew() {
                    }
                };
                final ExecutionMemory.Kept throwing = new ExecutionMemory.Kept() {
                    @Override
                    public void destroy() {
                        throw new RuntimeException("boom in destroy");
                    }

                    @Override
                    public void renew() {
                    }
                };
                memory.add(sibling);
                memory.add(throwing);
                final Throwable folded = memory.end(true, null);
                Assert.assertNotNull(folded);
                Assert.assertEquals("boom in destroy", folded.getMessage());
                Assert.assertTrue("sibling must still be destroyed", siblingDestroyed[0]);

                // Double end() without an intervening begin() must return previous idleBytes to root cleanly.
                final ExecutionMemory child = new ExecutionMemory(memory);
                try {
                    child.begin(null);
                    final long block = child.calloc(256);
                    final ExecutionMemory.Kept held = new ExecutionMemory.Kept() {
                        private long addr = block;

                        @Override
                        public void destroy() {
                            if (addr != 0) {
                                addr = child.free(addr, 256);
                                child.remove(this);
                            }
                        }

                        @Override
                        public void renew() {
                        }
                    };
                    child.add(held);
                    // First end() keeps 256 bytes + blockSize as idleBytes in root.
                    Assert.assertNull(child.end(false, null));
                    // Second end() (e.g. failed toTop() before begin()) must return prior idleBytes cleanly
                    // before recomputing room/unused, leaving zero idleRoom leak on subsequent root use.
                    Assert.assertNull(child.end(true, null));
                    Assert.assertEquals(0L, child.getBytes(MemoryTag.NATIVE_DEFAULT));
                } finally {
                    child.close();
                }
            } finally {
                memory.close();
            }
        });
    }

    @Test(timeout = 60_000)
    public void testLateOutputsReleaseDetachesBeforeSpentAndRacesWithExecutionMemoryEnd() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Deterministic sequential scenario: a late reader releases OutputsAllocation after
            // BufferPool.release() closed the generation, while ExecutionMemory.end() has not run yet.
            // The returned shell must detach from `mem1` BEFORE entering `shelf.spent` so reusing the
            // shell in `mem2` cannot collide with `mem1.end()`.
            final ExecutionMemory mem1 = new ExecutionMemory(null);
            mem1.setNext();
            final ExecutionMemory mem2 = new ExecutionMemory(null);
            mem2.setNext();
            final BufferPool pool = new BufferPool();
            try (
                    MemoryTracker tracker1 = engine.getMemoryTrackerProvider().acquire(sqlExecutionContext.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                    MemoryTracker tracker2 = engine.getMemoryTrackerProvider().acquire(sqlExecutionContext.getSecurityContext(), 2, MemoryTrackerWorkload.QUERY)
            ) {
                mem1.begin(tracker1);
                pool.open(tracker1);
                final NativeOutputs out1 = pool.takeOutputs(NativeOutputs.Kind.ROWS);
                out1.open(mem1, tracker1);
                final long addr1 = out1.getAddress();
                Assert.assertNotEquals(0L, addr1);
                Assert.assertTrue(out1.isPinned());
                Assert.assertTrue(mem1.getBytes(MemoryTag.NATIVE_DEFAULT) > 0);

                // Close pool generation while `out1` is still held by a late reader.
                Assert.assertNull(pool.release(null));
                // Late reader releases `out1`: must destroy native batch and detach from `mem1` before
                // pushing into `shelf.spent`.
                Assert.assertNull(out1.allocation.release(null));
                Assert.assertEquals(0L, out1.getAddressIfCreated());
                Assert.assertFalse(out1.isPinned());
                Assert.assertEquals(0L, mem1.getBytes(MemoryTag.NATIVE_DEFAULT));

                // Reuse the spent shell in `mem2` BEFORE `mem1.end()` runs.
                mem2.begin(tracker2);
                pool.open(tracker2);
                final NativeOutputs reused = pool.takeOutputs(NativeOutputs.Kind.ROWS);
                Assert.assertSame(out1, reused);
                reused.open(mem2, tracker2);
                final long addr2 = reused.getAddress();
                Assert.assertNotEquals(0L, addr2);

                // `mem1.end()` must not touch `reused`/`addr2`.
                Assert.assertNull(mem1.end(true, null));
                Assert.assertEquals(addr2, reused.getAddressIfCreated());
                Assert.assertTrue(mem2.getBytes(MemoryTag.NATIVE_DEFAULT) > 0);

                // Tear down `mem2` cleanly.
                Assert.assertNull(reused.allocation.release(null));
                Assert.assertNull(pool.release(null));
                Assert.assertNull(mem2.end(true, null));
                Assert.assertEquals(0L, tracker1.getUsed());
                Assert.assertEquals(0L, tracker2.getUsed());
            } finally {
                mem1.close();
                mem2.close();
            }

            // 2. Multi-threaded race between late reader release + pool reuse, `ExecutionMemory.end()`,
            // and concurrent `shareMode()` / `remove()` probes across both ROWS and VALUES outputs.
            final int rounds = 400;
            final AtomicReference<Throwable> threadFailure = new AtomicReference<>();
            for (int round = 0; round < rounds; round++) {
                final boolean isFailed = (round & 1) == 0;
                final ExecutionMemory memA = new ExecutionMemory(null);
                memA.setNext();
                final ExecutionMemory memB = new ExecutionMemory(null);
                memB.setNext();
                final BufferPool racePool = new BufferPool();
                final ObjList<NativeOutputs> held = new ObjList<>(4);
                try (
                        MemoryTracker trkA = engine.getMemoryTrackerProvider().acquire(sqlExecutionContext.getSecurityContext(), 10 + round, MemoryTrackerWorkload.QUERY);
                        MemoryTracker trkB = engine.getMemoryTrackerProvider().acquire(sqlExecutionContext.getSecurityContext(), 1000 + round, MemoryTrackerWorkload.QUERY)
                ) {
                    memA.begin(trkA);
                    racePool.open(trkA);
                    for (int k = 0; k < 4; k++) {
                        final NativeOutputs out = racePool.takeOutputs((k & 1) == 0 ? NativeOutputs.Kind.ROWS : NativeOutputs.Kind.VALUES);
                        out.open(memA, trkA);
                        Assert.assertNotEquals(0L, out.getAddress());
                        held.add(out);
                    }
                    // End generation while readers still hold all 4 allocations.
                    Assert.assertNull(racePool.release(null));

                    final CyclicBarrier start = new CyclicBarrier(3);
                    final Thread lateReader = new Thread(() -> {
                        try {
                            start.await();
                            for (int k = 0; k < held.size(); k++) {
                                final Throwable err = held.getQuick(k).allocation.release(null);
                                if (err != null) {
                                    throw err;
                                }
                            }
                            memB.begin(trkB);
                            racePool.open(trkB);
                            final NativeOutputs r0 = racePool.takeOutputs(NativeOutputs.Kind.ROWS);
                            final NativeOutputs r1 = racePool.takeOutputs(NativeOutputs.Kind.VALUES);
                            r0.open(memB, trkB);
                            r1.open(memB, trkB);
                            Assert.assertNotEquals(0L, r0.getAddress());
                            Assert.assertNotEquals(0L, r1.getAddress());
                            Assert.assertNull(r0.allocation.release(null));
                            Assert.assertNull(r1.allocation.release(null));
                            Assert.assertNull(racePool.release(null));
                            Assert.assertNull(memB.end(true, null));
                        } catch (Throwable th) {
                            threadFailure.compareAndSet(null, th);
                        }
                    });
                    final Thread observer = new Thread(() -> {
                        try {
                            start.await();
                            for (int k = 0; k < held.size(); k++) {
                                final int mode = held.getQuick(k).shareMode(memA);
                                Assert.assertTrue(mode >= 0 && mode <= 2);
                            }
                        } catch (Throwable th) {
                            threadFailure.compareAndSet(null, th);
                        }
                    });
                    lateReader.start();
                    observer.start();
                    start.await();
                    final Throwable endErr = memA.end(isFailed, null);
                    lateReader.join();
                    observer.join();
                    if (endErr != null) {
                        throw new AssertionError("memA.end failed on round " + round, endErr);
                    }
                    final Throwable bg = threadFailure.getAndSet(null);
                    if (bg != null) {
                        throw new AssertionError("background thread failed on round " + round, bg);
                    }
                    Assert.assertEquals("round " + round + " trkA leaked", 0L, trkA.getUsed());
                    Assert.assertEquals("round " + round + " trkB leaked", 0L, trkB.getUsed());
                } finally {
                    memA.close();
                    memB.close();
                }
            }
        });
    }

    @Test(timeout = 60_000)
    public void testNativeCursorReaderReusesScalarAdaptersCleanlyAcrossExecutions() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, 's' || x str, timestamp_sequence('2024-01-01', 86_400_000_000L) ts FROM long_sequence(5)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u_str AS (SELECT 's3'::STRING s, '2024-01-03T00:00:00.000000Z'::VARCHAR vts, '2024-01-03'::TIMESTAMP ts)");
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // 1. Scalar STRING comparison (reuses Scalar.sink across executions)
                try (RecordCursorFactory factory = select("SELECT x FROM t WHERE str = (SELECT s FROM u_str)")) {
                    for (int i = 0; i < 3; i++) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            assertCursor("x\n3\n", cursor, factory.getMetadata(), true);
                        }
                    }
                }
                // 2. Scalar published timestamp bound (reuses Row.publishedRecord across executions)
                try (RecordCursorFactory factory = select("SELECT x FROM t WHERE ts >= (SELECT max(ts) FROM u_str)")) {
                    for (int i = 0; i < 3; i++) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            assertCursor("x\n3\n4\n5\n", cursor, factory.getMetadata(), true);
                        }
                    }
                }
                // 3. Scalar VARCHAR timestamp text (reuses Scalar.instant across valid, invalid, and NULL)
                try (RecordCursorFactory factory = select("SELECT x FROM t WHERE ts >= (SELECT vts FROM u_str)")) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertCursor("x\n3\n4\n5\n", cursor, factory.getMetadata(), true);
                    }

                    execute("TRUNCATE TABLE u_str");
                    execute("INSERT INTO u_str VALUES ('s1', 'not-a-timestamp', '2024-01-01')");
                    Assert.assertThrows(SqlException.class, () -> {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            cursor.hasNext();
                        }
                    });

                    execute("TRUNCATE TABLE u_str");
                    execute("INSERT INTO u_str VALUES ('s4', NULL, '2024-01-04')");
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertCursor("x\n", cursor, factory.getMetadata(), true);
                    }

                    execute("TRUNCATE TABLE u_str");
                    execute("INSERT INTO u_str VALUES ('s4', '2024-01-04T00:00:00.000000Z', '2024-01-04')");
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertCursor("x\n4\n5\n", cursor, factory.getMetadata(), true);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test(timeout = 60_000)
    public void testNativeSlotValuesChargesDescriptorsToMemoryTracker() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT x FROM long_sequence(3))");
            final String sql = "SELECT x FROM t WHERE x > (SELECT min(x) FROM s) AND x <= (SELECT max(x) + 2 FROM s)";
            final long beforeDefault = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1L << 20);
                try (
                        MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(sqlExecutionContext.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                        SqlExecutionContextImpl own = new SqlExecutionContextImpl(engine, 1)
                ) {
                    own.with(sqlExecutionContext.getSecurityContext(), null, null, -1, null);
                    own.setMemoryTracker(tracker);
                    own.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursor cursor = factory.getCursor(own)) {
                        assertCursor("x\n2\n3\n4\n5\n", cursor, factory.getMetadata(), true);
                    }
                    Assert.assertEquals(0L, tracker.getUsed());
                }
                // Tight memory limit must fail cleanly without leaking descriptors or tracker charges.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64);
                try (
                        MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(sqlExecutionContext.getSecurityContext(), 2, MemoryTrackerWorkload.QUERY);
                        SqlExecutionContextImpl own = new SqlExecutionContextImpl(engine, 1)
                ) {
                    own.with(sqlExecutionContext.getSecurityContext(), null, null, -1, null);
                    own.setMemoryTracker(tracker);
                    own.setQueryEngine(QueryEngine.BATCH);
                    final CairoException oom = Assert.assertThrows(CairoException.class, () -> {
                        try (RecordCursor cursor = factory.getCursor(own)) {
                            while (cursor.hasNext()) {
                                cursor.getRecord().getLong(0);
                            }
                        }
                    });
                    Assert.assertTrue(oom.getFlyweightMessage().toString(), oom.isOutOfMemory());
                    Assert.assertEquals(0L, tracker.getUsed());
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(prev);
            }
            Assert.assertEquals(beforeDefault, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT));
        });
    }

    @Test(timeout = 60_000)
    public void testOverRoomOutputsReleaseRacesCleanlyWithPoolReleaseAndExecutionMemoryEnd() throws Exception {
        assertMemoryLeak(() -> {
            // 64 KiB limit -> QueryBudget.canPoolBatches allows at most limit / 8 = 8 KiB spare bytes.
            // A 2048-row LONG batch occupies 16 KiB (> 8 KiB), forcing BufferPool.recycle() down the
            // `isOverRoom` -> `freeMemory()` -> `outputs.releaseDetached()` path while racing against
            // `pool.release()` + `ExecutionMemory.end()`.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64 << 10);
            final int rowCount = 2_048;
            final long dataBytes = (long) rowCount * Long.BYTES;
            final long srcData = Unsafe.calloc(dataBytes, MemoryTag.NATIVE_DEFAULT);
            final long colDesc = Unsafe.calloc(NativeExpressions.COLUMN_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
            final long copier = NativePipelines.createRowCopier(Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT, null));
            try {
                Unsafe.putInt(colDesc + NativeExpressions.COLUMN_DESC_LAYOUT_OFFSET, ColumnView.LAYOUT_FIXED);
                Unsafe.putInt(colDesc + NativeExpressions.COLUMN_DESC_TYPE_OFFSET, ColumnType.LONG);
                Unsafe.putLong(colDesc + NativeExpressions.COLUMN_DESC_DATA_OFFSET, srcData);
                Unsafe.putLong(colDesc + NativeExpressions.COLUMN_DESC_DATA_SIZE_OFFSET, dataBytes);
                Unsafe.putInt(colDesc + NativeExpressions.COLUMN_DESC_IDENTITY_STEP_OFFSET, 1);

                final int rounds = 400;
                final AtomicReference<Throwable> threadFailure = new AtomicReference<>();
                for (int round = 0; round < rounds; round++) {
                    final boolean isFailed = (round & 1) == 0;
                    final ExecutionMemory mem = new ExecutionMemory(null);
                    mem.setNext();
                    final BufferPool pool = new BufferPool();
                    try (MemoryTracker trk = engine.getMemoryTrackerProvider().acquire(sqlExecutionContext.getSecurityContext(), 2_000 + round, MemoryTrackerWorkload.QUERY)) {
                        mem.begin(trk);
                        pool.open(trk);
                        final NativeOutputs out = pool.takeOutputs(NativeOutputs.Kind.ROWS);
                        out.open(mem, trk);
                        final long batchAddr = out.getAddress();
                        Assert.assertTrue(NativePipelines.copyBounded(copier, colDesc, 1, rowCount, dataBytes * 2, batchAddr));
                        Assert.assertTrue("capacity must exceed limit/8 to force isOverRoom", out.getCapacity() >= dataBytes);

                        final CyclicBarrier start = new CyclicBarrier(2);
                        final Thread reader = new Thread(() -> {
                            try {
                                start.await();
                                final Throwable err = out.allocation.release(null);
                                if (err != null) {
                                    throw err;
                                }
                            } catch (Throwable th) {
                                threadFailure.compareAndSet(null, th);
                            }
                        });
                        reader.start();
                        start.await();
                        final Throwable poolErr = pool.release(null);
                        final Throwable endErr = mem.end(isFailed, poolErr);
                        reader.join();
                        if (endErr != null) {
                            throw new AssertionError("round " + round + " end failed", endErr);
                        }
                        final Throwable bg = threadFailure.getAndSet(null);
                        if (bg != null) {
                            throw new AssertionError("round " + round + " reader failed", bg);
                        }
                        Assert.assertEquals("round " + round + " tracker leaked", 0L, trk.getUsed());
                    } finally {
                        mem.close();
                    }
                }
            } finally {
                NativePipelines.destroyRowCopier(copier);
                Unsafe.free(colDesc, NativeExpressions.COLUMN_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(srcData, dataBytes, MemoryTag.NATIVE_DEFAULT);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }
}
