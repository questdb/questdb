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
import io.questdb.griffin.batch.NativeProgramWriter;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeKeySet;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Unsafe;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Objects;
import java.util.function.LongSupplier;

/**
 * Every call of the Rust kernels that allocates asks the memory tracker of the query to free what it can do without
 * before the call fails with the memory limit: a holder takes all the memory the query has left before each call, and
 * frees it once an allocation asks.
 */
public class NativeCallMemoryTest extends AbstractCairoTest {

    @Test
    public void testCallFailsWhenNothingGivesWay() throws Exception {
        assertWithTracker(tracker -> {
            final long allocator = Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT, tracker);
            final long size = tracker.getAvailableBytes();
            final long held = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT, tracker);
            try {
                assertLimitExceeded(() -> NativeExpressions.createValues(allocator, tracker));
                assertLimitExceeded(() -> NativeKeySet.create(allocator, Long.BYTES, NativeKeySet.KEY_KIND_INTEGER, 2, 1, tracker));
                Assert.assertEquals(size, tracker.getUsed());
            } finally {
                Unsafe.free(held, size, MemoryTag.NATIVE_DEFAULT, tracker);
            }
        });
    }

    @Test
    public void testExpressionCalls() throws Exception {
        assertWithTracker(tracker -> {
            final long allocator = Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT, tracker);
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    Holder holder = new Holder(tracker);
                    NativeProgramWriter writer = new NativeProgramWriter();
                    DirectUtf8Sink text = new DirectUtf8Sink(16);
                    RecordCursorFactory factory = select("SELECT rpad(x::VARCHAR, 100, 'x')::VARCHAR v FROM long_sequence(100)");
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                // v IN (the values of a list, a value), whose set the state builds as it opens
                writer.argument(writer.column(0, ColumnType.VARCHAR), ColumnType.VARCHAR);
                writer.argument(writer.bindList(0, ColumnType.VARCHAR, 0), ColumnType.VARCHAR);
                writer.argument(writer.bind(1, ColumnType.VARCHAR, 0), ColumnType.VARCHAR);
                writer.root(writer.call("IN_VARCHAR", 0, ColumnType.BOOLEAN, 3));
                final long program = NativeExpressions.createProgram(Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT), writer.program(), writer.size());
                final long column = Unsafe.malloc(NativeExpressions.COLUMN_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
                long state = 0;
                long values = 0;
                try {
                    final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                    Assert.assertTrue(batch.ensureRows());
                    final int rows = batch.remaining();
                    Assert.assertEquals(100, rows);
                    NativeExpressionComparison.describe(column, Objects.requireNonNull(batch.denseColumn(0)), ColumnType.VARCHAR);
                    text.putAscii("a value past the bytes a view holds itself");

                    state = holder.call("createState", () -> NativeExpressions.createState(program, allocator, tracker));
                    final long opened = state;
                    holder.run("setBindList", () -> NativeExpressions.setBindList(opened, 0, column, 60, tracker));
                    holder.run("setBind", () -> NativeExpressions.setBind(opened, 1, text.ptr(), text.size(), tracker));
                    holder.run("open", () -> NativeExpressions.open(opened, tracker));
                    values = holder.call("createValues", () -> NativeExpressions.createValues(allocator, tracker));
                    final long outputs = values;
                    Assert.assertEquals(0, holder.call("evaluate",
                            () -> NativeExpressions.evaluate(opened, outputs, column, 1, rows, true, 0, null, tracker)));

                    final long description = NativeExpressions.describeValues(outputs);
                    final long output = Unsafe.getLong(description + NativeExpressions.VALUES_DESC_OUTPUTS_OFFSET);
                    final long data = Unsafe.getLong(output + NativeExpressions.OUTPUT_DESC_DATA_OFFSET);
                    for (int row = 0; row < rows; row++) {
                        Assert.assertEquals("row " + row, row < 60, Unsafe.getByte(data + row) == 1);
                    }
                } finally {
                    NativeExpressions.destroyValues(values);
                    NativeExpressions.destroyState(state);
                    NativeExpressions.destroyProgram(program);
                    Unsafe.free(column, NativeExpressions.COLUMN_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            }
        });
    }

    @Test
    public void testKeySetCalls() throws Exception {
        assertWithTracker(tracker -> {
            final long allocator = Unsafe.getNativeAllocator(MemoryTag.NATIVE_JOIN_MAP, tracker);
            final long keys = Unsafe.calloc(NativeKeySet.KEY_BATCH_SIZE, MemoryTag.NATIVE_DEFAULT);
            final long data = Unsafe.malloc(3 * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            final long lanes = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            try (Holder holder = new Holder(tracker)) {
                for (int i = 0; i < 3; i++) {
                    // the keys 7, 8 and 8
                    Unsafe.putLong(data + (long) i * Long.BYTES, 7 + (i + 1) / 2);
                }
                Unsafe.putLong(keys + NativeKeySet.KEY_BATCH_KEYS_OFFSET, data);
                Unsafe.putInt(keys + NativeKeySet.KEY_BATCH_COUNT_OFFSET, 3);
                Unsafe.putInt(keys + NativeKeySet.KEY_BATCH_WIDTH_OFFSET, Long.BYTES);
                Unsafe.putInt(keys + NativeKeySet.KEY_BATCH_KEY_COUNT_OFFSET, 3);
                for (int content : new int[]{NativeKeySet.CONTENT_KEYS, NativeKeySet.CONTENT_ROWS, NativeKeySet.CONTENT_SUMMARY}) {
                    long lane = 0;
                    final long set = holder.call("create " + content, () -> switch (content) {
                        case NativeKeySet.CONTENT_KEYS -> NativeKeySet.create(allocator, Long.BYTES, NativeKeySet.KEY_KIND_INTEGER, 3, 1, tracker);
                        case NativeKeySet.CONTENT_ROWS -> NativeKeySet.createRows(allocator, Long.BYTES, NativeKeySet.KEY_KIND_INTEGER, 3, 1, tracker);
                        default -> NativeKeySet.createSummary(allocator, Long.BYTES, NativeKeySet.KEY_KIND_INTEGER, 3, 1, NativeKeySet.OP_NE,
                                Long.BYTES, true, tracker);
                    });
                    try {
                        lane = holder.call("createLane " + content, () -> NativeKeySet.createLane(set, tracker));
                        final long collected = lane;
                        Unsafe.putLong(lanes, lane);
                        holder.run("collect " + content, () -> {
                            if (content == NativeKeySet.CONTENT_KEYS) {
                                NativeKeySet.collect(collected, keys, tracker);
                            } else {
                                NativeKeySet.collectPayload(collected, keys, keys, tracker);
                            }
                        });
                        Assert.assertEquals(1, NativeKeySet.partitionCount(set));
                        holder.run("finalizePartition " + content, () -> NativeKeySet.finalizePartition(set, 0, lanes, 1, tracker));
                        Assert.assertEquals(content == NativeKeySet.CONTENT_ROWS ? 3 : 2, NativeKeySet.distinctCount(set));
                    } finally {
                        NativeKeySet.destroyLane(lane);
                        NativeKeySet.destroy(set);
                    }
                }
            } finally {
                Unsafe.free(lanes, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(data, 3 * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(keys, NativeKeySet.KEY_BATCH_SIZE, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    private static void assertLimitExceeded(LongSupplier call) {
        final CairoException e = Assert.assertThrows(CairoException.class, call::getAsLong);
        Assert.assertTrue(e.isOutOfMemory());
        TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
    }

    private static void assertWithTracker(TrackerTest test) throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_048_576);
            try (MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(sqlExecutionContext.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY)) {
                test.run(tracker);
                Assert.assertEquals(0, tracker.getUsed());
            }
        });
    }

    @FunctionalInterface
    private interface TrackerTest {
        void run(MemoryTracker tracker) throws Exception;
    }

    /**
     * Holds the memory a query has left until an allocation asks for it.
     */
    private static final class Holder implements MemoryTracker.Reclaimer, AutoCloseable {
        private final MemoryTracker tracker;
        private int askCount;
        private long held;
        private long size;

        private Holder(MemoryTracker tracker) {
            this.tracker = tracker;
            Assert.assertTrue(tracker.addReclaimer(this));
        }

        @Override
        public void close() {
            tracker.removeReclaimer(this);
            free();
        }

        @Override
        public void reclaim() {
            askCount++;
            free();
        }

        private long call(String name, LongSupplier call) {
            free();
            size = tracker.getAvailableBytes();
            held = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT, tracker);
            askCount = 0;
            final long result = call.getAsLong();
            Assert.assertEquals(name + " asks once, and has the memory from then on", 1, askCount);
            return result;
        }

        private void free() {
            if (held != 0) {
                held = Unsafe.free(held, size, MemoryTag.NATIVE_DEFAULT, tracker);
            }
        }

        private void run(String name, Runnable call) {
            call(name, () -> {
                call.run();
                return 0;
            });
        }
    }
}
