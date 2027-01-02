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
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.expr.NativeProgramWriter;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.batch.kernel.NativeColumns;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeJoins;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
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
 * Every call of the Rust kernels that allocates fails with the memory limit of the query, and leaves objects that Java
 * can destroy: a holder takes all the memory the query has left before each call.
 */
public class NativeCallMemoryTest extends AbstractCairoTest {

    /**
     * A call that breaks the contract of a kernel tells of a defect of the engine. The memory limit does not, see
     * {@link Holder#assertFails}, nor does a limit that the data of a query passes, see NativeRegexExpressionTest.
     */
    @Test
    public void testFailuresTellDefects() throws Exception {
        assertWithTracker(tracker -> {
            final long allocator = Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT, tracker);
            final CairoException defect = Assert.assertThrows(CairoException.class, () -> NativeExpressions.createState(0, allocator));
            Assert.assertTrue(defect.isKernelDefect() && defect.isCritical() && !defect.isOutOfMemory());
        });
    }

    @Test
    public void testExpressionCalls() throws Exception {
        assertWithTracker(tracker -> {
            execute("CREATE TABLE t AS (SELECT rpad(x::VARCHAR, 100, 'x')::VARCHAR v FROM long_sequence(100))");
            final long allocator = Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT, tracker);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    Holder holder = new Holder(tracker);
                    NativeProgramWriter writer = new NativeProgramWriter();
                    DirectUtf8Sink text = new DirectUtf8Sink(16);
                    RecordCursorFactory factory = select("SELECT v FROM t");
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                // v IN (the values of a list, a value), whose set the state builds as it opens
                writer.argument(writer.column(0, ColumnType.VARCHAR), ColumnType.VARCHAR);
                writer.argument(writer.bindList(0, ColumnType.VARCHAR, 0), ColumnType.VARCHAR);
                writer.argument(writer.bind(1, ColumnType.VARCHAR, 0), ColumnType.VARCHAR);
                writer.root(writer.call("IN_VARCHAR", 0, ColumnType.BOOLEAN, 3));
                // the state lies in the memory of its program, but for the values
                final long program = holder.call(() -> NativeExpressions.createProgram(allocator, writer.program(), writer.size()));
                final long column = Unsafe.malloc(NativeExpressions.COLUMN_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
                // the two slots, and the entry of the text of the second
                final long slotsSize = 2 * NativeExpressions.SLOT_DESC_SIZE + 2 * Long.BYTES;
                final long slots = Unsafe.calloc(slotsSize, MemoryTag.NATIVE_DEFAULT);
                long state = 0;
                long values = 0;
                try {
                    final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                    Assert.assertTrue(batch.ensureRows());
                    final int rows = batch.remaining();
                    Assert.assertEquals(100, rows);
                    NativeExpressionComparison.describe(column, Objects.requireNonNull(batch.denseColumn(0)), ColumnType.VARCHAR);
                    text.putAscii("a value past the bytes a view holds itself");

                    state = holder.call(() -> NativeExpressions.createState(program, allocator));
                    final long opened = state;
                    Unsafe.copyMemory(column, slots, NativeExpressions.COLUMN_DESC_SIZE);
                    Unsafe.putLong(slots + NativeExpressions.SLOT_DESC_COUNT_OFFSET, 60);
                    final long textSlot = slots + NativeExpressions.SLOT_DESC_SIZE;
                    final long textEntry = textSlot + NativeExpressions.SLOT_DESC_SIZE;
                    Unsafe.putLong(textEntry, (long) text.size() << 4);
                    Unsafe.putLong(textEntry + Long.BYTES, text.ptr());
                    Unsafe.putInt(textSlot + NativeExpressions.COLUMN_DESC_LAYOUT_OFFSET, ColumnView.LAYOUT_VARCHAR_SLICE);
                    Unsafe.putInt(textSlot + NativeExpressions.COLUMN_DESC_TYPE_OFFSET, ColumnType.VARCHAR);
                    Unsafe.putLong(textSlot + NativeExpressions.COLUMN_DESC_AUX_OFFSET, textEntry);
                    Unsafe.putLong(textSlot + NativeExpressions.COLUMN_DESC_AUX_SIZE_OFFSET, 2 * Long.BYTES);
                    Unsafe.putLong(textSlot + NativeExpressions.SLOT_DESC_COUNT_OFFSET, 1);
                    // the state reads the slots where they are, which takes no memory
                    NativeExpressions.bind(opened, slots, 2);
                    holder.run(() -> NativeExpressions.open(opened));
                    values = holder.call(() -> NativeExpressions.createValues(allocator));
                    final long outputs = values;
                    Assert.assertEquals(rows, holder.call(() -> NativeExpressions.evaluate(opened, outputs, column, 1, rows, 0, true, 0)));

                    final long output = Unsafe.getLong(outputs + NativeExpressions.VALUES_DESC_OUTPUTS_OFFSET);
                    final long data = Unsafe.getLong(output + NativeExpressions.OUTPUT_DESC_DATA_OFFSET);
                    for (int row = 0; row < rows; row++) {
                        Assert.assertEquals("row " + row, row < 60, Unsafe.getByte(data + row) == 1);
                    }
                } finally {
                    NativeExpressions.destroyValues(values);
                    NativeExpressions.destroyState(state);
                    NativeExpressions.destroyProgram(program);
                    Unsafe.free(slots, slotsSize, MemoryTag.NATIVE_DEFAULT);
                    Unsafe.free(column, NativeExpressions.COLUMN_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testJoinCalls() throws Exception {
        assertWithTracker(tracker -> {
            final long allocator = Unsafe.getNativeAllocator(MemoryTag.NATIVE_JOIN_MAP, tracker);
            final long column = Unsafe.calloc(NativeExpressions.COLUMN_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
            final long data = Unsafe.malloc(3 * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            final long lasting = Unsafe.calloc(1, MemoryTag.NATIVE_DEFAULT);
            long batch = 0;
            try (Holder holder = new Holder(tracker)) {
                batch = holder.call(() -> NativeRowBatch.create(allocator));
                for (int i = 0; i < 3; i++) {
                    // the keys 7, 8 and 8
                    Unsafe.putLong(data + (long) i * Long.BYTES, 7 + (i + 1) / 2);
                }
                Unsafe.putInt(column + NativeExpressions.COLUMN_DESC_LAYOUT_OFFSET, ColumnView.LAYOUT_FIXED);
                Unsafe.putInt(column + NativeExpressions.COLUMN_DESC_TYPE_OFFSET, ColumnType.LONG);
                Unsafe.putLong(column + NativeExpressions.COLUMN_DESC_DATA_OFFSET, data);
                Unsafe.putLong(column + NativeExpressions.COLUMN_DESC_DATA_SIZE_OFFSET, 3 * Long.BYTES);
                Unsafe.putInt(column + NativeExpressions.COLUMN_DESC_IDENTITY_STEP_OFFSET, 1);
                // a join on the key, then one without keys, and a call that fails as it collects, then one after it did
                for (int keyCount : new int[]{1, 0}) {
                    for (boolean isCollected : new boolean[]{false, true}) {
                        final long spec = createJoinSpec(keyCount);
                        long build = 0;
                        long driver = 0;
                        long probe = 0;
                        long reader = 0;
                        try {
                            build = holder.call(() -> NativeJoins.createBuild(spec, allocator, 3, 0));
                            driver = holder.call(() -> NativeJoins.createBuildDriver(spec, allocator));
                            probe = holder.call(() -> NativeJoins.createProbe(spec, false, allocator));
                            reader = holder.call(() -> NativeJoins.createReader(spec, allocator));
                            final long rows = build;
                            final long collector = driver;
                            final Runnable push = () -> NativeJoins.push(rows, collector, column, 1, 3, lasting);
                            if (!isCollected) {
                                holder.assertFails(push);
                                continue;
                            }
                            push.run();
                            NativeJoins.finish(rows, collector);
                            int tasks;
                            while (true) {
                                tasks = NativeJoins.nextRoundStep(rows, 0, 0, 0, 0, 1);
                                if (tasks == NativeJoins.ROUND_NOT_DONE) {
                                    continue;
                                }
                                if (tasks <= 0) {
                                    break;
                                }
                                for (int i = 0; i < tasks; i++) {
                                    NativeJoins.merge(rows, collector, i);
                                }
                            }
                            Assert.assertEquals(3, NativeJoins.rowCount(rows));
                            NativeJoins.begin(probe, rows, column, 1, 3);
                            int count = 0;
                            int progress;
                            do {
                                progress = NativeJoins.next(probe, rows, 0, Long.MAX_VALUE, batch);
                                count += NativeRowBatch.rowCount(batch);
                            } while (progress == NativeRowBatch.PROGRESS_HAS_OUTPUT);
                            Assert.assertEquals(NativeRowBatch.PROGRESS_NEEDS_INPUT, progress);
                            // 7 meets one row and each 8 two, and without keys each row three
                            Assert.assertEquals(keyCount > 0 ? 5 : 9, count);
                        } finally {
                            NativeJoins.destroyReader(reader);
                            NativeJoins.destroyProbe(probe);
                            NativeJoins.destroyBuildDriver(driver);
                            NativeJoins.destroyBuild(build);
                            NativeJoins.destroySpec(spec);
                        }
                    }
                }
            } finally {
                NativeRowBatch.destroy(batch);
                Unsafe.free(lasting, 1, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(data, 3 * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(column, NativeExpressions.COLUMN_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    /**
     * A FULL join of two sides of one LONG column, by that column or, with {@code keyCount} 0, of all pairs, which puts
     * out the columns of both.
     */
    private static long createJoinSpec(int keyCount) {
        final long keys = NativeJoins.SPEC_SIZE;
        final long stored = keys + NativeColumns.KEY_SIZE;
        final long output = stored + NativeColumns.COLUMN_SIZE;
        final long size = output + Integer.BYTES;
        final long address = Unsafe.calloc(size, MemoryTag.NATIVE_DEFAULT);
        try {
            NativeColumns.putKey(address + keys, ColumnType.LONG, 0, 0, true);
            NativeColumns.putColumn(address + stored, 0, ColumnType.LONG);
            Unsafe.putInt(address + NativeJoins.SPEC_KIND_OFFSET, NativeJoins.KIND_FULL);
            Unsafe.putLong(address + NativeJoins.SPEC_KEYS_OFFSET, address + keys);
            Unsafe.putLong(address + NativeJoins.SPEC_KEY_COUNT_OFFSET, keyCount);
            Unsafe.putLong(address + NativeJoins.SPEC_STORED_OFFSET, address + stored);
            Unsafe.putLong(address + NativeJoins.SPEC_STORED_COUNT_OFFSET, 1);
            Unsafe.putLong(address + NativeJoins.SPEC_OUTPUT_OFFSET, address + output);
            Unsafe.putLong(address + NativeJoins.SPEC_OUTPUT_COUNT_OFFSET, 1);
            Unsafe.putLong(address + NativeJoins.SPEC_RESIDUAL_COUNT_OFFSET, -1);
            Unsafe.putLong(address + NativeJoins.SPEC_DEFERRED_COUNT_OFFSET, -1);
            Unsafe.putLong(address + NativeJoins.SPEC_PAIRED_OFFSET, -1);
            Unsafe.putLong(address + NativeJoins.SPEC_EXTREMES_OFFSET, -1);
            Unsafe.putLong(address + NativeJoins.SPEC_DEFERRED_COUNT_OFFSET, -1);
            return NativeJoins.createSpec(address, Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT));
        } finally {
            Unsafe.free(address, size, MemoryTag.NATIVE_DEFAULT);
        }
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
     * Holds the memory a query has left while a call fails for it.
     */
    private static final class Holder implements AutoCloseable {
        private final MemoryTracker tracker;
        private long held;
        private long size;

        private Holder(MemoryTracker tracker) {
            this.tracker = tracker;
        }

        @Override
        public void close() {
            held = Unsafe.free(held, size, MemoryTag.NATIVE_DEFAULT, tracker);
        }

        private void assertFails(Runnable call) {
            size = tracker.getAvailableBytes();
            held = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT, tracker);
            final CairoException e = Assert.assertThrows(CairoException.class, call::run);
            Assert.assertTrue(e.isOutOfMemory() && !e.isKernelDefect() && !e.isCritical());
            TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
            close();
        }

        /**
         * The result of {@code call}, which fails without memory and may run again with it.
         */
        private long call(LongSupplier call) {
            assertFails(call::getAsLong);
            return call.getAsLong();
        }

        private void run(Runnable call) {
            assertFails(call);
            call.run();
        }
    }
}
