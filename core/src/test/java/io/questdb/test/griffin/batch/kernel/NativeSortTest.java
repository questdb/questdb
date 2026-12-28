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

package io.questdb.test.griffin.batch.kernel;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeOrderBy;
import io.questdb.griffin.batch.kernel.NativeSort;
import io.questdb.griffin.batch.kernel.NativeTablePages;
import io.questdb.test.griffin.batch.BatchOperatorWhiteBoxVerifiers;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * The contract of the calls of the sort kernel that the batch engine uses: its descriptor layouts, and the merge of
 * streams with the errors of misuse.
 */
public class NativeSortTest extends AbstractCairoTest {
    private static final long ALLOCATOR = Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT);

    @Test
    public void testLayouts() {
        Assert.assertEquals(NativeSort.KEY_SIZE, NativeSort.keySize());
        Assert.assertEquals(12, NativeSort.KEY_SYMBOL_COUNT_OFFSET);
        Assert.assertEquals(NativeSort.STRETCH_SIZE, NativeSort.stretchSize());
        Assert.assertEquals(NativeOrderBy.DESC_SIZE, NativeOrderBy.descSize());
        Assert.assertEquals(NativeTablePages.DESC_SIZE, NativeTablePages.descSize());
    }

    @Test
    public void testBatchMergeZeroCopy() throws Exception {
        assertMemoryLeak(() -> BatchOperatorWhiteBoxVerifiers.verifyBatchMergeZeroCopy(sqlExecutionContext));
    }

    @Test
    public void testBatchLimitEmptyBatchAndPassedTail() throws Exception {
        assertMemoryLeak(() -> BatchOperatorWhiteBoxVerifiers.verifyBatchLimitEmptyBatchAndPassedTail(sqlExecutionContext));
    }

    @Test
    public void testStreamsRejectsUnsorted() throws Exception {
        assertMemoryLeak(() -> {
            final long streams = NativeSort.createStreams(ALLOCATOR, ColumnType.TIMESTAMP, 2, false);
            final long column = Unsafe.calloc(NativeExpressions.COLUMN_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
            try (Column bad = new Column(10, 20, 5, 30); Column good0 = new Column(10, 30); Column good1 = new Column(20, 40)) {
                describeColumn(column, ColumnType.TIMESTAMP, bad.address, 4);
                assertFails(() -> NativeSort.feedStream(streams, 0, column, 4), "unsorted stream batch");
                describeColumn(column, ColumnType.TIMESTAMP, good0.address, 2);
                Assert.assertEquals(0, NativeSort.feedStream(streams, 0, column, 2));
                describeColumn(column, ColumnType.TIMESTAMP, good1.address, 2);
                Assert.assertEquals(0, NativeSort.feedStream(streams, 1, column, 2));
                assertStep(streams, 10, 0, 0, 1, 1, 0, 1, 0, 1, 2);
            } finally {
                Unsafe.free(column, NativeExpressions.COLUMN_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
                NativeSort.destroyStreams(streams);
            }
        });
    }

    @Test
    public void testStreams() throws Exception {
        assertMemoryLeak(() -> {
            final long streams = NativeSort.createStreams(ALLOCATOR, ColumnType.TIMESTAMP, 2, false);
            final long column = Unsafe.calloc(NativeExpressions.COLUMN_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
            try (Column first = new Column(1, 3, 3, 9); Column second = new Column(3, 4, 10)) {
                Assert.assertEquals(0, Unsafe.getLong(NativeSort.stepStreams(streams, 10) + NativeSort.STEP_COUNT_OFFSET));
                describeColumn(column, ColumnType.TIMESTAMP, first.address, 4);
                Assert.assertEquals(0, NativeSort.feedStream(streams, 0, column, 4));
                assertFails(() -> NativeSort.feedStream(streams, 0, column, 4), "a batch for stream 0 of 2");
                describeColumn(column, ColumnType.TIMESTAMP, second.address, 3);
                Assert.assertEquals(0, NativeSort.feedStream(streams, 1, column, 3));
                // of equal rows, those of the first stream come first, and the step ends with the last row of a stream
                assertStep(streams, 2, 0, 0, 2);
                assertStep(streams, 10, 0, 2, 3, 1, 0, 2, 0, 3, 4);
                assertStep(streams, 10, 1, 2, 3);
                Assert.assertEquals(0, Unsafe.getLong(NativeSort.stepStreams(streams, 10) + NativeSort.STEP_COUNT_OFFSET));
            } finally {
                Unsafe.free(column, NativeExpressions.COLUMN_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
                NativeSort.destroyStreams(streams);
            }
        });
    }

    private static void assertFails(Runnable call, String message) {
        try {
            call.run();
            Assert.fail("expected: " + message);
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), message);
        }
    }

    private static void assertStep(long streams, int maxRows, int... stretches) {
        final long step = NativeSort.stepStreams(streams, maxRows);
        Assert.assertEquals(stretches.length / 3, Unsafe.getLong(step + NativeSort.STEP_COUNT_OFFSET));
        final long address = Unsafe.getLong(step + NativeSort.STEP_STRETCHES_OFFSET);
        for (int i = 0; i < stretches.length; i++) {
            Assert.assertEquals("int " + i, stretches[i], Unsafe.getInt(address + (long) i * Integer.BYTES));
        }
    }

    private static void describeColumn(long descriptor, int type, long data, int rows) {
        Vect.memset(descriptor, NativeExpressions.COLUMN_DESC_SIZE, 0);
        Unsafe.putLong(descriptor + NativeExpressions.COLUMN_DESC_DATA_OFFSET, data);
        Unsafe.putLong(descriptor + NativeExpressions.COLUMN_DESC_DATA_SIZE_OFFSET, (long) rows * Long.BYTES);
        Unsafe.putInt(descriptor + NativeExpressions.COLUMN_DESC_IDENTITY_STEP_OFFSET, 1);
        Unsafe.putInt(descriptor + NativeExpressions.COLUMN_DESC_LAYOUT_OFFSET, ColumnView.LAYOUT_FIXED);
        Unsafe.putInt(descriptor + NativeExpressions.COLUMN_DESC_TYPE_OFFSET, type);
    }

    private static class Column implements AutoCloseable {
        final long address;
        final long size;

        Column(int rows) {
            this.size = (long) rows * Long.BYTES;
            this.address = Unsafe.calloc(size, MemoryTag.NATIVE_DEFAULT);
        }

        Column(long... values) {
            this(values.length);
            for (int i = 0; i < values.length; i++) {
                Unsafe.putLong(address + (long) i * Long.BYTES, values[i]);
            }
        }

        @Override
        public void close() {
            Unsafe.free(address, size, MemoryTag.NATIVE_DEFAULT);
        }
    }
}
