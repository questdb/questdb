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
import io.questdb.cairo.idx.CoveringCompressor;
import io.questdb.griffin.batch.kernel.NativeCovering;
import io.questdb.std.MemoryTag;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * Reads of the blocks that {@link CoveringCompressor} writes against the values that it wrote.
 */
public class NativeCoveringTest extends AbstractTest {

    @Test
    public void testCorruptBlockFailsTheRead() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long memory = Unsafe.calloc(1024, MemoryTag.NATIVE_DEFAULT);
            try {
                Unsafe.putInt(memory, 10);
                final CairoException e = Assert.assertThrows(CairoException.class,
                        () -> NativeCovering.read(memory, 512, true, Long.BYTES, false, 5, 6, false, memory + 512));
                TestUtils.assertContains(e.getFlyweightMessage(), "a block has 10 values, not those of 5..11");
            } finally {
                Unsafe.free(memory, 1024, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testReadsWhatTheCompressorWrites() throws Exception {
        final Rnd rnd = TestUtils.generateRandom(LOG);
        TestUtils.assertMemoryLeak(() -> {
            for (int type : new int[]{ColumnType.DOUBLE, ColumnType.FLOAT, ColumnType.LONG, ColumnType.TIMESTAMP, ColumnType.INT, ColumnType.SHORT, ColumnType.BYTE}) {
                for (int round = 0; round < 200; round++) {
                    assertReads(type, 1 + rnd.nextInt(3_000), rnd);
                }
            }
        });
    }

    private static void assertReads(int type, int count, Rnd rnd) {
        final int size = ColumnType.sizeOf(type);
        final long valuesSize = (long) count * size;
        final long blockCapacity = CoveringCompressor.maxCompressedSize(count, type);
        final long workspaceSize = (long) count * Long.BYTES;
        final long values = Unsafe.malloc(valuesSize, MemoryTag.NATIVE_DEFAULT);
        final long output = Unsafe.malloc(valuesSize, MemoryTag.NATIVE_DEFAULT);
        final long block = Unsafe.malloc(blockCapacity, MemoryTag.NATIVE_DEFAULT);
        final long workspace = Unsafe.malloc(workspaceSize, MemoryTag.NATIVE_DEFAULT);
        final long exceptions = Unsafe.malloc(count, MemoryTag.NATIVE_DEFAULT);
        try {
            write(type, values, count, rnd);
            final int blockSize = switch (type) {
                case ColumnType.DOUBLE ->
                        CoveringCompressor.compressDoubles(values, count, 3, block, workspace, exceptions);
                case ColumnType.FLOAT -> CoveringCompressor.compressFloats(values, count, block, workspace, exceptions);
                case ColumnType.LONG -> CoveringCompressor.compressLongs(values, count, block);
                case ColumnType.TIMESTAMP ->
                        CoveringCompressor.compressLongsLinearPred(values, count, block, workspace);
                case ColumnType.INT -> CoveringCompressor.compressInts(values, count, block, workspace);
                case ColumnType.SHORT -> CoveringCompressor.compressShorts(values, count, block, workspace);
                default -> CoveringCompressor.compressBytes(values, count, block, workspace);
            };
            final boolean isFloat = type == ColumnType.DOUBLE || type == ColumnType.FLOAT;
            for (int i = 0; i < 4; i++) {
                final int lo = rnd.nextInt(count);
                final int rows = 1 + rnd.nextInt(count - lo);
                final boolean isBackward = rnd.nextBoolean();
                NativeCovering.read(block, blockSize, true, size, isFloat, lo, rows, isBackward, output);
                for (int row = 0; row < rows * size; row++) {
                    final int value = isBackward ? lo + rows - 1 - row / size : lo + row / size;
                    if (Unsafe.getByte(output + row) != Unsafe.getByte(values + (long) value * size + row % size)) {
                        Assert.fail(ColumnType.nameOf(type) + ", count=" + count + ", lo=" + lo + ", rows=" + rows + ", row=" + row / size);
                    }
                }
            }
        } finally {
            Unsafe.free(values, valuesSize, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(output, valuesSize, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(block, blockCapacity, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(workspace, workspaceSize, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(exceptions, count, MemoryTag.NATIVE_DEFAULT);
        }
    }

    /**
     * Writes values that differ by a random number of bits, some of them special ones.
     */
    private static void write(int type, long values, int count, Rnd rnd) {
        final int size = ColumnType.sizeOf(type);
        final int shift = rnd.nextInt(Long.SIZE);
        final double scale = Math.pow(10, rnd.nextInt(6));
        final long step = rnd.nextInt(1_000_000);
        final boolean hasSpecial = rnd.nextBoolean();
        for (int i = 0; i < count; i++) {
            final long value = rnd.nextLong() >> shift;
            final long address = values + (long) i * size;
            final int special = hasSpecial ? rnd.nextInt(50) : -1;
            switch (type) {
                case ColumnType.DOUBLE ->
                        Unsafe.putDouble(address, special == 0 ? Double.NaN : special == 1 ? -0.0 : special == 2 ? Double.NEGATIVE_INFINITY : value / scale);
                case ColumnType.FLOAT ->
                        Unsafe.putFloat(address, special == 0 ? Float.NaN : special == 1 ? -0.0f : special == 2 ? Float.MIN_VALUE : (float) (value / scale));
                case ColumnType.TIMESTAMP -> Unsafe.putLong(address, i * step + (value >> 8));
                case ColumnType.LONG -> Unsafe.putLong(address, special == 0 ? Long.MIN_VALUE : value);
                case ColumnType.INT -> Unsafe.putInt(address, special == 0 ? Integer.MIN_VALUE : (int) value);
                case ColumnType.SHORT -> Unsafe.putShort(address, (short) value);
                default -> Unsafe.putByte(address, (byte) value);
            }
        }
    }
}
