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


package io.questdb.griffin.batch.window;

import io.questdb.cairo.lv.LiveViewCheckpointRingStateSink;
import io.questdb.cairo.lv.LiveViewStatePageReader;
import io.questdb.cairo.lv.LiveViewStatePageWriter;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.std.Unsafe;

/**
 * The checkpoint codec of a kernel whose state of a partition holds every field legacy's function of the call writes,
 * one 8-byte word each, legacy's DOUBLE fields in their raw bits: legacy's state page is those words in legacy's
 * order, format version 1, and legacy's anchor reset zeroes them. It serves the families whose legacy state is a
 * fixed set of LONG and DOUBLE fields: row_number(), the frame aggregates over the frame that ends at the current row
 * and the moving averages.
 */
final class LiveViewKernelCheckpointWords implements LiveViewKernelCheckpoint {
    private final boolean isDirtyTracked;
    private final WindowKernel kernel;
    // the word of the kernel's state that holds each of legacy's fields, in legacy's order
    private final int[] words;

    LiveViewKernelCheckpointWords(WindowKernel kernel, boolean isDirtyTracked, int... words) {
        this.kernel = kernel;
        this.isDirtyTracked = isDirtyTracked;
        this.words = words;
    }

    @Override
    public int formatVersion() {
        return 1;
    }

    @Override
    public void freeze(LiveViewStatePageWriter sink, long state) {
        for (int word : words) {
            sink.putLong(Unsafe.getLong(state + ((long) word << 3)));
        }
    }

    @Override
    public boolean isDirtyTracked() {
        return isDirtyTracked;
    }

    @Override
    public void reset(long state) {
        for (int word : words) {
            Unsafe.putLong(state + ((long) word << 3), 0);
        }
    }

    @Override
    public long restore(LiveViewStatePageReader source, long offset, long state, GroupByAllocator heap) {
        kernel.initialize(state);
        for (int word : words) {
            Unsafe.putLong(state + ((long) word << 3), source.getLong(offset));
            offset += Long.BYTES;
        }
        return offset;
    }

    /**
     * Shared RANGE chunks store narrow signed values in a word and wide decimals in high-to-low limb order.
     */
    static void freezeRangeRow(LiveViewCheckpointRingStateSink sink, long ts, long value, int width) {
        switch (width) {
            case 0 -> sink.putRow(ts);
            case 1 -> sink.putRow(ts, Unsafe.getByte(value));
            case 2 -> sink.putRow(ts, Unsafe.getShort(value));
            case 4 -> sink.putRow(ts, Unsafe.getInt(value));
            case 8 -> sink.putRow(ts, Unsafe.getLong(value));
            case 16 -> sink.putRow(ts, Unsafe.getLong(value), Unsafe.getLong(value + 8));
            default ->
                    sink.putRow(ts, Unsafe.getLong(value), Unsafe.getLong(value + 8), Unsafe.getLong(value + 16), Unsafe.getLong(value + 24));
        }
    }

    /**
     * Writes the physical bytes of a fixed-width window value in its original type.
     */
    static void freezeValue(LiveViewStatePageWriter sink, long value, int width) {
        switch (width) {
            case Byte.BYTES -> sink.putByte(Unsafe.getByte(value));
            case Short.BYTES -> sink.putShort(Unsafe.getShort(value));
            case Integer.BYTES -> sink.putInt(Unsafe.getInt(value));
            default -> {
                for (int i = 0; i < width; i += Long.BYTES) {
                    sink.putLong(Unsafe.getLong(value + i));
                }
            }
        }
    }

    static void restoreValue(LiveViewStatePageReader source, long offset, long value, int width) {
        switch (width) {
            case Byte.BYTES -> Unsafe.putByte(value, source.getByte(offset));
            case Short.BYTES -> Unsafe.putShort(value, source.getShort(offset));
            case Integer.BYTES -> Unsafe.putInt(value, source.getInt(offset));
            default -> {
                for (int i = 0; i < width; i += Long.BYTES) {
                    Unsafe.putLong(value + i, source.getLong(offset + i));
                }
            }
        }
    }

    /**
     * Legacy stores small signed decimal values in a long slot and wide ones in high-to-low limb order.
     */
    static void freezeSignedValue(LiveViewStatePageWriter sink, long value, int width) {
        switch (width) {
            case Byte.BYTES -> sink.putLong(Unsafe.getByte(value));
            case Short.BYTES -> sink.putLong(Unsafe.getShort(value));
            case Integer.BYTES -> sink.putLong(Unsafe.getInt(value));
            default -> {
                for (int i = 0; i < width; i += Long.BYTES) {
                    sink.putLong(Unsafe.getLong(value + i));
                }
            }
        }
    }

    static long restoreSignedValue(LiveViewStatePageReader source, long offset, long value, int width) {
        switch (width) {
            case Byte.BYTES -> Unsafe.putByte(value, (byte) source.getLong(offset));
            case Short.BYTES -> Unsafe.putShort(value, (short) source.getLong(offset));
            case Integer.BYTES -> Unsafe.putInt(value, (int) source.getLong(offset));
            default -> {
                for (int i = 0; i < width; i += Long.BYTES) {
                    Unsafe.putLong(value + i, source.getLong(offset + i));
                }
            }
        }
        return offset + Math.max(Long.BYTES, width);
    }
}
