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

package io.questdb.griffin.batch;

import io.questdb.griffin.batch.kernel.NativeKeySet;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;

/**
 * The native descriptor of a key batch of the key-set kernel, see {@link NativeKeySet}: the keys of the rows of a batch,
 * or the payloads or probe values of the rows, which are fixed-width values described alike. It owns no memory but its
 * own, and describes one batch at a time.
 */
final class KeyBatchDescriptor implements QuietCloseable {
    private long address = Unsafe.calloc(NativeKeySet.KEY_BATCH_SIZE, MemoryTag.NATIVE_JOIN_MAP);

    @Override
    public void close() {
        if (address != 0) {
            Unsafe.free(address, NativeKeySet.KEY_BATCH_SIZE, MemoryTag.NATIVE_JOIN_MAP);
            address = 0;
        }
    }

    /**
     * The address of the key batch, which the kernel reads during a call only.
     */
    long getAddress() {
        return address;
    }

    /**
     * Describes in place the values of {@code column}, {@code width} bytes wide, of {@code count} rows, at least one, and
     * tells whether it did: a column that stores fixed-width values without errors allows it where it maps its rows
     * through an index, which the kernel reads too, or reads consecutive values forward.
     */
    boolean ofColumn(ColumnView column, int count, int width) {
        final long index = column.getIndexAddress();
        if (index == 0) {
            final long values = column.contiguousAddress(Numbers.msb(width));
            if (values == 0) {
                return false;
            }
            ofRows(values, 0, count, width);
            return true;
        }
        final long data = column.getDataAddress();
        if (column.getLayout() != ColumnView.LAYOUT_FIXED || data == 0 || column.hasRowErrors()) {
            return false;
        }
        describe(data, 0, index, count, width, (int) Math.min(column.getDataSize() / width, Integer.MAX_VALUE));
        return true;
    }

    /**
     * Describes the keys of {@code count} rows at {@code keys}, in the order of the rows: {@code width} bytes each, or, for
     * a width of 0, the bytes between the row's two ints at {@code offsets}.
     */
    void ofRows(long keys, long offsets, int count, int width) {
        describe(keys, offsets, 0, count, width, count);
    }

    private void describe(long keys, long offsets, long rows, int count, int width, int keyCount) {
        Unsafe.putLong(address + NativeKeySet.KEY_BATCH_KEYS_OFFSET, keys);
        Unsafe.putLong(address + NativeKeySet.KEY_BATCH_OFFSETS_OFFSET, offsets);
        Unsafe.putLong(address + NativeKeySet.KEY_BATCH_ROWS_OFFSET, rows);
        Unsafe.putInt(address + NativeKeySet.KEY_BATCH_COUNT_OFFSET, count);
        Unsafe.putInt(address + NativeKeySet.KEY_BATCH_WIDTH_OFFSET, width);
        Unsafe.putInt(address + NativeKeySet.KEY_BATCH_KEY_COUNT_OFFSET, keyCount);
    }
}
