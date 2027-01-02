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

package io.questdb.griffin.batch.scan;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.idx.AbstractBitmapIndexReader;
import io.questdb.cairo.idx.BitmapIndexUtils;
import io.questdb.griffin.batch.kernel.NativeLatestOn;
import io.questdb.std.DirectIntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Os;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.millitime.MillisecondClock;
import org.jetbrains.annotations.Nullable;

/**
 * The published memory of the bitmap index of the partition of the claimed morsel, see {@link IndexScan}, as the kernels
 * read it, see {@code qdbr/src/kernel/bitmap_index.rs}. A partition without an index, whose rows are all NULL, has one
 * without keys, below whose column top all its rows lie.
 */
final class BitmapSnapshot implements QuietCloseable {
    /**
     * The longs of a snapshot: the address of the entries of the keys, and the number of keys, the address of the blocks of
     * rows, and their size, the rows of a block less one, and the column top.
     */
    static final int SIZE = 6;
    private final MillisecondClock clock;
    private final long spinLockTimeout;
    private long blockValueCountMod;
    private long columnTop;
    private long entries;
    private long indexRowLo;
    private long keyCount;
    // the description of a read of the latest rows, 0 before the first one
    private long latestDesc;
    private long valueBase;
    private long valueSize;

    BitmapSnapshot(CairoConfiguration configuration) {
        this.clock = configuration.getMillisecondClock();
        this.spinLockTimeout = configuration.getSpinLockTimeout();
    }

    @Override
    public void close() {
        latestDesc = Unsafe.free(latestDesc, NativeLatestOn.INDEX_SIZE, MemoryTag.NATIVE_DEFAULT);
    }

    /**
     * The rows that the index published at {@code slot} of {@code snapshots} has of keys {@code [keyLo, keyHi)} of
     * {@code keys}, or more while the writer adds some.
     */
    static long countRows(LongList snapshots, int slot, DirectIntList keys, int keyLo, int keyHi) {
        final long entries = snapshots.getQuick(slot);
        final long keyCount = snapshots.getQuick(slot + 1);
        long rows = 0;
        for (int i = keyLo; i < keyHi; i++) {
            final int key = keys.get(i);
            if (key == 0) {
                rows += snapshots.getQuick(slot + 5);
            }
            if (key < keyCount) {
                rows += Unsafe.getLong(entries + (long) key * BitmapIndexUtils.KEY_ENTRY_SIZE + BitmapIndexUtils.KEY_ENTRY_OFFSET_VALUE_COUNT);
            }
        }
        return rows < 0 ? Long.MAX_VALUE : rows;
    }

    /**
     * Whether a snapshot is published at {@code slot} of {@code snapshots}.
     */
    static boolean isPublished(LongList snapshots, int slot) {
        return slot < snapshots.size() && (snapshots.getQuick(slot) != 0 || snapshots.getQuick(slot + 5) != 0);
    }

    /**
     * Publishes the memory of {@code index} at {@code slot} of {@code snapshots}, or a partition without an index if it is
     * null.
     */
    static void publish(@Nullable AbstractBitmapIndexReader index, LongList snapshots, int slot) {
        while (snapshots.size() < slot + SIZE) {
            snapshots.add(0);
        }
        if (index == null) {
            snapshots.setQuick(slot + 5, Long.MAX_VALUE);
            return;
        }
        final long columnTop = index.getColumnTop();
        final long keyCount = index.getKeyCount() - (columnTop > 0 ? 1 : 0);
        snapshots.setQuick(slot, index.getKeyBaseAddress() + BitmapIndexUtils.getKeyEntryOffset(0));
        snapshots.setQuick(slot + 1, Math.min(keyCount, (index.getKeyMemorySize() - BitmapIndexUtils.KEY_FILE_RESERVED) / BitmapIndexUtils.KEY_ENTRY_SIZE));
        snapshots.setQuick(slot + 2, index.getValueBaseAddress());
        snapshots.setQuick(slot + 3, index.getValueMemorySize());
        snapshots.setQuick(slot + 4, index.getValueBlockCapacity());
        snapshots.setQuick(slot + 5, columnTop);
    }

    /**
     * Pauses while the writer updates the entry of a key, until {@code deadline}, which the first pause sets, as it is
     * {@link Long#MIN_VALUE}.
     */
    long awaitWriter(long deadline) {
        if (deadline == Long.MIN_VALUE) {
            deadline = clock.getTicks() + spinLockTimeout;
        } else if (clock.getTicks() > deadline) {
            throw CairoException.critical(0).put(AbstractBitmapIndexReader.INDEX_CORRUPT);
        }
        Os.pause();
        return deadline;
    }

    /**
     * Writes the snapshot at {@code address}, and the index row that is row 0 of the frame behind it.
     */
    void describe(long address) {
        Unsafe.putLong(address, entries);
        Unsafe.putLong(address + 8, keyCount);
        Unsafe.putLong(address + 16, valueBase);
        Unsafe.putLong(address + 24, valueSize);
        Unsafe.putLong(address + 32, blockValueCountMod);
        Unsafe.putLong(address + 40, columnTop);
        Unsafe.putLong(address + 48, indexRowLo);
    }

    /**
     * Reads the snapshot published at {@code slot} of {@code snapshots} for a frame whose row 0 is index row
     * {@code indexRowLo}.
     */
    void of(LongList snapshots, int slot, long indexRowLo) {
        entries = snapshots.getQuick(slot);
        keyCount = snapshots.getQuick(slot + 1);
        valueBase = snapshots.getQuick(slot + 2);
        valueSize = snapshots.getQuick(slot + 3);
        blockValueCountMod = snapshots.getQuick(slot + 4);
        columnTop = snapshots.getQuick(slot + 5);
        this.indexRowLo = indexRowLo;
    }

    /**
     * Adds to {@code rows} the newest row below row {@code rowHi} of the claimed frame, that of {@code serial}, of each of
     * {@code keyCount} keys that no newer frame has a row of, and returns how many of these keys had none in any frame.
     * {@code keys} and {@code found}: see {@link NativeLatestOn#INDEX_KEYS_OFFSET} and
     * {@link NativeLatestOn#INDEX_FOUND_OFFSET}.
     */
    int readLatest(long keys, long found, int keyCount, int serial, int rowHi, DirectIntList rows) {
        if (latestDesc == 0) {
            latestDesc = Unsafe.malloc(NativeLatestOn.INDEX_SIZE, MemoryTag.NATIVE_DEFAULT);
        }
        final long desc = latestDesc;
        describe(desc);
        Unsafe.putLong(desc + NativeLatestOn.INDEX_END_ROW_OFFSET, indexRowLo + rowHi);
        Unsafe.putLong(desc + NativeLatestOn.INDEX_FRAME_OFFSET, serial);
        rows.ensureCapacity(keyCount);
        int newKeys = 0;
        long deadline = Long.MIN_VALUE;
        while (true) {
            Unsafe.putLong(desc + NativeLatestOn.INDEX_KEYS_OFFSET, keys);
            Unsafe.putLong(desc + NativeLatestOn.INDEX_FOUND_OFFSET, found);
            Unsafe.putLong(desc + NativeLatestOn.INDEX_KEY_COUNT_OFFSET, keyCount);
            Unsafe.putLong(desc + NativeLatestOn.INDEX_ROWS_OFFSET, rows.getAddress() + rows.size() * Integer.BYTES);
            NativeLatestOn.readIndex(desc);
            rows.setPos(rows.size() + Unsafe.getLong(desc + NativeLatestOn.INDEX_READ_ROWS_OFFSET));
            newKeys += (int) Unsafe.getLong(desc + NativeLatestOn.INDEX_NEW_KEYS_OFFSET);
            final int readKeys = (int) Unsafe.getLong(desc + NativeLatestOn.INDEX_READ_KEYS_OFFSET);
            if (readKeys == keyCount) {
                return newKeys;
            }
            keyCount -= readKeys;
            keys += (long) readKeys * Integer.BYTES;
            found += (long) readKeys * Integer.BYTES;
            deadline = awaitWriter(readKeys > 0 ? Long.MIN_VALUE : deadline);
        }
    }
}
