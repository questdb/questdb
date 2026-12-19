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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.idx.AbstractBitmapIndexReader;
import io.questdb.cairo.idx.BitmapIndexUtils;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.std.LongList;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.datetime.millitime.MillisecondClock;

/**
 * The published memory of the bitmap index of the partition of the claimed morsel, see {@link IndexScan}, and the
 * cursors that read the claimed rows of its keys from it: rows relative to the first claimed row, the rows of the
 * column top first for the NULL key of a column added after the partition had rows.
 */
final class BitmapSnapshot {
    private final MillisecondClock clock;
    private final ObjList<KeyRows> cursors = new ObjList<>();
    private final MorselSource source;
    private final long spinLockTimeout;
    private long blockValueCountMod;
    private long columnTop;
    private long entryFirstBlock;
    private long entryLastBlock;
    private long indexRowLo;
    private long keyBase;
    private long keyLimit;
    private long valueBase;
    private long valueSize;

    BitmapSnapshot(MorselSource source) {
        this.source = source;
        this.clock = source.configuration.getMillisecondClock();
        this.spinLockTimeout = source.configuration.getSpinLockTimeout();
    }

    /**
     * The claimed rows of index key {@code key}, from the last when {@code isBackward}, through the cursor at
     * {@code slot}, which a later call for the slot reuses.
     */
    RowCursor cursor(int slot, int key, boolean isBackward) {
        KeyRows cursor = cursors.getQuiet(slot);
        if (cursor == null) {
            cursor = new KeyRows();
            cursors.extendAndSet(slot, cursor);
        }
        cursor.of(key, isBackward);
        return cursor;
    }

    /**
     * Reads the snapshot published at {@code slot} of {@code snapshots} for the partition whose first row is index row
     * {@code indexRowLo}.
     */
    void of(LongList snapshots, int slot, long indexRowLo) {
        keyBase = snapshots.getQuick(slot);
        keyLimit = snapshots.getQuick(slot + 1);
        valueBase = snapshots.getQuick(slot + 2);
        valueSize = snapshots.getQuick(slot + 3);
        blockValueCountMod = snapshots.getQuick(slot + 4);
        columnTop = snapshots.getQuick(slot + 5);
        this.indexRowLo = indexRowLo;
    }

    /**
     * The value count of the entry of index key {@code key}, with its first and last value blocks, read consistently
     * while the writer may update it.
     */
    private long readKeyEntry(int key) {
        final long entry = keyBase + BitmapIndexUtils.getKeyEntryOffset(key);
        long deadline = Long.MIN_VALUE;
        while (true) {
            final long valueCount = Unsafe.getLong(entry + BitmapIndexUtils.KEY_ENTRY_OFFSET_VALUE_COUNT);
            Unsafe.loadFence();
            if (Unsafe.getLong(entry + BitmapIndexUtils.KEY_ENTRY_OFFSET_COUNT_CHECK) == valueCount) {
                entryFirstBlock = Unsafe.getLong(entry + BitmapIndexUtils.KEY_ENTRY_OFFSET_FIRST_VALUE_BLOCK_OFFSET);
                entryLastBlock = Unsafe.getLong(entry + BitmapIndexUtils.KEY_ENTRY_OFFSET_LAST_VALUE_BLOCK_OFFSET);
                Unsafe.loadFence();
                if (Unsafe.getLong(entry + BitmapIndexUtils.KEY_ENTRY_OFFSET_VALUE_COUNT) == valueCount) {
                    return valueCount;
                }
            }
            if (deadline == Long.MIN_VALUE) {
                deadline = clock.getTicks() + spinLockTimeout;
            } else if (clock.getTicks() > deadline) {
                throw CairoException.critical(0).put(AbstractBitmapIndexReader.INDEX_CORRUPT);
            }
            Os.pause();
        }
    }

    private final class KeyRows implements RowCursor {
        private long address;
        private boolean backward;
        private long block;
        private long blockBytes;
        private long cellsLeft;
        private long hi;
        private long lo;
        private long next;
        private long nextNull;
        private long nullRows;
        private long remaining;

        @Override
        public boolean hasNext() {
            if (!backward && nullRows > 0) {
                next = nextNull++;
                nullRows--;
                return true;
            }
            while (cellsLeft == 0 && remaining > 0) {
                openBlock();
            }
            if (cellsLeft > 0) {
                next = Unsafe.getLong(address);
                address += backward ? -Long.BYTES : Long.BYTES;
                cellsLeft--;
                return true;
            }
            if (nullRows > 0) {
                next = nextNull--;
                nullRows--;
                return true;
            }
            return false;
        }

        @Override
        public long next() {
            return next - lo;
        }

        private long blockLink(long offset, boolean previous) {
            return Unsafe.getLong(valueBase + offset + blockBytes - (previous ? 2L : 1L) * Long.BYTES);
        }

        private boolean isMapped(long offset) {
            return offset >= 0 && offset <= valueSize - blockBytes;
        }

        private void of(int key, boolean backward) {
            this.backward = backward;
            lo = indexRowLo + source.claimedRowLo;
            hi = indexRowLo + source.claimedRowHi - 1;
            nullRows = key == 0 ? Math.max(0, Math.min(hi + 1, columnTop) - lo) : 0;
            nextNull = backward ? lo + nullRows - 1 : lo;
            cellsLeft = 0;
            remaining = key < keyLimit ? readKeyEntry(key) : 0;
            blockBytes = (blockValueCountMod + 1) * Long.BYTES + BitmapIndexUtils.VALUE_BLOCK_FILE_RESERVED;
            block = backward ? entryLastBlock : entryFirstBlock;
            if (remaining > 0 && backward && !isMapped(block)) {
                // The writer may have published blocks beyond this snapshot's mapping.
                block = entryFirstBlock;
                long visible = 0;
                while (isMapped(block)) {
                    visible += Math.min(remaining - visible, blockValueCountMod + 1);
                    if (visible == remaining) {
                        break;
                    }
                    final long successor = blockLink(block, false);
                    if (!isMapped(successor)) {
                        break;
                    }
                    block = successor;
                }
                remaining = visible;
            }
        }

        private void openBlock() {
            if (!isMapped(block)) {
                remaining = 0;
                return;
            }
            final long base = valueBase + block;
            final long count = backward ? ((remaining - 1) & blockValueCountMod) + 1 : Math.min(remaining, blockValueCountMod + 1);
            remaining -= count;
            if (remaining > 0) {
                block = blockLink(block, backward);
            }
            final long first = Unsafe.getLong(base);
            final long last = Unsafe.getLong(base + (count - 1) * Long.BYTES);
            if (last < lo || first > hi) {
                if (backward ? last < lo : first > hi) {
                    remaining = 0;
                }
                return;
            }
            final long start = first >= lo ? 0 : Vect.boundedBinarySearch64Bit(base, lo, 0, count - 1, Vect.BIN_SEARCH_SCAN_UP);
            final long end = last <= hi ? count - 1 : Vect.boundedBinarySearch64Bit(base, hi, start, count - 1, Vect.BIN_SEARCH_SCAN_DOWN);
            cellsLeft = end - start + 1;
            address = base + (backward ? end : start) * Long.BYTES;
        }
    }
}
