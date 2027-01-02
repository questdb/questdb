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

package io.questdb.griffin.batch.join;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.idx.AbstractBitmapIndexReader;
import io.questdb.cairo.idx.BitmapIndexUtils;
import io.questdb.std.LongList;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.millitime.MillisecondClock;

/**
 * Lock-free, zero-GC backward prober over a published per-partition bitmap index snapshot
 * (6 longs per partition in {@link FrameTable}), finding the newest matching row in
 * {@code [minValue, maxValue]} for an index key (where key {@code 0} represents NULL,
 * including implicit NULL rows below {@code columnTop}).
 */
final class BitmapBwdProber {
    private static final long DEADLINE_UNARMED = Long.MIN_VALUE;
    private final MillisecondClock clock;
    private final long spinLockTimeout;

    BitmapBwdProber(CairoConfiguration configuration) {
        this.clock = configuration.getMillisecondClock();
        this.spinLockTimeout = configuration.getSpinLockTimeout();
    }

    /**
     * Probes the bitmap snapshot at {@code slot} in {@code snapshots} for the largest row ID of
     * {@code key} within {@code [minValue, maxValue]}, returning {@code hitRowId - minValue}
     * (the local row within the frame) or {@code -1} when no match exists in the range.
     */
    int probeLast(LongList snapshots, int slot, int key, long minValue, long maxValue) {
        if (key < 0 || minValue > maxValue) {
            return -1;
        }
        final long entries = snapshots.getQuick(slot);
        final long keyCount = snapshots.getQuick(slot + 1);
        final long valueBase = snapshots.getQuick(slot + 2);
        final long valueSize = snapshots.getQuick(slot + 3);
        final long blockMask = snapshots.getQuick(slot + 4);
        final long columnTop = snapshots.getQuick(slot + 5);

        if (key < keyCount && entries != 0 && valueBase != 0 && blockMask >= 0) {
            final long cellsPerBlock = blockMask + 1L;
            final long prevBlockRelOffset = cellsPerBlock * Long.BYTES;
            final long nextBlockRelOffset = prevBlockRelOffset + Long.BYTES;
            final long blockCapacity = prevBlockRelOffset + BitmapIndexUtils.VALUE_BLOCK_FILE_RESERVED;
            if (valueSize >= blockCapacity) {
                final long entryAddr = entries + (long) key * BitmapIndexUtils.KEY_ENTRY_SIZE;
                long valueCount;
                long firstBlockOffset;
                long lastBlockOffset;
                long deadline = DEADLINE_UNARMED;
                while (true) {
                    valueCount = Unsafe.getLong(entryAddr + BitmapIndexUtils.KEY_ENTRY_OFFSET_VALUE_COUNT);
                    Unsafe.loadFence();
                    if (Unsafe.getLong(entryAddr + BitmapIndexUtils.KEY_ENTRY_OFFSET_COUNT_CHECK) == valueCount) {
                        firstBlockOffset = Unsafe.getLong(entryAddr + BitmapIndexUtils.KEY_ENTRY_OFFSET_FIRST_VALUE_BLOCK_OFFSET);
                        lastBlockOffset = Unsafe.getLong(entryAddr + BitmapIndexUtils.KEY_ENTRY_OFFSET_LAST_VALUE_BLOCK_OFFSET);
                        Unsafe.loadFence();
                        if (Unsafe.getLong(entryAddr + BitmapIndexUtils.KEY_ENTRY_OFFSET_VALUE_COUNT) == valueCount) {
                            break;
                        }
                    }
                    if (deadline == DEADLINE_UNARMED) {
                        deadline = clock.getTicks() + spinLockTimeout;
                    } else if (clock.getTicks() > deadline) {
                        throw CairoException.critical(0).put(AbstractBitmapIndexReader.INDEX_CORRUPT);
                    }
                    Os.pause();
                }

                if (valueCount > 0) {
                    long blockOffset = lastBlockOffset;
                    long count = valueCount;
                    if (blockOffset < 0 || blockOffset > valueSize - blockCapacity) {
                        // A concurrent writer appended beyond the mapped region; walk the mapped
                        // prefix from firstBlockOffset to find the last mapped block.
                        long mappedCount = 0;
                        long mappedBlock = -1;
                        long cur = firstBlockOffset;
                        while (mappedCount < valueCount && cur >= 0 && cur <= valueSize - blockCapacity) {
                            final long take = Math.min(valueCount - mappedCount, cellsPerBlock);
                            mappedCount += take;
                            mappedBlock = cur;
                            cur = Unsafe.getLong(valueBase + cur + nextBlockRelOffset);
                        }
                        count = mappedCount;
                        blockOffset = mappedBlock;
                    }

                    while (count > 0 && blockOffset >= 0 && blockOffset <= valueSize - blockCapacity) {
                        final long cellCount = ((count - 1L) & blockMask) + 1L;
                        final long blockAddr = valueBase + blockOffset;
                        final long loVal = Unsafe.getLong(blockAddr);
                        if (loVal > maxValue) {
                            count -= cellCount;
                            if (count > 0) {
                                blockOffset = Unsafe.getLong(blockAddr + prevBlockRelOffset);
                            }
                            continue;
                        }

                        final long hiVal = Unsafe.getLong(blockAddr + (cellCount - 1L) * Long.BYTES);
                        final long hit;
                        if (hiVal <= maxValue) {
                            hit = hiVal;
                        } else {
                            // Binary search [0, cellCount - 1] for largest index with val <= maxValue.
                            long lo = 0;
                            long hi = cellCount - 1L;
                            while (lo < hi) {
                                final long mid = (lo + hi + 1L) >>> 1;
                                if (Unsafe.getLong(blockAddr + mid * Long.BYTES) <= maxValue) {
                                    lo = mid;
                                } else {
                                    hi = mid - 1L;
                                }
                            }
                            hit = Unsafe.getLong(blockAddr + lo * Long.BYTES);
                        }

                        if (hit >= minValue) {
                            return (int) (hit - minValue);
                        }
                        break;
                    }
                }
            }
        }

        // Implicit NULL rows below columnTop belong to index key 0.
        if (key == 0 && columnTop > minValue) {
            final long implicitHi = maxValue == Long.MAX_VALUE ? Long.MAX_VALUE : maxValue + 1L;
            final long implicitMax = Math.min(columnTop, implicitHi) - 1L;
            if (implicitMax >= minValue) {
                return (int) (implicitMax - minValue);
            }
        }
        return -1;
    }
}
