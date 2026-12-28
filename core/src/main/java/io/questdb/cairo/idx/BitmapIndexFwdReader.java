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

package io.questdb.cairo.idx;

import io.questdb.NullIndexFrameCursor;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.EmptyRowCursor;
import io.questdb.cairo.IndexFrameCursor;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.DirectLongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;

/**
 * Cursors returned by this class are not thread-safe.
 */
public class BitmapIndexFwdReader extends AbstractBitmapIndexReader {
    private static final Log LOG = LogFactory.getLog(BitmapIndexFwdReader.class);
    private final AllMatchFrameCursor allMatchFrameCursor = new AllMatchFrameCursor();
    private final ObjList<Cursor> freeCursors = new ObjList<>();
    private final ObjList<NullCursor> freeNullCursors = new ObjList<>();
    // The positions of the values locateValues() found last, and the value blocks that hold the first and the last.
    private long rangeHi;
    private long rangeHiBlock;
    private long rangeLo;
    private long rangeLoBlock;

    public BitmapIndexFwdReader(
            CairoConfiguration configuration,
            Path path,
            CharSequence name,
            long columnNameTxn,
            long partitionTxn,
            long columnTop
    ) {
        of(configuration, path, name, columnNameTxn, partitionTxn, columnTop, null, null, 0);
    }

    @Override
    public void close() {
        super.close();
        Misc.clear(freeCursors);
        Misc.clear(freeNullCursors);
    }

    /**
     * The number of rows {@code key} matches within {@code [minValue, maxValue]}, or any number above
     * {@code maxCount} once the count passes it.
     * <p>
     * Unlike {@link #countMatchesInRange(int, long, long, int)}, this never walks a posting list from one end to the
     * far bound of the range. It reaches the nearer bound from its end of the list, then walks the range itself by
     * whole value blocks, and stops at the far bound or after {@code maxCount} rows. Each of the two walks races a walk
     * from the other end of the list, one block at a time, so it reads at most twice the blocks of the shorter way to
     * each bound, and none of the blocks between the range and the far end of the list when the range is nearer.
     * <p>
     * Single-owner discipline applies, as for {@link #countMatchesInRange(int, long, long, int)}.
     */
    public long countRows(int key, long minValue, long maxValue, long maxCount) {
        if (key < 0 || minValue > maxValue) {
            return 0;
        }
        final long nullRowCount = getNullRowCount(key, minValue, maxValue);
        if (nullRowCount > maxCount) {
            return nullRowCount;
        }
        final long valueCount = readKeyEntry(key);
        return valueCount > 0 ? nullRowCount + locateValues(valueCount, minValue, maxValue, maxCount - nullRowCount, 0) : nullRowCount;
    }

    /**
     * The row a cursor in {@code direction} returns for {@code key} over {@code [minValue, maxValue]} after it
     * skips {@code rowIndex} rows. The key must have more than {@code rowIndex} rows there.
     * <p>
     * It locates the values of the range as {@link #countRows(int, long, long, long)} does, stopping once it passes
     * the requested row from the requested direction, then hops to the value block from the nearer located end.
     *
     * @param direction {@link IndexReader#DIR_FORWARD} or {@link IndexReader#DIR_BACKWARD}
     */
    public long getRow(int key, long minValue, long maxValue, int direction, long rowIndex) {
        final long nullRowCount = getNullRowCount(key, minValue, maxValue);
        // a forward cursor returns the NULL rows below the column top first, a backward one returns them last
        if (direction == IndexReader.DIR_FORWARD && rowIndex < nullRowCount) {
            return minValue + rowIndex;
        }
        final long valueRowIndex = direction == IndexReader.DIR_FORWARD ? rowIndex - nullRowCount : rowIndex;
        final long valueCount = readKeyEntry(key);
        final long valueRowCount = valueCount > 0 ? locateValues(valueCount, minValue, maxValue, valueRowIndex, direction) : 0;
        if (valueRowIndex < valueRowCount) {
            return getRangeValue(direction == IndexReader.DIR_FORWARD ? rangeLo + valueRowIndex : rangeHi - 1 - valueRowIndex);
        }
        return minValue + nullRowCount - 1 - (valueRowIndex - valueRowCount);
    }

    @Override
    public RowCursor getCursor(int key, long minValue, long maxValue) {
        stampOperatingThread();
        if (key >= keyCount) {
            updateKeyCount();
        }

        if (key == 0 && columnTop > 0 && minValue < columnTop) {
            NullCursor nc;
            if (freeNullCursors.size() > 0) {
                nc = freeNullCursors.popLast();
                nc.isPooled = false;
            } else {
                nc = new NullCursor();
            }
            nc.nullPos = minValue;
            final long hi = maxValue == Long.MAX_VALUE ? Long.MAX_VALUE : maxValue + 1;
            nc.nullCount = Math.min(columnTop, hi);
            nc.of(key, minValue, maxValue, keyCount);
            return nc;
        }

        if (key < keyCount) {
            Cursor c;
            if (freeCursors.size() > 0) {
                c = freeCursors.popLast();
                c.isPooled = false;
            } else {
                c = new Cursor();
            }
            c.of(key, minValue, maxValue, keyCount);
            return c;
        }

        return EmptyRowCursor.INSTANCE;
    }

    @Override
    public IndexFrameCursor getFrameCursor(int key, long minRowId, long maxRowId) {
        return getFrameCursor(key, minRowId, maxRowId, null, null);
    }

    @Override
    public IndexFrameCursor getFrameCursor(
            int key,
            long minRowId,
            long maxRowId,
            SourceRowResolver sourceRows,
            DirectLongList frameRows
    ) {
        stampOperatingThread();
        if (key >= keyCount) {
            updateKeyCount();
        }

        if (key == 0 && columnTop > 0 && minRowId < columnTop && minRowId <= maxRowId) {
            if (maxRowId < columnTop) {
                return allMatchFrameCursor.reset();
            }
            if (frameRows != null) {
                NullCursor nc;
                if (freeNullCursors.size() > 0) {
                    nc = freeNullCursors.popLast();
                    nc.isPooled = false;
                } else {
                    nc = new NullCursor();
                }
                nc.nullPos = minRowId;
                nc.nullCount = columnTop;
                nc.frameRows = frameRows;
                nc.of(key, minRowId, maxRowId, keyCount);
                return nc;
            }
        }

        if (key < keyCount) {
            Cursor c;
            if (freeCursors.size() > 0) {
                c = freeCursors.popLast();
                c.isPooled = false;
            } else {
                c = new Cursor();
            }
            c.of(key, minRowId, maxRowId, keyCount);
            return c;
        }

        return NullIndexFrameCursor.INSTANCE;
    }

    private long blockIndex(long position) {
        return position / (blockValueCountMod + 1);
    }

    // The value at the position, which lies in the range locateValues() found, reached from the nearer end of the range.
    private long getRangeValue(long position) {
        final long blockIndex = blockIndex(position);
        final long loBlockHops = blockIndex - blockIndex(rangeLo);
        final long hiBlockHops = blockIndex(rangeHi - 1) - blockIndex;
        return getValue(loBlockHops <= hiBlockHops ? hopForward(rangeLoBlock, loBlockHops) : hopBackward(rangeHiBlock, hiBlockHops), position);
    }

    private long getValue(long block, long position) {
        return valueMem.getLong(block + (position & blockValueCountMod) * Long.BYTES);
    }

    private long hopBackward(long block, long blockHops) {
        for (long i = 0; i < blockHops; i++) {
            block = valueMem.getLong(block + blockCapacity - BitmapIndexUtils.VALUE_BLOCK_FILE_RESERVED);
        }
        countBlockHops(blockHops);
        return block;
    }

    private long hopForward(long block, long blockHops) {
        for (long i = 0; i < blockHops; i++) {
            block = valueMem.getLong(block + blockCapacity - BitmapIndexUtils.VALUE_BLOCK_FILE_RESERVED + 8);
        }
        countBlockHops(blockHops);
        return block;
    }

    // Locates the values of the key entry readKeyEntry() read last that lie in [minValue, maxValue] and returns their
    // number, or any number above maxCount once the count passes it from direction (0 allows either end). The located
    // values sit at positions rangeLo, inclusive, to rangeHi, exclusive. The blocks rangeLoBlock and rangeHiBlock hold
    // rangeLo and rangeHi - 1. A walk up from the first value block and a walk down from the last one race, a block at
    // a time, to the bound nearer their end. A walk inside the range from that bound then races the walk from the other
    // end to the other bound, retaining only a prefix or suffix when it stops after maxCount values.
    private long locateValues(long valueCount, long minValue, long maxValue, long maxCount, int direction) {
        final long blockStartMask = ~(long) blockValueCountMod;
        long headBlock = entryFirstValueBlockOffset;
        long headPosition = 0;
        long tailBlock = entryLastValueBlockOffset;
        long tailPosition = valueCount;
        boolean isLoFound;
        while (true) {
            final long headEnd = Math.min(valueCount, headPosition + blockValueCountMod + 1);
            if (getValue(headBlock, headEnd - 1) >= minValue) {
                rangeLo = getValue(headBlock, headPosition) >= minValue ? headPosition
                        : headPosition + BitmapIndexUtils.searchValueBlock(valueMem, headBlock, headEnd - headPosition, minValue - 1);
                rangeLoBlock = headBlock;
                isLoFound = true;
                break;
            }
            if (headEnd == valueCount) {
                return 0;
            }
            final long tailStart = tailPosition - 1 & blockStartMask;
            if (getValue(tailBlock, tailStart) <= maxValue) {
                rangeHi = getValue(tailBlock, tailPosition - 1) <= maxValue ? tailPosition
                        : tailStart + BitmapIndexUtils.searchValueBlock(valueMem, tailBlock, tailPosition - tailStart, maxValue);
                rangeHiBlock = tailBlock;
                isLoFound = false;
                break;
            }
            if (tailStart == 0) {
                return 0;
            }
            headBlock = hopForward(headBlock, 1);
            headPosition = headEnd;
            tailBlock = hopBackward(tailBlock, 1);
            tailPosition = tailStart;
        }
        long count = 0;
        if (isLoFound) {
            long block = rangeLoBlock;
            long position = rangeLo;
            long lowerBlock = block;
            while (true) {
                final long tailStart = tailPosition - 1 & blockStartMask;
                if (getValue(tailBlock, tailStart) <= maxValue) {
                    rangeHi = getValue(tailBlock, tailPosition - 1) <= maxValue ? tailPosition
                            : tailStart + BitmapIndexUtils.searchValueBlock(valueMem, tailBlock, tailPosition - tailStart, maxValue);
                    rangeHiBlock = tailBlock;
                    break;
                }
                final long end = Math.min(valueCount, (position | blockValueCountMod) + 1);
                if (getValue(block, end - 1) > maxValue) {
                    if (getValue(block, position) > maxValue) {
                        rangeHi = position;
                        rangeHiBlock = lowerBlock;
                    } else {
                        final long cell = position & blockValueCountMod;
                        rangeHi = position + BitmapIndexUtils.searchValueBlock(valueMem, block + cell * Long.BYTES, end - position, maxValue);
                        rangeHiBlock = block;
                    }
                    break;
                }
                count += end - position;
                if (end == valueCount) {
                    rangeHi = valueCount;
                    rangeHiBlock = block;
                    break;
                }
                if (count > maxCount && direction != IndexReader.DIR_BACKWARD) {
                    rangeHi = end;
                    rangeHiBlock = block;
                    return count;
                }
                lowerBlock = block;
                position = end;
                block = hopForward(block, 1);
                tailBlock = hopBackward(tailBlock, 1);
                tailPosition = tailStart;
            }
        } else {
            long block = rangeHiBlock;
            long position = rangeHi - 1;
            long upperBlock = block;
            while (true) {
                final long headEnd = Math.min(valueCount, headPosition + blockValueCountMod + 1);
                if (getValue(headBlock, headEnd - 1) >= minValue) {
                    rangeLo = getValue(headBlock, headPosition) >= minValue ? headPosition
                            : headPosition + BitmapIndexUtils.searchValueBlock(valueMem, headBlock, headEnd - headPosition, minValue - 1);
                    rangeLoBlock = headBlock;
                    break;
                }
                final long start = position & blockStartMask;
                if (getValue(block, start) < minValue) {
                    if (getValue(block, position) < minValue) {
                        rangeLo = position + 1;
                        rangeLoBlock = upperBlock;
                    } else {
                        rangeLo = start + BitmapIndexUtils.searchValueBlock(valueMem, block, position - start + 1, minValue - 1);
                        rangeLoBlock = block;
                    }
                    break;
                }
                count += position - start + 1;
                if (start == 0) {
                    rangeLo = 0;
                    rangeLoBlock = block;
                    break;
                }
                if (count > maxCount && direction != IndexReader.DIR_FORWARD) {
                    rangeLo = start;
                    rangeLoBlock = block;
                    return count;
                }
                upperBlock = block;
                position = start - 1;
                block = hopBackward(block, 1);
                headBlock = hopForward(headBlock, 1);
                headPosition = headEnd;
            }
        }
        return Math.max(0, rangeHi - rangeLo);
    }

    private static final class AllMatchFrameCursor implements IndexFrameCursor {
        private boolean ready;

        @Override
        public IndexFrame nextIndexFrame() {
            if (ready) {
                ready = false;
                return IndexFrame.ALL_MATCH;
            }
            return IndexFrame.NULL_INSTANCE;
        }

        private AllMatchFrameCursor reset() {
            ready = true;
            return this;
        }
    }

    private class Cursor implements RowCursor, IndexFrameCursor {
        protected final IndexFrame indexFrame = new IndexFrame();
        protected long next;
        protected long position;
        protected long valueCount;
        boolean isPooled;
        private long maxValue;
        private long minValue;
        private long valueBlockOffset;
        private final BitmapIndexUtils.ValueBlockSeeker SEEKER = this::seekValue;

        @Override
        public void close() {
            // Re-pool only on the reader's operating thread; an off-thread close
            // skips pooling (cursor GC'd, no native memory to strand). See
            // AbstractBitmapIndexReader.isOperatingThread().
            if (!isPooled && isOperatingThread() && freeCursors.size() < MAX_CACHED_FREE_CURSORS) {
                isPooled = true;
                freeCursors.add(this);
            }
        }

        @Override
        public boolean hasNext() {
            if (position < valueCount) {
                long cellIndex = getValueCellIndex(position++);
                long result = valueMem.getLong(valueBlockOffset + cellIndex * 8);

                if (result > maxValue) {
                    valueCount = 0;
                    return false;
                }

                if (cellIndex == blockValueCountMod && position < valueCount) {
                    // we are at edge of block right now, next value will be in next block
                    jumpToNextValueBlock();
                }

                this.next = result;
                return true;
            }
            return false;
        }

        @Override
        public long next() {
            return next - minValue;
        }

        @Override
        public IndexFrame nextIndexFrame() {
            if (position < valueCount) {
                long cellIndex = getValueCellIndex(position);
                long address = valueMem.addressOf(valueBlockOffset + cellIndex * Long.BYTES);

                long pageSize = Math.min(valueCount - position, blockValueCountMod - cellIndex + 1);
                position += pageSize;
                if (position < valueCount) {
                    // we are at edge of block right now, next value will be in next block
                    jumpToNextValueBlock();
                }

                return indexFrame.of(address, pageSize);
            }

            return IndexFrame.NULL_INSTANCE;
        }

        private long getNextBlock(long currentValueBlockOffset) {
            return valueMem.getLong(currentValueBlockOffset + blockCapacity - BitmapIndexUtils.VALUE_BLOCK_FILE_RESERVED + 8);
        }

        private long getValueCellIndex(long absoluteValueIndex) {
            return absoluteValueIndex & blockValueCountMod;
        }

        private void jumpToNextValueBlock() {
            // We don't need to extend valueMem because all calls to this method are protected
            // with a position < valueCount check.
            valueBlockOffset = getNextBlock(valueBlockOffset);
        }

        private void seekValue(long count, long offset) {
            this.position = count;
            this.valueBlockOffset = offset;
        }

        void of(int key, long minValue, long maxValue, long keyCount) {
            if (keyCount == 0) {
                valueCount = 0;
            } else {
                assert key > -1 : "key must be positive integer: " + key;
                long offset = BitmapIndexUtils.getKeyEntryOffset(key);
                keyMem.extend(offset + BitmapIndexUtils.KEY_ENTRY_SIZE);
                // Read value count and last block offset atomically. In that we must orderly read value count first and
                // value count check last. If they match - everything we read between those holds true. We must retry
                // should these values do not match.
                long valueCount;
                long valueBlockOffset;
                long lastValueBlockOffset;
                long deadline = DEADLINE_UNARMED;
                while (true) {
                    valueCount = keyMem.getLong(offset + BitmapIndexUtils.KEY_ENTRY_OFFSET_VALUE_COUNT);

                    Unsafe.loadFence();
                    if (keyMem.getLong(offset + BitmapIndexUtils.KEY_ENTRY_OFFSET_COUNT_CHECK) == valueCount) {
                        valueBlockOffset = keyMem.getLong(offset + BitmapIndexUtils.KEY_ENTRY_OFFSET_FIRST_VALUE_BLOCK_OFFSET);
                        lastValueBlockOffset = keyMem.getLong(offset + BitmapIndexUtils.KEY_ENTRY_OFFSET_LAST_VALUE_BLOCK_OFFSET);

                        Unsafe.loadFence();
                        if (keyMem.getLong(offset + BitmapIndexUtils.KEY_ENTRY_OFFSET_VALUE_COUNT) == valueCount) {
                            break;
                        }
                    }

                    if (deadline == DEADLINE_UNARMED) {
                        deadline = clock.getTicks() + spinLockTimeoutMs;
                    } else if (clock.getTicks() > deadline) {
                        LOG.error().$(INDEX_CORRUPT).$(" [timeout=").$(spinLockTimeoutMs).$("ms, key=").$(key).$(", offset=").$(offset).$(']').$();
                        throw CairoException.critical(0).put(INDEX_CORRUPT);
                    }
                }

                valueMem.extend(lastValueBlockOffset + blockCapacity);
                this.valueCount = valueCount;
                if (valueCount > 0) {
                    BitmapIndexUtils.seekValueBlockLTR(valueCount, valueBlockOffset, valueMem, minValue, blockValueCountMod, SEEKER);
                } else {
                    seekValue(valueCount, valueBlockOffset);
                }

                this.minValue = minValue;
                this.maxValue = maxValue;
            }
        }
    }

    private class NullCursor extends Cursor {
        private DirectLongList frameRows;
        private long nullCount;
        private long nullPos;

        @Override
        public void close() {
            frameRows = null;
            // See Cursor.close(): re-pool only on the reader's operating thread.
            if (!isPooled && isOperatingThread() && freeNullCursors.size() < MAX_CACHED_FREE_CURSORS) {
                isPooled = true;
                freeNullCursors.add(this);
            }
        }

        @Override
        public boolean hasNext() {
            if (nullPos < nullCount) {
                next = nullPos++;
                return true;
            }
            return super.hasNext();
        }

        @Override
        public IndexFrame nextIndexFrame() {
            if (nullPos < nullCount) {
                final DirectLongList rows = frameRows;
                frameRows = null;
                rows.reopen();
                rows.clear();
                while (nullPos < nullCount) {
                    rows.add(nullPos++);
                }
                return indexFrame.of(rows.getAddress(), rows.size());
            }
            return super.nextIndexFrame();
        }
    }
}