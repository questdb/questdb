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

import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.griffin.batch.kernel.NativeSweepJoins;
import io.questdb.griffin.engine.table.ConcurrentTimeFrameState;
import io.questdb.std.DirectLongList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.nanotime.Nanos;

/**
 * Two timestamp-ordered sides (each either a {@link FrameTable} or a materialized {@code SpliceStore}) cut into disjoint
 * ranges of time {@code (before(k - 1), before(k)]}, so drivers can join one range each in parallel. A border is the time
 * of every so many rows of either side (aligned to row-group boundaries on Parquet frames), with mixed
 * {@code TIMESTAMP}/{@code TIMESTAMP_NS} borders snapped to whole microseconds so equal timestamps always land in the
 * same range. For native tables, borders are discovered lazily so early-terminating queries open no trailing partitions.
 */
final class TimeRanges implements QuietCloseable {
    private static final long MAX_NANO_MICROS = Long.MAX_VALUE / Nanos.MICRO_NANOS;
    private static final long MIN_NANO_MICROS = Long.MIN_VALUE / Nanos.MICRO_NANOS;
    // the first time of each range but the first one, as far as it is found; in microseconds when precisions differ
    private final LongList borders = new LongList();
    private final boolean isBorderNano;
    private final boolean isMixed;
    private final RangeSide left;
    private final RangeSide right;
    private int count;

    TimeRanges(RangeSide left, RangeSide right) {
        this.left = left;
        this.right = right;
        this.isMixed = left.isNano() != right.isNano();
        this.isBorderNano = !isMixed && left.isNano();
    }

    /**
     * Exact cross-precision timestamp comparison without clamping or overflow, ordering {@code LONG_NULL} before
     * every non-null timestamp.
     */
    static int compareTimestamps(long timeA, boolean isNanoA, long timeB, boolean isNanoB) {
        if (isNanoA == isNanoB) {
            return Long.compare(timeA, timeB);
        }
        if (timeA == Numbers.LONG_NULL || timeB == Numbers.LONG_NULL) {
            return Long.compare(timeA, timeB);
        }
        final long microA = isNanoA ? Math.floorDiv(timeA, Nanos.MICRO_NANOS) : timeA;
        final long subA = isNanoA ? Math.floorMod(timeA, Nanos.MICRO_NANOS) : 0L;
        final long microB = isNanoB ? Math.floorDiv(timeB, Nanos.MICRO_NANOS) : timeB;
        final long subB = isNanoB ? Math.floorMod(timeB, Nanos.MICRO_NANOS) : 0L;
        final int cmp = Long.compare(microA, microB);
        return cmp != 0 ? cmp : Long.compare(subA, subB);
    }

    @Override
    public void close() {
        Misc.free(left);
        Misc.free(right);
    }

    /**
     * Finds the borders of the first {@code count} ranges. It may wait for a partition, and the call then comes again.
     */
    void find(int count) {
        // no border follows the last range
        final int end = Math.min(count, this.count - 1);
        advanceBorders(end);
        while (borders.size() < end) {
            borders.add(borders.size() > 0 ? borders.getLast() : Long.MIN_VALUE + 1);
        }
    }

    int getCount() {
        return count;
    }

    /**
     * The last time before range {@code range}, in the unit of the side.
     */
    long getFrom(boolean isRight, int range) {
        return range > 0 ? before(isRight, range - 1) : Long.MIN_VALUE;
    }

    /**
     * The last time of range {@code range}, in the unit of the side.
     */
    long getTo(boolean isRight, int range) {
        return range < count - 1 ? before(isRight, range) : Long.MAX_VALUE;
    }

    /**
     * Cuts both open sides into ranges of {@code rows} rows of either.
     */
    void of(long rows) {
        borders.clear();
        count = 1 + left.of(rows) + right.of(rows);
        if (count > 1 && left.isInMemory() && right.isInMemory()) {
            // Bounds are already in memory without opening native partitions, so deduplicate and snap borders
            // up front to avoid empty trailing ranges when timestamps tie across boundaries.
            advanceBorders(count - 1);
            count = borders.size() + 1;
        }
    }

    private void advanceBorders(int end) {
        while (borders.size() < end && (left.remaining() > 0 || right.remaining() > 0)) {
            final RangeSide side = isBefore(left, right) ? left : right;
            final RangeSide other = side == left ? right : left;
            final long time = toBorder(side.getTime(), side.isNano());
            // the borders never fall, also where a side tells a time before that of its row
            final long border = borders.size() > 0 ? Math.max(borders.getLast(), time) : time;
            if (borders.size() > 0 && border <= borders.getLast()) {
                side.pass();
                continue;
            }
            if (side.isParquetBorder()
                    && borders.size() > 0
                    && side.hasPrevMaxTime()
                    && compareTimestamps(borders.getLast(), isBorderNano, side.prevMaxTime(), side.isNano()) > 0) {
                side.pass();
                continue;
            }
            if (!side.isParquetBorder()
                    && side.skipped() == 0
                    && other.remaining() > 0
                    && other.isParquetBorder()
                    && (!other.hasPrevMaxTime() || compareTimestamps(time, isBorderNano, other.prevMaxTime(), other.isNano()) <= 0)
                    && side.nextBorderAtLeast(other.getTime(), other.isNano())) {
                side.incrementSkipped();
                side.pass();
                continue;
            }
            borders.add(border);
            left.resetSkipped();
            right.resetSkipped();
            side.pass();
        }
    }

    private long before(boolean isRight, int border) {
        final long b = borders.getQuick(border);
        if (!isMixed || !(isRight ? right.isNano() : left.isNano())) {
            return b - 1;
        }
        if (b > MAX_NANO_MICROS) {
            return Long.MAX_VALUE;
        }
        if (b < MIN_NANO_MICROS) {
            return Long.MIN_VALUE;
        }
        return b * Nanos.MICRO_NANOS - 1;
    }

    private static boolean isBefore(RangeSide a, RangeSide b) {
        return a.remaining() > 0 && (b.remaining() == 0 || compareTimestamps(a.getTime(), a.isNano(), b.getTime(), b.isNano()) <= 0);
    }

    /**
     * Converts a candidate timestamp into the border unit: preserves native units when both sides match, and snaps
     * {@code TIMESTAMP_NS} candidates upward to whole microseconds when precisions differ so equal timestamps land in
     * the same range without clamping microsecond values outside the nanosecond span.
     */
    private long toBorder(long sideTime, boolean isSideNano) {
        final long nonNull = Math.max(Long.MIN_VALUE + 1, sideTime);
        if (!isMixed || !isSideNano) {
            return nonNull;
        }
        final long micros = Math.floorDiv(nonNull, Nanos.MICRO_NANOS);
        final long rem = Math.floorMod(nonNull, Nanos.MICRO_NANOS);
        return rem == 0 ? micros : micros + 1;
    }

    /**
     * One timestamp-ordered input supplying candidate range borders to {@link TimeRanges}.
     */
    interface RangeSide extends QuietCloseable {
        @Override
        default void close() {
        }

        long getTime();

        boolean hasPrevMaxTime();

        void incrementSkipped();

        boolean isInMemory();

        boolean isNano();

        boolean isParquetBorder();

        boolean nextBorderAtLeast(long targetTime, boolean isTargetNano);

        int of(long rows);

        void pass();

        long prevMaxTime();

        int remaining();

        void resetSkipped();

        int skipped();
    }

    /**
     * Borders sampled directly from a {@link FrameTable} with Parquet row-group alignment and lazy partition opening.
     */
    static final class FrameTableSide implements RangeSide {
        private final FrameTable table;
        private int frame;
        private boolean hasPrevMaxTime;
        private boolean hasTime;
        private boolean isParquetBorder;
        private int left;
        private long prevMaxTime;
        private long row;
        private long rows;
        private int skipped;
        private long time;

        FrameTableSide(FrameTable table) {
            this.table = table;
        }

        @Override
        public long getTime() {
            if (!hasTime) {
                time = table.timeNear(frame, row);
                hasTime = true;
            }
            return time;
        }

        @Override
        public boolean hasPrevMaxTime() {
            return hasPrevMaxTime;
        }

        @Override
        public void incrementSkipped() {
            skipped++;
        }

        @Override
        public boolean isInMemory() {
            return table.isAllParquet();
        }

        @Override
        public boolean isNano() {
            return table.isNano();
        }

        @Override
        public boolean isParquetBorder() {
            return isParquetBorder;
        }

        @Override
        public boolean nextBorderAtLeast(long targetTime, boolean isTargetNano) {
            final ConcurrentTimeFrameState frames = table.frames();
            final int frameCount = frames.getFrameCount();
            final DirectLongList rowCounts = frames.getFrameRowCounts();
            final PageFrameAddressCache addresses = frames.getAddressCache();
            int nextFrame = frame;
            long nextRow = row;
            long need = rows;
            while (nextFrame < frameCount && need > 0) {
                final long frameRows = rowCounts.get(nextFrame);
                if (frameRows == 0) {
                    nextFrame++;
                    nextRow = 0;
                    continue;
                }
                final boolean isParquet = addresses.getFrameFormat(nextFrame) == PartitionFormat.PARQUET;
                final long avail = frameRows - nextRow;
                if (isParquet) {
                    need -= avail;
                    nextFrame++;
                    nextRow = 0;
                } else if (need < avail) {
                    nextRow += need;
                    need = 0;
                } else {
                    need -= avail;
                    nextFrame++;
                    nextRow = 0;
                }
            }
            while (nextFrame < frameCount && rowCounts.get(nextFrame) == 0) {
                nextFrame++;
            }
            if (nextFrame >= frameCount) {
                return true;
            }
            final int curPart = frames.getFramePartitionIndexes().get(frame);
            final int nextPart = frames.getFramePartitionIndexes().get(nextFrame);
            final boolean isNano = table.isNano();
            if (nextPart == curPart) {
                return compareTimestamps(table.timeNear(nextFrame, nextRow), isNano, targetTime, isTargetNano) >= 0;
            }
            if (addresses.getFrameFormat(nextFrame) == PartitionFormat.PARQUET) {
                final long min = table.parquetMinTime(addresses, nextFrame);
                return min != Numbers.LONG_NULL && compareTimestamps(min, isNano, targetTime, isTargetNano) >= 0;
            }
            return table.isDesignatedTimestamp()
                    && compareTimestamps(frames.getPartitionTimestamps().getQuick(nextPart), isNano, targetTime, isTargetNano) >= 0;
        }

        @Override
        public int of(long rows) {
            this.rows = rows;
            frame = 0;
            row = 0;
            hasPrevMaxTime = false;
            hasTime = false;
            isParquetBorder = false;
            prevMaxTime = Long.MAX_VALUE;
            skipped = 0;
            final ConcurrentTimeFrameState frames = table.frames();
            final PageFrameAddressCache addresses = frames.getAddressCache();
            left = addresses.hasDecodedFrames()
                    ? countParquetBorders(frames, addresses)
                    : (int) (Math.max(table.getRowCount() - 1, 0) / rows);
            if (left > 0 && !advanceOne()) {
                left = 0;
            }
            return left;
        }

        @Override
        public void pass() {
            left--;
            hasTime = false;
            if (left > 0 && !advanceOne()) {
                left = 0;
            }
        }

        @Override
        public long prevMaxTime() {
            return prevMaxTime;
        }

        @Override
        public int remaining() {
            return left;
        }

        @Override
        public void resetSkipped() {
            skipped = 0;
        }

        @Override
        public int skipped() {
            return skipped;
        }

        private boolean advanceOne() {
            final ConcurrentTimeFrameState frames = table.frames();
            final int frameCount = frames.getFrameCount();
            final DirectLongList rowCounts = frames.getFrameRowCounts();
            final PageFrameAddressCache addresses = frames.getAddressCache();
            long need = rows;
            boolean crossedParquet = false;
            int lastFrame = -1;
            while (frame < frameCount && need > 0) {
                final long frameRows = rowCounts.get(frame);
                if (frameRows == 0) {
                    frame++;
                    row = 0;
                    continue;
                }
                final boolean isParquet = addresses.getFrameFormat(frame) == PartitionFormat.PARQUET;
                final long avail = frameRows - row;
                if (isParquet) {
                    crossedParquet = true;
                    lastFrame = frame;
                    need -= avail;
                    frame++;
                    row = 0;
                } else if (need < avail) {
                    row += need;
                    need = 0;
                } else {
                    lastFrame = frame;
                    need -= avail;
                    frame++;
                    row = 0;
                }
            }
            while (frame < frameCount && rowCounts.get(frame) == 0) {
                frame++;
            }
            if (frame >= frameCount) {
                isParquetBorder = false;
                hasPrevMaxTime = false;
                prevMaxTime = Long.MAX_VALUE;
                return false;
            }
            final boolean nextIsParquet = row == 0 && addresses.getFrameFormat(frame) == PartitionFormat.PARQUET;
            isParquetBorder = row == 0 && (crossedParquet || nextIsParquet);
            if (isParquetBorder && lastFrame >= 0 && addresses.getFrameFormat(lastFrame) == PartitionFormat.PARQUET) {
                final long max = table.parquetMaxTime(addresses, lastFrame);
                hasPrevMaxTime = max != Long.MAX_VALUE;
                prevMaxTime = max;
            } else {
                hasPrevMaxTime = false;
                prevMaxTime = Long.MAX_VALUE;
            }
            return true;
        }

        private int countParquetBorders(ConcurrentTimeFrameState frames, PageFrameAddressCache addresses) {
            final int frameCount = frames.getFrameCount();
            final DirectLongList rowCounts = frames.getFrameRowCounts();
            int curFrame = 0;
            long curRow = 0;
            int borders = 0;
            while (curFrame < frameCount) {
                long need = rows;
                while (curFrame < frameCount && need > 0) {
                    final long frameRows = rowCounts.get(curFrame);
                    if (frameRows == 0) {
                        curFrame++;
                        curRow = 0;
                        continue;
                    }
                    final boolean isParquet = addresses.getFrameFormat(curFrame) == PartitionFormat.PARQUET;
                    final long avail = frameRows - curRow;
                    if (isParquet) {
                        need -= avail;
                        curFrame++;
                        curRow = 0;
                    } else if (need < avail) {
                        curRow += need;
                        need = 0;
                    } else {
                        need -= avail;
                        curFrame++;
                        curRow = 0;
                    }
                }
                while (curFrame < frameCount && rowCounts.get(curFrame) == 0) {
                    curFrame++;
                }
                if (curFrame < frameCount) {
                    borders++;
                }
            }
            return borders;
        }
    }

    /**
     * Borders sampled in {@code O(log C)} from a finalized native {@code SpliceStore}.
     */
    static final class StoreSide implements RangeSide {
        private final boolean isNano;
        private boolean hasTime;
        private long nextRow;
        private int remaining;
        private long rowCount;
        private long rows;
        private long scratchTime;
        private int skipped;
        private long store;
        private long time;

        StoreSide(boolean isNano) {
            this.isNano = isNano;
        }

        @Override
        public void close() {
            store = 0;
            if (scratchTime != 0) {
                scratchTime = Unsafe.free(scratchTime, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            }
        }

        @Override
        public long getTime() {
            if (!hasTime) {
                time = timeAtRow(nextRow);
                hasTime = true;
            }
            return time;
        }

        @Override
        public boolean hasPrevMaxTime() {
            return false;
        }

        @Override
        public void incrementSkipped() {
            skipped++;
        }

        @Override
        public boolean isInMemory() {
            return true;
        }

        @Override
        public boolean isNano() {
            return isNano;
        }

        @Override
        public boolean isParquetBorder() {
            return false;
        }

        @Override
        public boolean nextBorderAtLeast(long targetTime, boolean isTargetNano) {
            return nextRow >= rowCount || rows >= rowCount - nextRow
                    || compareTimestamps(timeAtRow(nextRow + rows), isNano, targetTime, isTargetNano) >= 0;
        }

        @Override
        public int of(long rows) {
            this.rows = rows;
            this.hasTime = false;
            this.skipped = 0;
            this.rowCount = store != 0 ? NativeSweepJoins.spliceStoreRows(store) : 0;
            this.remaining = (int) (Math.max(rowCount - 1, 0) / rows);
            this.nextRow = rows;
            return remaining;
        }

        @Override
        public void pass() {
            remaining--;
            hasTime = false;
            nextRow += rows;
        }

        @Override
        public long prevMaxTime() {
            return Long.MAX_VALUE;
        }

        @Override
        public int remaining() {
            return remaining;
        }

        @Override
        public void resetSkipped() {
            skipped = 0;
        }

        @Override
        public int skipped() {
            return skipped;
        }

        void open(long store) {
            this.store = store;
            this.rowCount = store != 0 ? NativeSweepJoins.spliceStoreRows(store) : 0;
        }

        void release() {
            this.store = 0;
            this.rowCount = 0;
        }

        private long timeAtRow(long row) {
            if (scratchTime == 0) {
                scratchTime = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            }
            NativeSweepJoins.spliceStoreTimeAt(store, row, scratchTime);
            return Unsafe.getLong(scratchTime);
        }
    }
}
