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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The full frames of a table scan, read by frame as they are read, see {@link #extend()}, and the rows of them a filter
 * selects, see {@link VisibleRows}, when the rows have one.
 */
final class ScanFrameRows extends FrameRows {
    private final @Nullable NativePredicate filter;
    // the reader of the frames whose rows the filter evaluates, when the rows have a filter
    private final @Nullable MorselSource filterSource;
    private final PageFrameAddressCache frames = new PageFrameAddressCache();
    private final @Nullable VisibleRows visible;
    private SqlExecutionCircuitBreaker breaker;

    /**
     * The frames of {@code scan}, whose rows {@code filter} selects, or every row when null. Takes the scan and the
     * filter.
     */
    ScanFrameRows(CairoConfiguration configuration, TableScan scan, @Nullable NativePredicate filter) {
        super(configuration, scan);
        this.filter = filter;
        this.filterSource = filter != null ? new MorselSource(configuration, scan, BatchRuntime.BATCH_ROW_COUNT, null, frames) : null;
        this.visible = filter != null ? new VisibleRows() : null;
    }

    @Override
    public void close() {
        Throwable failure = Misc.freeBestEffort(null, filter);
        failure = Misc.freeBestEffort(failure, filterSource);
        failure = Misc.freeBestEffort(failure, visible);
        failure = Misc.freeBestEffort(failure, ends);
        failure = Misc.freeBestEffort(failure, frames);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, scan));
    }

    @Override
    PageFrameAddressCache addressCache() {
        return frames;
    }

    @Override
    long calculateSize() {
        return filter == null ? scan.calculateSize() : -1;
    }

    @Override
    boolean extend() {
        final PageFrame frame = scan.nextFullFrame();
        if (frame == null) {
            if (visible != null) {
                visible.end();
            }
            return false;
        }
        final int index = frames.getFrameCount();
        frames.add(index, frame);
        ends.add(Math.addExact(getRowCount(), frame.getPartitionHi() - frame.getPartitionLo()));
        if (filter != null) {
            select(index);
        }
        return true;
    }

    @Override
    @Nullable VisibleRows getVisibleRows() {
        return visible;
    }

    @Override
    void openRows(BatchOpen open) throws SqlException {
        final SqlExecutionContext context = open.getExecutionContext();
        final MemoryTracker tracker = context.getMemoryTracker();
        breaker = context.getCircuitBreaker();
        scan.open(context);
        frames.setMemoryTracker(tracker);
        frames.of(scan.getMetadata(), scan.getPageFrameCursor());
        ends.setMemoryTracker(tracker);
        ends.reopen();
        if (filter != null) {
            visible.open(tracker);
            BatchOpen.openInPlace(filterSource, context);
            filter.open(filterSource, context);
        }
    }

    @Override
    void prepareFrame(int frame) {
        // the scan opened the partition of the frame as it read it
    }

    @Override
    @Nullable Throwable releaseRows(@Nullable Throwable failure) {
        breaker = null;
        if (filter != null) {
            failure = filter.release(failure);
            failure = filterSource.release(failure);
        }
        failure = Misc.freeBestEffort(failure, visible);
        failure = Misc.freeBestEffort(failure, ends);
        failure = Misc.freeBestEffort(failure, frames);
        try {
            scan.release();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        return failure;
    }

    @Override
    long reportedSize() {
        return filter == null ? scan.reportedSize() : -1;
    }

    /**
     * Evaluates the filter over the rows of frame {@code index}, the last the rows read, by batch.
     */
    private void select(int index) {
        final int size = (int) frames.getFrameSize(index);
        for (int lo = 0; lo < size; ) {
            breaker.statefulThrowExceptionIfTrippedTimeThrottled();
            final int n = Math.min(BatchRuntime.BATCH_ROW_COUNT, size - lo);
            filter.prepare(filterSource.viewFrame(index, lo, lo + n));
            for (int i = 0; i < n; i++) {
                visible.add(filter.holds(i));
            }
            lo += n;
        }
    }

    /**
     * The rows of the frames a filter selects, a bit per row in row order.
     */
    static final class VisibleRows implements QuietCloseable {
        private final DirectLongList words = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT, true);
        // the bits of the rows of the word the rows fill, which the words take once it is full or the rows end
        private long bits;
        private long first;
        private long last;
        private long rowCount;

        @Override
        public void close() {
            words.close();
        }

        /**
         * The first visible row from {@code row} on, or the row after the last row.
         */
        long next(long row) {
            if (row > last) {
                return rowCount;
            }
            if (row <= first) {
                return first;
            }
            long index = row >>> 6;
            long word = words.get(index) & (-1L << (row & 63));
            while (word == 0) {
                word = words.get(++index);
            }
            return (index << 6) + Long.numberOfTrailingZeros(word);
        }

        private void add(boolean isVisible) {
            if (isVisible) {
                if (last < 0) {
                    first = rowCount;
                }
                bits |= 1L << (rowCount & 63);
                last = rowCount;
            }
            if ((++rowCount & 63) == 0) {
                words.add(bits);
                bits = 0;
            }
        }

        /**
         * Takes the bits of the last word, once the rows end.
         */
        private void end() {
            if ((rowCount & 63) != 0 && words.size() << 6 < rowCount) {
                words.add(bits);
            }
        }

        private void open(@Nullable MemoryTracker tracker) {
            words.setMemoryTracker(tracker);
            words.reopen();
            bits = 0;
            first = 0;
            last = -1;
            rowCount = 0;
        }
    }
}
