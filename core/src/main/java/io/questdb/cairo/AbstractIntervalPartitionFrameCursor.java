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

package io.questdb.cairo;

import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.PartitionFrame;
import io.questdb.cairo.sql.PartitionFrameCursor;
import io.questdb.cairo.sql.PartitionFrameState;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.griffin.model.RuntimeIntrinsicIntervalModel;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import static io.questdb.std.Vect.BIN_SEARCH_SCAN_UP;

public abstract class AbstractIntervalPartitionFrameCursor implements PartitionFrameCursor {
    private static final int MAX_INTERVAL_SIZE_SEARCHES = 16;
    protected final IntervalPartitionFrame frame = new IntervalPartitionFrame();
    protected final RuntimeIntrinsicIntervalModel intervalModel;
    protected final ParquetPartitionDecoder parquetDecoder;
    protected final int timestampIndex;
    private final CompositeTimestampFinder compositeTimestampFinder = new CompositeTimestampFinder();
    private final NativeTimestampFinder nativeTimestampFinder = new NativeTimestampFinder();
    private final ParquetTimestampFinder parquetTimestampFinder;
    private final @Nullable AbstractTimestampFinder timestampFinder;
    protected LongList intervals;
    protected int intervalsHi;
    protected int intervalsLo;
    protected int partitionHi;
    protected int partitionLo;
    protected TableReader reader;
    protected long sizeSoFar = 0;
    private long cachedIntervalSize = -1;
    private SqlExecutionCircuitBreaker circuitBreaker = SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
    private long currentLogicalRowCount;
    private long currentPartitionFrameState;
    private long frameCountUpperBound = -1;
    private int initialIntervalsHi;
    private int initialIntervalsLo;
    private int initialPartitionHi;
    private int initialPartitionLo;
    private boolean isFrameCountUpperBoundComputed;
    private boolean isIntervalSizeComputed;
    private @Nullable MemoryTracker memoryTracker;
    private LongList normalizedIntervals;

    public AbstractIntervalPartitionFrameCursor(CairoConfiguration configuration, RuntimeIntrinsicIntervalModel intervalModel, int timestampIndex) {
        assert timestampIndex > -1;
        this.intervalModel = intervalModel;
        this.timestampIndex = timestampIndex;
        this.parquetDecoder = configuration.newParquetPartitionDecoder();
        this.parquetTimestampFinder = new ParquetTimestampFinder(parquetDecoder);
        this.timestampFinder = configuration.newTimestampFinder();
    }

    @Override
    public void close() {
        Misc.free(timestampFinder);
        Misc.free(parquetTimestampFinder);
        Misc.free(parquetDecoder);
        compositeTimestampFinder.clear();
        nativeTimestampFinder.clear();
        if (reader != null) {
            reader.releaseFrameCursor();
            reader = null;
        }
    }

    /**
     * At most one frame per (interval, partition) pair whose timestamp ranges overlap, counted
     * over the culled bounds {@link #calculateRanges} resolved. The walk can only skip pairs (an
     * intersection that holds no rows emits no frame), never add them, so this never
     * under-counts. Empty partitions inside an interval over-count, which is the safe direction
     * for eager-rejection callers. Two partition binary searches per culled interval, no I/O,
     * computed on first call and cached until the next {@link #of}/{@link #reload}.
     */
    @Override
    public long getFrameCountUpperBound() {
        if (!isFrameCountUpperBoundComputed) {
            frameCountUpperBound = computeFrameCountUpperBound();
            isFrameCountUpperBoundComputed = true;
        }
        return frameCountUpperBound;
    }

    /**
     * The WHOLE resolved interval list, deliberately - not the
     * {@code [intervalsLo, intervalsHi)} sub-range this cursor actually walks.
     * {@link #cullIntervals} narrows those bounds against the READER's timestamp range, so
     * they describe where this table's rows can be, not what the filter admits. A caller
     * applying the filter to rows of its own (a live view's in-memory tier holds output
     * rows the LV table has not been flushed yet, i.e. rows ABOVE the reader's maximum)
     * would drop every one of them by honouring the culled bounds. The cull is an
     * optimisation over one row source; the list is the filter.
     */
    @Override
    public LongList getIntervals() {
        return intervals;
    }

    @Override
    public SymbolMapReader getSymbolTable(int columnIndex) {
        return reader.getSymbolMapReader(columnIndex);
    }

    @Override
    public TableReader getTableReader() {
        return reader;
    }

    public int getTimestampIndex() {
        return timestampIndex;
    }

    /**
     * Checks only the partitions an interval reaches, the (interval, partition) pairs
     * {@link #getFrameCountUpperBound()} counts, so a Delta partition outside every interval
     * opens no partition state.
     */
    @Override
    public boolean hasInexactRowCount() {
        if (!reader.hasAnyDelta() || initialIntervalsLo >= initialIntervalsHi || initialPartitionLo >= initialPartitionHi) {
            return false;
        }
        if (!PartitionBy.isPartitioned(reader.getPartitionedBy())) {
            return reader.hasInexactRowCount(initialPartitionLo, initialPartitionHi);
        }
        final long minTimestamp = reader.getMinTimestamp();
        final long maxTimestamp = reader.getMaxTimestamp();
        // Intervals ascend, so their partition ranges never move back: each partition is checked once.
        int checkedHi = initialPartitionLo;
        for (int i = initialIntervalsLo; i < initialIntervalsHi; i++) {
            final long intervalLo = Math.max(intervals.getQuick(2 * i), minTimestamp);
            final long intervalHi = Math.min(intervals.getQuick(2 * i + 1), maxTimestamp);
            if (intervalLo > intervalHi) {
                continue;
            }
            final int partitionLo = Math.max(reader.getPartitionIndexByTimestamp(intervalLo), checkedHi);
            final int partitionHi = Math.min(reader.getPartitionIndexByTimestamp(intervalHi) + 1, initialPartitionHi);
            if (partitionLo < partitionHi) {
                if (reader.hasInexactRowCount(partitionLo, partitionHi)) {
                    return true;
                }
                checkedHi = partitionHi;
            }
        }
        return false;
    }

    @Override
    public boolean hasIntervalFilter() {
        return true;
    }

    @Override
    public StaticSymbolTable newSymbolTable(int columnIndex) {
        return reader.newSymbolTable(columnIndex);
    }

    public AbstractIntervalPartitionFrameCursor of(TableReader reader, SqlExecutionContext sqlExecutionContext) throws SqlException {
        memoryTracker = sqlExecutionContext != null ? sqlExecutionContext.getMemoryTracker() : null;
        circuitBreaker = sqlExecutionContext != null
                ? sqlExecutionContext.getCircuitBreaker()
                : SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
        parquetTimestampFinder.setMemoryTracker(memoryTracker);
        if (timestampFinder != null) {
            timestampFinder.clear();
        }
        this.intervals = normalizeIntervals(intervalModel.calculateIntervals(sqlExecutionContext));
        calculateRanges(reader, intervals);
        this.reader = reader;
        return this;
    }

    @TestOnly
    @Override
    public boolean reload() {
        if (reader != null && reader.reload()) {
            calculateRanges(reader, intervals);
            return true;
        }
        return false;
    }

    @Override
    public long intervalSize() {
        if (isIntervalSizeComputed) {
            return cachedIntervalSize;
        }
        // Never overwrite live timestamp finders or parquetDecoder mid-iteration, and do not cache -1
        // so a subsequent toTop() + intervalSize() still computes the exact size.
        if (sizeSoFar > 0
                || intervalsLo != initialIntervalsLo
                || intervalsHi != initialIntervalsHi
                || partitionLo != initialPartitionLo
                || partitionHi != initialPartitionHi
                || frame.partitionFrameState != 0) {
            return -1;
        }
        cachedIntervalSize = computeIntervalSize();
        isIntervalSizeComputed = true;
        return cachedIntervalSize;
    }

    @Override
    public long size() {
        return -1;
    }

    @Override
    public boolean supportsSizeCalculation() {
        // Metadata-only sizes over-count a snapshot whose frames may drop duplicates on decode.
        return !hasInexactRowCount();
    }

    @Override
    public void toTop() {
        if (timestampFinder != null) {
            timestampFinder.clear();
        }
        parquetTimestampFinder.clear();
        compositeTimestampFinder.clear();
        nativeTimestampFinder.clear();
        frame.partitionFrameState = 0;
        intervalsLo = initialIntervalsLo;
        intervalsHi = initialIntervalsHi;
        partitionLo = initialPartitionLo;
        partitionHi = initialPartitionHi;
        sizeSoFar = 0;
    }

    private static int findRelevantIntervalsHi(LongList intervals, long calendarHi) {
        final int intervalCount = Math.toIntExact(intervals.size() / 2);
        if (calendarHi == Long.MAX_VALUE) {
            return intervalCount;
        }
        int lo = 0;
        int hi = intervalCount;
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            if (intervals.getQuick(2 * mid) < calendarHi) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    private static int findRelevantIntervalsLo(LongList intervals, long calendarLo) {
        int lo = 0;
        int hi = Math.toIntExact(intervals.size() / 2);
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            if (intervals.getQuick(2 * mid + 1) < calendarLo) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    private static boolean isSortedAndDisjoint(LongList intervals) {
        long prevHi = Long.MIN_VALUE;
        for (int i = 0, n = intervals.size(); i < n; i += 2) {
            final long lo = intervals.getQuick(i);
            final long hi = intervals.getQuick(i + 1);
            if (lo > hi || (i > 0 && lo <= prevHi)) {
                return false;
            }
            prevHi = hi;
        }
        return true;
    }

    private void calculateRanges(TableReader reader, LongList intervals) {
        isFrameCountUpperBoundComputed = false;
        isIntervalSizeComputed = false;
        cachedIntervalSize = -1;
        if (intervals.size() > 0) {
            if (PartitionBy.isPartitioned(reader.getPartitionedBy())) {
                // _txn min/max include Delta rows, so the cull also holds for Delta tables.
                cullIntervals(reader, intervals);
                if (initialIntervalsLo < initialIntervalsHi) {
                    cullPartitions(reader, intervals);
                }
            } else {
                initialIntervalsLo = 0;
                initialIntervalsHi = intervals.size() / 2;
                initialPartitionLo = 0;
                initialPartitionHi = reader.getPartitionCount();
            }
        } else {
            initialIntervalsLo = 0;
            initialIntervalsHi = 0;
            initialPartitionLo = 0;
            initialPartitionHi = 0;
        }
        toTop();
    }

    private long computeIntervalSize() {
        final TableReader reader = this.reader;
        if (reader == null || intervals == null || hasAnyDelta()) {
            return -1;
        }
        if (initialIntervalsLo >= initialIntervalsHi || initialPartitionLo >= initialPartitionHi) {
            return 0;
        }
        final boolean isPartitioned = PartitionBy.isPartitioned(reader.getPartitionedBy());
        final long minTimestamp = reader.getMinTimestamp();
        final long maxTimestamp = reader.getMaxTimestamp();
        if (isPartitioned && (minTimestamp == Long.MAX_VALUE || maxTimestamp == Long.MIN_VALUE || minTimestamp > maxTimestamp)) {
            return -1;
        }
        circuitBreaker.statefulThrowExceptionIfTripped();
        long total = 0;
        int checked = 0;
        int searches = 0;
        int searchPartition = -1;
        long searchLo = 0;
        for (int i = initialIntervalsLo; i < initialIntervalsHi; i++) {
            final long intervalLo = intervals.getQuick(2 * i);
            final long intervalHi = intervals.getQuick(2 * i + 1);
            final int pLo;
            final int pHi;
            if (isPartitioned) {
                final long clampedLo = Math.max(intervalLo, minTimestamp);
                final long clampedHi = Math.min(intervalHi, maxTimestamp);
                if (clampedLo > clampedHi) {
                    continue;
                }
                pLo = Math.max(reader.getPartitionIndexByTimestamp(clampedLo), initialPartitionLo);
                pHi = Math.min(reader.getPartitionIndexByTimestamp(clampedHi), initialPartitionHi - 1);
            } else {
                pLo = initialPartitionLo;
                pHi = initialPartitionHi - 1;
            }
            for (int p = pLo; p <= pHi; p++) {
                if ((++checked & 1023) == 0) {
                    circuitBreaker.statefulThrowExceptionIfTripped();
                }
                final long baseRowCount = reader.getPartitionRowCountFromMetadata(p);
                if (baseRowCount <= 0) {
                    continue;
                }
                if (isPartitioned) {
                    final long partMin = reader.getPartitionMinTimestampFromMetadata(p);
                    final long partMax = reader.getPartitionMaxTimestampFromMetadata(p);
                    if (intervalHi < partMin) {
                        break;
                    }
                    if (intervalLo > partMax) {
                        continue;
                    }
                    if (partMin <= partMax && intervalLo <= partMin && partMax <= intervalHi) {
                        total = Math.addExact(total, baseRowCount);
                        searchPartition = -1;
                        continue;
                    }
                }
                if (++searches > MAX_INTERVAL_SIZE_SEARCHES) {
                    return -1;
                }
                circuitBreaker.statefulThrowExceptionIfTripped();
                final TimestampFinder finder = initTimestampFinder(p, baseRowCount);
                if (finder.minTimestampLowerBound() > intervalHi) {
                    break;
                }
                if (finder.maxTimestampUpperBound() < intervalLo) {
                    continue;
                }
                reader.openPartition(p);
                finder.prepare();
                final long limitLo = searchPartition == p ? searchLo : 0;
                final long lo = finder.countBefore(intervalLo, limitLo, baseRowCount - 1);
                final long hi = finder.countThrough(intervalHi, lo, baseRowCount - 1);
                validateIntervalBounds(p, lo, hi);
                searchPartition = p;
                searchLo = hi;
                if (lo < hi) {
                    total = Math.addExact(total, hi - lo);
                }
            }
        }
        return total;
    }

    private long computeFrameCountUpperBound() {
        final TableReader reader = this.reader;
        if (reader == null || intervals == null) {
            return -1;
        }
        if (initialIntervalsLo >= initialIntervalsHi || initialPartitionLo >= initialPartitionHi) {
            return 0;
        }
        final long minTimestamp = reader.getMinTimestamp();
        final long maxTimestamp = reader.getMaxTimestamp();
        long pairs = 0;
        for (int i = initialIntervalsLo; i < initialIntervalsHi; i++) {
            // Clamp to the reader's data range, mirroring cullPartitions(): an open-ended or
            // over-reaching interval must not walk the partition search off either end.
            final long intervalLo = Math.max(intervals.getQuick(2 * i), minTimestamp);
            final long intervalHi = Math.min(intervals.getQuick(2 * i + 1), maxTimestamp);
            if (intervalLo > intervalHi) {
                continue;
            }
            final int partitionLo = Math.max(reader.getPartitionIndexByTimestamp(intervalLo), initialPartitionLo);
            final int partitionHi = Math.min(reader.getPartitionIndexByTimestamp(intervalHi), initialPartitionHi - 1);
            if (partitionLo <= partitionHi) {
                pairs += partitionHi - partitionLo + 1;
            }
        }
        return pairs;
    }

    private void cullIntervals(TableReader reader, LongList intervals) {
        int intervalsLo = intervals.binarySearch(reader.getMinTimestamp(), BIN_SEARCH_SCAN_UP);

        // not a direct hit
        if (intervalsLo < 0) {
            intervalsLo = -intervalsLo - 1;
        }

        // normalise interval index
        this.initialIntervalsLo = intervalsLo / 2;

        if (reader.getMaxTimestamp() == intervals.getQuick(intervals.size() - 1)) {
            this.initialIntervalsHi = intervals.size() / 2;
        } else if (reader.getMaxTimestamp() == intervals.getQuick(0)) {
            this.initialIntervalsHi = 1;
        } else {
            int intervalsHi = intervals.binarySearch(reader.getMaxTimestamp(), BIN_SEARCH_SCAN_UP);
            if (intervalsHi < 0) { // negative value means inexact match
                intervalsHi = -intervalsHi - 1;

                // when interval index is "even" we scored just between two interval
                // in which case we chose previous interval
                if (intervalsHi % 2 == 0) {
                    this.initialIntervalsHi = intervalsHi / 2;
                } else {
                    this.initialIntervalsHi = intervalsHi / 2 + 1;
                }
            } else { // positive value means exact match
                this.initialIntervalsHi = intervalsHi / 2 + 1;
            }
        }
    }

    private void cullPartitions(TableReader reader, LongList intervals) {
        final long lo = intervals.getQuick(initialIntervalsLo * 2);
        long intervalLo;
        if (lo == Long.MIN_VALUE) {
            intervalLo = reader.floorToPartitionTimestamp(reader.getMinTimestamp());
        } else {
            intervalLo = reader.floorToPartitionTimestamp(lo);
        }
        this.initialPartitionLo = reader.getMinTimestamp() < intervalLo ? reader.getPartitionIndexByTimestamp(intervalLo) : 0;
        long intervalHi = reader.floorToPartitionTimestamp(intervals.getQuick((initialIntervalsHi - 1) * 2 + 1));
        this.initialPartitionHi = Math.min(reader.getPartitionCount(), reader.getPartitionIndexByTimestamp(intervalHi) + 1);
    }

    // Culling, frame searches and the delta finder need sorted, disjoint, non-empty intervals,
    // e.g. [1, 5], [3, 8] would return rows 3..5 twice. The copy leaves the model's list as it is.
    private LongList normalizeIntervals(LongList intervals) {
        if (isSortedAndDisjoint(intervals)) {
            return intervals;
        }
        if (normalizedIntervals == null) {
            normalizedIntervals = new LongList(intervals.size());
        }
        normalizedIntervals.clear();
        for (int i = 0, n = intervals.size(); i < n; i += 2) {
            final long lo = intervals.getQuick(i);
            final long hi = intervals.getQuick(i + 1);
            // An inverted interval matches no timestamp.
            if (lo <= hi) {
                normalizedIntervals.add(lo, hi);
            }
        }
        IntervalUtils.sortAndUnionInPlace(normalizedIntervals, 0);
        return normalizedIntervals;
    }

    protected void detachResources() {
        isIntervalSizeComputed = false;
        cachedIntervalSize = -1;
        if (timestampFinder != null) {
            timestampFinder.clear();
        }
        parquetTimestampFinder.clear();
        parquetTimestampFinder.setMemoryTracker(null);
        parquetDecoder.close();
        compositeTimestampFinder.clear();
        nativeTimestampFinder.clear();
        frame.parquetMetaDecoder = null;
        frame.partitionFrameState = 0;
        reader = null;
        intervalsLo = initialIntervalsLo;
        intervalsHi = initialIntervalsHi;
        partitionLo = initialPartitionLo;
        partitionHi = initialPartitionHi;
        sizeSoFar = 0;
    }

    protected long getCurrentLogicalRowCount() {
        return currentLogicalRowCount;
    }

    protected long getCurrentPartitionFrameState() {
        return currentPartitionFrameState;
    }

    protected long getPartitionCalendarHi(int partitionIndex) {
        if (!PartitionBy.isPartitioned(reader.getPartitionedBy())) {
            return Long.MAX_VALUE;
        }
        final long partitionTimestamp = reader.getPartitionTimestampByIndex(partitionIndex);
        return reader.getTxFile().getNextLogicalPartitionTimestamp(partitionTimestamp);
    }

    protected long getPartitionCalendarLo(int partitionIndex) {
        if (!PartitionBy.isPartitioned(reader.getPartitionedBy())) {
            return Long.MIN_VALUE;
        }
        return reader.floorToPartitionTimestamp(reader.getPartitionTimestampByIndex(partitionIndex));
    }

    protected boolean hasAnyDelta() {
        return reader.hasAnyDelta();
    }

    protected TimestampFinder initTimestampFinder(int partitionIndex, long baseRowCount) {
        frame.partitionFrameState = 0;
        currentLogicalRowCount = baseRowCount;
        currentPartitionFrameState = 0;
        final TimestampFinder baseFinder;
        if (reader.getPartitionFormatFromMetadata(partitionIndex) == PartitionFormat.PARQUET) {
            baseFinder = parquetTimestampFinder.of(reader, partitionIndex, timestampIndex, baseRowCount);
        } else if (reader.getTxFile().isPartitionComposite(partitionIndex)) {
            baseFinder = compositeTimestampFinder.of(reader, partitionIndex, timestampIndex, baseRowCount);
        } else {
            baseFinder = nativeTimestampFinder.of(reader, partitionIndex, timestampIndex, baseRowCount);
        }

        if (reader.getTxFile().getPartitionHasDelta(partitionIndex)) {
            reader.openPartition(partitionIndex);
            final long state = reader.getOrOpenPartitionFrameState(partitionIndex);
            if (state == 0) {
                throw CairoException.critical(0)
                        .put("cold delta partition state is unavailable [partitionIndex=")
                        .put(partitionIndex).put(']');
            }
            currentLogicalRowCount = PartitionFrameState.getLogicalPartitionRowCount(state);
            if (!PartitionFrameState.hasCustomFrames(state)) {
                if (currentLogicalRowCount != baseRowCount) {
                    throw CairoException.critical(0)
                            .put("cold delta residual-free row count mismatch [partitionIndex=")
                            .put(partitionIndex)
                            .put(", baseRows=").put(baseRowCount)
                            .put(", logicalRows=").put(currentLogicalRowCount)
                            .put(']');
                }
                return baseFinder;
            }
            if (timestampFinder == null) {
                throw CairoException.critical(0)
                        .put("cold delta timestamp finder is unavailable [partitionIndex=")
                        .put(partitionIndex).put(']');
            }
            currentPartitionFrameState = state;
            final int relevantIntervalsLo = findRelevantIntervalsLo(intervals, getPartitionCalendarLo(partitionIndex));
            final int relevantIntervalsHi = findRelevantIntervalsHi(intervals, getPartitionCalendarHi(partitionIndex));
            if (relevantIntervalsLo >= relevantIntervalsHi) {
                throw CairoException.critical(0)
                        .put("cold delta partition has no calendar-relevant intervals [partitionIndex=")
                        .put(partitionIndex).put(']');
            }
            return timestampFinder.of(
                    baseFinder,
                    state,
                    intervals,
                    relevantIntervalsLo,
                    relevantIntervalsHi,
                    memoryTracker,
                    circuitBreaker
            );
        }
        return baseFinder;
    }

    protected void populateFrame(int partitionIndex, long rowLo, long rowHi, long timestampLo, long timestampHi) {
        frame.partitionFrameState = currentPartitionFrameState;
        frame.partitionIndex = partitionIndex;
        frame.rowHi = rowHi;
        frame.rowLo = rowLo;
        frame.timestampHi = timestampHi;
        frame.timestampLo = timestampLo;
        final byte format = reader.getPartitionFormat(partitionIndex);
        if (format == PartitionFormat.PARQUET) {
            frame.format = PartitionFormat.PARQUET;
            frame.parquetMetaDecoder = reader.getAndInitParquetPartitionDecoder(partitionIndex);
        } else {
            assert format == PartitionFormat.NATIVE;
            frame.format = PartitionFormat.NATIVE;
            frame.parquetMetaDecoder = null;
        }
    }

    protected void validateIntervalBounds(int partitionIndex, long lo, long hi) {
        if (lo < 0 || lo > hi || hi > currentLogicalRowCount) {
            throw CairoException.critical(0)
                    .put("invalid timestamp interval bounds [partitionIndex=").put(partitionIndex)
                    .put(", lo=").put(lo)
                    .put(", hi=").put(hi)
                    .put(", rows=").put(currentLogicalRowCount)
                    .put(']');
        }
    }

    protected static class IntervalPartitionFrame implements PartitionFrame {
        protected byte format;
        protected ParquetPartitionDecoder parquetMetaDecoder;
        protected long partitionFrameState;
        protected int partitionIndex;
        protected long rowHi;
        protected long rowLo;
        protected long timestampHi;
        protected long timestampLo;

        @Override
        public ParquetPartitionDecoder getParquetMetaDecoder() {
            return parquetMetaDecoder;
        }

        @Override
        public byte getPartitionFormat() {
            return format;
        }

        @Override
        public long getPartitionFrameState() {
            return partitionFrameState;
        }

        @Override
        public int getPartitionIndex() {
            return partitionIndex;
        }

        @Override
        public long getRowHi() {
            return rowHi;
        }

        @Override
        public long getRowLo() {
            return rowLo;
        }

        @Override
        public long getTimestampHi() {
            return timestampHi;
        }

        @Override
        public long getTimestampLo() {
            return timestampLo;
        }
    }
}
