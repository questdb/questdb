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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.std.Rows;
import org.jetbrains.annotations.TestOnly;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;

/**
 * Immutable-per-execution descriptor of an open native {@link PageFrame} whose remaining slices
 * drivers claim lock-free with a single atomic fetch-add on {@link AtomicFrameSliceState#state}.
 * <p>
 * Once published on {@code MorselScheduler}, {@link #pages} and all frame metadata remain immutable
 * until the execution completes and all drivers stop. Closing sets the sign bit ({@link Long#MIN_VALUE})
 * atomically and returns the exact number of slices claimed before closure.
 */
public final class AtomicFrameSlice extends AtomicFrameSliceTrailingPadding {
    private static final int AUX_ADDRESS = 2;
    private static final int AUX_SIZE = 3;
    private static final int DATA_ADDRESS = 0;
    private static final int DATA_SIZE = 1;
    private static final int PAGE_LONGS = 4;
    private static final VarHandle STATE;

    static {
        try {
            STATE = MethodHandles.lookup().findVarHandle(AtomicFrameSliceState.class, "state", long.class);
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private final int columnCount;
    private final RecordMetadata metadata;
    private final long[] pages;
    private int baseLo;
    private int baseOrdinal;
    private long baseScanOffset;
    private int frameHi;
    private long frameSize;
    private boolean isBackward;
    private TableScan ownerScan;
    private long rowIdOffset;
    private int serial;
    private int sliceCount;
    private int sliceRows;
    private int totalRows;

    AtomicFrameSlice(RecordMetadata metadata) {
        this.metadata = metadata;
        this.columnCount = metadata.getColumnCount();
        this.pages = new long[columnCount * PAGE_LONGS];
    }

    @TestOnly
    public static AtomicFrameSlice forTesting(RecordMetadata metadata, int sliceCount, int baseOrdinal) {
        final AtomicFrameSlice slice = new AtomicFrameSlice(metadata);
        slice.sliceRows = 8;
        slice.sliceCount = sliceCount;
        slice.totalRows = sliceCount * 8;
        slice.baseLo = 0;
        slice.frameHi = slice.totalRows;
        slice.baseOrdinal = baseOrdinal;
        STATE.setRelease(slice, 0L);
        return slice;
    }

    /**
     * Returns the number of slices claimed so far (bounded by {@link #sliceCount}).
     */
    public int claimedCount() {
        return (int) Math.min(state & Long.MAX_VALUE, sliceCount);
    }

    /**
     * Atomically closes this slice descriptor so no further lock-free claims succeed, and returns
     * the exact number of slices that won a claim before closure.
     */
    public int close() {
        final long prev = (long) STATE.getAndBitwiseOr(this, Long.MIN_VALUE);
        return (int) Math.min(prev & Long.MAX_VALUE, sliceCount);
    }

    public int getBaseOrdinal() {
        return baseOrdinal;
    }

    public long getBaseScanOffset() {
        return baseScanOffset;
    }

    public long getFrameSize() {
        return frameSize;
    }

    public long[] getPages() {
        return pages;
    }

    public long getRowIdOffset() {
        return rowIdOffset;
    }

    public int getSerial() {
        return serial;
    }

    public int getSliceCount() {
        return sliceCount;
    }

    public int rowsForClaimedSlices(int claimed) {
        if (claimed <= 0) {
            return 0;
        }
        return claimed >= sliceCount ? totalRows : claimed * sliceRows;
    }

    public int sliceHi(int slice) {
        if (isBackward) {
            return frameHi - slice * sliceRows;
        }
        return (int) Math.min(frameHi, (long) baseLo + (long) (slice + 1) * sliceRows);
    }

    public int sliceLo(int slice) {
        if (isBackward) {
            return (int) Math.max(baseLo, (long) frameHi - (long) (slice + 1) * sliceRows);
        }
        return baseLo + slice * sliceRows;
    }

    /**
     * Claims the next slice index via a single lock-free fetch-add. Returns a non-negative slice index
     * when not closed (caller checks {@code < sliceCount}), or a negative value once closed.
     */
    public long tryClaimRaw() {
        return (long) STATE.getAndAdd(this, 1L);
    }

    /**
     * Returns unconsumed rows back to the owning {@link TableScan} when this slice descriptor is retired
     * before exhaustion (for example on bounded {@code endInput(ordinal)}).
     */
    public void unclaimRemaining(int claimed) {
        if (claimed < sliceCount && ownerScan != null) {
            ownerScan.unclaimAtomicFrame(totalRows - rowsForClaimedSlices(claimed), isBackward);
        }
    }

    void init(
            TableScan ownerScan,
            PageFrame frame,
            int serial,
            int baseLo,
            int frameHi,
            boolean isBackward,
            int sliceRows,
            int sliceCount,
            int baseOrdinal,
            long baseScanOffset
    ) {
        assert frame.getFormat() == PartitionFormat.NATIVE;
        this.ownerScan = ownerScan;
        this.serial = serial;
        this.frameSize = frame.getPartitionHi() - frame.getPartitionLo();
        this.rowIdOffset = Rows.toRowID(frame.getPartitionIndex(), frame.getPartitionLo());
        this.baseLo = baseLo;
        this.frameHi = frameHi;
        this.totalRows = frameHi - baseLo;
        this.isBackward = isBackward;
        this.sliceRows = sliceRows;
        this.sliceCount = sliceCount;
        this.baseOrdinal = baseOrdinal;
        this.baseScanOffset = baseScanOffset;
        for (int i = 0, page = 0; i < columnCount; i++, page += PAGE_LONGS) {
            pages[page + DATA_ADDRESS] = frame.getPageAddress(i);
            pages[page + DATA_SIZE] = frame.getPageSize(i);
            final boolean isVarSize = ColumnType.isVarSize(metadata.getColumnType(i));
            pages[page + AUX_ADDRESS] = isVarSize ? frame.getAuxPageAddress(i) : 0;
            pages[page + AUX_SIZE] = isVarSize ? frame.getAuxPageSize(i) : 0;
        }
        // Release-store 0 after all frame fields and pages are populated.
        STATE.setRelease(this, 0L);
    }
}

@SuppressWarnings("unused")
abstract class AtomicFrameSliceLhsPadding {
    int hI0;
    long h00, h01, h02, h03, h04, h05, h06, h07;
    long h08, h09, h10, h11, h12, h13, h14, h15;
}

abstract class AtomicFrameSliceState extends AtomicFrameSliceLhsPadding {
    volatile long state;
}

@SuppressWarnings("unused")
abstract class AtomicFrameSliceTrailingPadding extends AtomicFrameSliceState {
    long p00, p01, p02, p03, p04, p05, p06, p07;
    long p08, p09, p10, p11, p12, p13, p14, p15;
}
