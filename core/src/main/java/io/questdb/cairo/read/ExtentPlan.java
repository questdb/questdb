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

package io.questdb.cairo.read;

import io.questdb.std.LongList;

/**
 * The reads of one file that serve a list of byte ranges of it, in ascending order. Each range is widened to the read
 * alignment, and a read spans consecutive ranges whose aligned bytes lie at most the gap apart, so that a gap too small
 * to pay for a read of its own is read along. A file that would need more than {@link #MAX_EXTENTS} reads has its gap
 * doubled until it needs no more; reads that would ask for most of the bytes between the first and the last range ask
 * for all of them in one read instead.
 */
public final class ExtentPlan {
    public static final int MAX_EXTENTS = 1_024;
    // per extent: the bytes of the ranges it serves, from the first to the last, and the aligned bytes it reads
    private static final int EXTENT_LONGS = 4;
    // the reads span every byte between the first range and the last once they would ask for this share of them
    private static final int SPAN_PERCENT = 90;
    private final LongList extents = new LongList();
    private long neededBytes;
    private long readBytes;

    public long getAlignedHi(int extent) {
        return extents.getQuick(extent * EXTENT_LONGS + 3);
    }

    public long getAlignedLo(int extent) {
        return extents.getQuick(extent * EXTENT_LONGS + 2);
    }

    public int getExtentCount() {
        return extents.size() / EXTENT_LONGS;
    }

    /**
     * The bytes of the file that the ranges cover, each counted once however many ranges cover it.
     */
    public long getNeededBytes() {
        return neededBytes;
    }

    /**
     * The end of the last range the extent serves.
     */
    public long getNeededHi(int extent) {
        return extents.getQuick(extent * EXTENT_LONGS + 1);
    }

    /**
     * The start of the first range the extent serves.
     */
    public long getNeededLo(int extent) {
        return extents.getQuick(extent * EXTENT_LONGS);
    }

    /**
     * The aligned bytes the reads of the plan ask for.
     */
    public long getReadBytes() {
        return readBytes;
    }

    /**
     * Plans the reads of {@code ranges}, whose starts and ends ascend, at offsets and lengths aligned to
     * {@code alignment}, a power of two, spanning gaps of at most {@code gapBytes}. Empty ranges need no read.
     */
    public void of(Ranges ranges, long alignment, long gapBytes) {
        assert gapBytes >= 0 && Long.bitCount(alignment) == 1;
        neededBytes = 0;
        long coveredHi = Long.MIN_VALUE;
        for (int i = 0, n = ranges.count(); i < n; i++) {
            final long lo = ranges.lo(i);
            final long hi = ranges.hi(i);
            assert lo <= hi && (i == 0 || lo >= ranges.lo(i - 1)) : "ranges do not ascend";
            if (hi > coveredHi) {
                neededBytes += hi - Math.max(lo, coveredHi);
                coveredHi = hi;
            }
        }
        long gap = gapBytes;
        while (!coalesce(ranges, alignment, gap)) {
            gap = gap >= Long.MAX_VALUE / 2 ? Long.MAX_VALUE : Math.max(2 * gap, alignment);
        }
        final int count = getExtentCount();
        if (count > 1) {
            final long alignedLo = getAlignedLo(0);
            final long alignedHi = getAlignedHi(count - 1);
            if (100 * readBytes >= SPAN_PERCENT * (alignedHi - alignedLo)) {
                final long neededLo = getNeededLo(0);
                final long neededHi = getNeededHi(count - 1);
                extents.clear();
                extents.add(neededLo, neededHi, alignedLo, alignedHi);
                readBytes = alignedHi - alignedLo;
            }
        }
    }

    /**
     * Groups the ranges into reads that span gaps of at most {@code gap}; false when they need more than
     * {@link #MAX_EXTENTS} reads.
     */
    private boolean coalesce(Ranges ranges, long alignment, long gap) {
        extents.clear();
        readBytes = 0;
        for (int i = 0, n = ranges.count(); i < n; i++) {
            final long lo = ranges.lo(i);
            final long hi = ranges.hi(i);
            if (lo == hi) {
                continue;
            }
            final long alignedLo = lo & -alignment;
            final long alignedHi = (hi + alignment - 1) & -alignment;
            final int last = extents.size() - EXTENT_LONGS;
            if (last >= 0 && alignedLo - extents.getQuick(last + 3) <= gap) {
                extents.setQuick(last + 1, Math.max(extents.getQuick(last + 1), hi));
                extents.setQuick(last + 3, Math.max(extents.getQuick(last + 3), alignedHi));
                continue;
            }
            if (getExtentCount() == MAX_EXTENTS) {
                return false;
            }
            extents.add(lo, hi, alignedLo, alignedHi);
        }
        for (int extent = 0, n = getExtentCount(); extent < n; extent++) {
            readBytes += getAlignedHi(extent) - getAlignedLo(extent);
        }
        return true;
    }

    /**
     * The byte ranges of a file that a plan serves, in ascending order of their starts and ends.
     */
    public interface Ranges {
        int count();

        long hi(int index);

        long lo(int index);
    }
}
