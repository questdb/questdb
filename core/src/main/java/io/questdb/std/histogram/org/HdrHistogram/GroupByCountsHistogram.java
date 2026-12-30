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

package io.questdb.std.histogram.org.HdrHistogram;

import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByLongArray;

/**
 * The ordinary HDR bins backed by the query's group-by arena.
 */
final class GroupByCountsHistogram extends Histogram {
    private final GroupByLongArray bins;

    GroupByCountsHistogram(long highestTrackableValue, int digits, GroupByAllocator allocator) {
        super(1, highestTrackableValue, digits, false);
        bins = new GroupByLongArray(allocator, countsArrayLength);
    }

    @Override
    public long getCountAtIndex(int index) {
        return bins.get(normalizeIndex(index, normalizingIndexOffset, countsArrayLength));
    }

    @Override
    int _getEstimatedFootprintInBytes() {
        return 512 + Long.BYTES * bins.length();
    }

    @Override
    void addToCountAtIndex(int index, long value) {
        final int normalized = normalizeIndex(index, normalizingIndexOffset, countsArrayLength);
        bins.set(normalized, bins.get(normalized) + value);
    }

    @Override
    void clearCounts() {
        bins.clear(0, bins.length());
        totalCount = 0;
    }

    @Override
    long getCountAtNormalizedIndex(int index) {
        return bins.get(index);
    }

    @Override
    void incrementCountAtIndex(int index) {
        addToCountAtIndex(index, 1);
    }

    @Override
    void resize(long newHighestTrackableValue) {
        final int oldLength = countsArrayLength;
        final int zeroIndex = normalizeIndex(0, normalizingIndexOffset, oldLength);
        final int newLength = determineArrayLengthNeeded(newHighestTrackableValue);
        bins.resize(newLength);
        if (zeroIndex != 0) {
            final int newZeroIndex = zeroIndex + newLength - oldLength;
            bins.move(zeroIndex, newZeroIndex, oldLength - zeroIndex);
            bins.clear(zeroIndex, newZeroIndex);
        }
        establishSize(newHighestTrackableValue);
    }

    @Override
    void setCountAtIndex(int index, long value) {
        bins.set(normalizeIndex(index, normalizingIndexOffset, countsArrayLength), value);
    }

    @Override
    void setCountAtNormalizedIndex(int index, long value) {
        bins.set(index, value);
    }
}
