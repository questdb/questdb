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
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByLongLongHashMap;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;

/**
 * The HDR histogram of the values of one group of approx_percentile() or approx_median(), in the {@link StateHeap} of
 * its aggregation, a flyweight over the address of the histogram, 0 for a group that no value reached. It holds what
 * legacy's histograms hold after the same values and makes their transitions: the integer histogram of LONG values,
 * which grows to cover each value, and the auto-ranging histogram of DOUBLE values, DoubleHistogram, whose integer
 * histogram counts the values scaled by a power of two and shifts its range as the values leave it. It answers each
 * percentile as legacy's does, and fails where legacy's fails, with legacy's message, but for a range that shifts up
 * with its values, which legacy's DoubleHistogram reads back scaled by the shift, see
 * {@link #shiftCoveredRangeToTheLeft}.
 * <p>
 * A histogram is a header, then its counts, which sit at physical indexes: the logical index of a value maps to its
 * physical index through the normalizing offset, so that a shift of the range of a DOUBLE histogram moves no count.
 * The counts of a precision of at most 2 digits are flat, a count per index after the header, as legacy keeps them;
 * those of a higher precision, whose flat counts are up to 12 MB a histogram, are sparse, a hash map of the physical
 * indexes that hold counts, until the map would grow past the bytes of flat counts, which the histogram then turns to.
 * <p>
 * Growth reallocates the histogram, so its address changes: the caller stores {@link #ptr()} back after each update.
 */
final class StateHistogram {
    // the header of a histogram of LONG values, then of DOUBLE values
    private static final long TOTAL_COUNT = 0;
    private static final long MAX_VALUE = TOTAL_COUNT + Long.BYTES;
    private static final long MIN_NON_ZERO_VALUE = MAX_VALUE + Long.BYTES;
    private static final long HIGHEST_TRACKABLE_VALUE = MIN_NON_ZERO_VALUE + Long.BYTES;
    // countsArrayLength
    private static final long LENGTH = HIGHEST_TRACKABLE_VALUE + Long.BYTES;
    // normalizingIndexOffset
    private static final long OFFSET = LENGTH + Integer.BYTES;
    // the address of the map of sparse counts, 0 for flat counts, which follow the header
    private static final long SPARSE_COUNTS = OFFSET + Integer.BYTES;
    private static final long LONG_HEADER_SIZE = SPARSE_COUNTS + Long.BYTES;
    private static final long INTEGER_TO_DOUBLE_RATIO = LONG_HEADER_SIZE;
    private static final long DOUBLE_TO_INTEGER_RATIO = INTEGER_TO_DOUBLE_RATIO + Double.BYTES;
    private static final long LOWEST_VALUE_IN_AUTO_RANGE = DOUBLE_TO_INTEGER_RATIO + Double.BYTES;
    private static final long HIGHEST_VALUE_LIMIT_IN_AUTO_RANGE = LOWEST_VALUE_IN_AUTO_RANGE + Double.BYTES;
    // configuredHighestToLowestValueRatio
    private static final long HIGHEST_TO_LOWEST_VALUE_RATIO = HIGHEST_VALUE_LIMIT_IN_AUTO_RANGE + Double.BYTES;
    private static final long DOUBLE_HEADER_SIZE = HIGHEST_TO_LOWEST_VALUE_RATIO + Long.BYTES;
    // DoubleHistogram's highest value a histogram records, a power of 2 that its shifts cannot multiply into infinity
    private static final double HIGHEST_ALLOWED_VALUE_EVER = highestAllowedValueEver();
    // legacy's histograms of LONG values start with a range of [1, 1000], those of DOUBLE values with a dynamic range of
    // 1000 at the top of the range of a double, from which the first value shifts it down
    private static final long INITIAL_RANGE = 1000;
    private static final double INITIAL_LOWEST_VALUE_IN_AUTO_RANGE = Math.pow(2.0, 800);
    private static final double LARGEST_SHIFT_RATIO = Math.pow(2.0, 50);
    private static final double LOAD_FACTOR = 0.5;
    private static final int SPARSE_INITIAL_CAPACITY = 8;
    // a shift of the values of a DOUBLE histogram that fails, which the histogram grows for instead
    private static final String SHIFT_OVERFLOW = "Operation would overflow, would discard recorded value counts";
    private static final String SHIFT_UNDERFLOW = "Operation would underflow and lose precision of already recorded value counts";
    private final GroupByAllocator allocator;
    private final long headerSize;
    private final long initialHighestTrackableValue;
    private final double initialHighestValueLimitInAutoRange;
    private final int initialLength;
    private final boolean isDouble;
    private final boolean isSparse;
    private final int leadingZeroCountBase;
    private final GroupByLongLongHashMap map;
    // the sparse counts of a histogram whose resize moves their physical indexes
    private final GroupByLongLongHashMap movedMap;
    private final int precision;
    private final int subBucketCount;
    private final int subBucketHalfCount;
    private final int subBucketHalfCountMagnitude;
    private final long subBucketMask;
    private long ptr;
    // the entries of the sparse counts of the histogram, (logical index, count) pairs in index order, which the
    // percentiles read, valid for the histogram while sortedCount is not negative
    private long sorted;
    private long sortedCapacity;
    private int sortedCount = -1;

    /**
     * A histogram of {@code precision} significant digits, at most 5, of LONG values or of DOUBLE values, which
     * allocates through {@code allocator}.
     */
    StateHistogram(int precision, boolean isDouble, GroupByAllocator allocator) {
        assert precision >= 0 && precision <= 5;
        this.precision = precision;
        this.isDouble = isDouble;
        this.allocator = allocator;
        // AbstractHistogram.init() with a lowest discernible value of 1, whose unit magnitude is 0
        final long largestValueWithSingleUnitResolution = 2 * (long) Math.pow(10, precision);
        final int subBucketCountMagnitude = (int) Math.ceil(Math.log(largestValueWithSingleUnitResolution) / Math.log(2));
        subBucketHalfCountMagnitude = subBucketCountMagnitude - 1;
        subBucketCount = 1 << subBucketCountMagnitude;
        subBucketHalfCount = subBucketCount / 2;
        subBucketMask = subBucketCount - 1;
        leadingZeroCountBase = 64 - subBucketCountMagnitude;
        isSparse = precision > 2;
        headerSize = isDouble ? DOUBLE_HEADER_SIZE : LONG_HEADER_SIZE;
        if (isDouble) {
            // DoubleHistogram.deriveIntegerValueRange(): the double range in the upper halves of the buckets
            final long internalHighestToLowestValueRatio = 1L << (containingBinaryOrderOfMagnitude(INITIAL_RANGE) + 1);
            initialHighestTrackableValue = subBucketHalfCount * internalHighestToLowestValueRatio - 1;
            initialHighestValueLimitInAutoRange = INITIAL_LOWEST_VALUE_IN_AUTO_RANGE * internalHighestToLowestValueRatio;
        } else {
            initialHighestTrackableValue = INITIAL_RANGE;
            initialHighestValueLimitInAutoRange = Double.NaN;
        }
        initialLength = lengthNeeded(initialHighestTrackableValue);
        map = new GroupByLongLongHashMap(SPARSE_INITIAL_CAPACITY, LOAD_FACTOR, 0, 0);
        map.setAllocator(allocator);
        movedMap = new GroupByLongLongHashMap(SPARSE_INITIAL_CAPACITY, LOAD_FACTOR, 0, 0);
        movedMap.setAllocator(allocator);
    }

    /**
     * The value at {@code percentile}, in [0, 100], of a histogram that holds values: the highest value equivalent to
     * the value of the first index at which the counts reach the percentile of the values, the lowest at percentile 0,
     * as legacy's getValueAtPercentile() answers. A DOUBLE histogram scales the integer value back.
     */
    double getValueAtPercentile(double percentile) {
        final double requestedPercentile = Math.min(Math.max(Math.nextAfter(percentile, Double.NEGATIVE_INFINITY), 0.0D), 100.0D);
        final double fpCountAtPercentile = (requestedPercentile * getTotalCount()) / 100.0D;
        final long countAtPercentile = Math.max((long) Math.ceil(fpCountAtPercentile), 1);
        final int index = Unsafe.getLong(ptr + SPARSE_COUNTS) == 0 ? flatIndexAtCount(countAtPercentile) : sparseIndexAtCount(countAtPercentile);
        assert index >= 0 : "the counts of a histogram reach its total count";
        final long valueAtIndex = valueFromIndex(index);
        final long value = percentile == 0.0 ? lowestEquivalentValue(valueAtIndex) : highestEquivalentValue(valueAtIndex);
        return isDouble ? value * Unsafe.getDouble(ptr + INTEGER_TO_DOUBLE_RATIO) : value;
    }

    /**
     * Adds the counts of {@code source} to this one, both histograms, as legacy's merge of GroupByHistogram adds them:
     * flat histograms of LONG values, of at most 2 digits, the only ones whose partial states merge, share their
     * indexes, which shift no normalizing offset.
     */
    void merge(StateHistogram source) {
        assert !isDouble && !isSparse && !source.isDouble && !source.isSparse && ptr != 0 && source.ptr != 0;
        sortedCount = -1;
        final long sourceTotalCount = source.getTotalCount();
        final long sourceMaxValue = source.getMaxValue();
        if (highestEquivalentValue(valueFromIndex(length() - 1)) < sourceMaxValue) {
            resize(sourceMaxValue);
        }
        final long sourcePtr = source.ptr;
        final long sourceCounts = sourcePtr + headerSize;
        final long counts = ptr + headerSize;
        for (int i = 0, n = Unsafe.getInt(sourcePtr + LENGTH); i < n; i++) {
            final long count = Unsafe.getLong(sourceCounts + ((long) i << 3));
            if (count > 0) {
                final long address = counts + ((long) i << 3);
                Unsafe.putLong(address, Unsafe.getLong(address) + count);
            }
        }
        Unsafe.putLong(ptr + TOTAL_COUNT, getTotalCount() + sourceTotalCount);
        Unsafe.putLong(ptr + MAX_VALUE, Math.max(Unsafe.getLong(ptr + MAX_VALUE), Math.max(getMaxValue(), sourceMaxValue)));
        Unsafe.putLong(ptr + MIN_NON_ZERO_VALUE, Math.min(Unsafe.getLong(ptr + MIN_NON_ZERO_VALUE),
                Math.min(getMinNonZeroValue(), source.getMinNonZeroValue())));
    }

    /**
     * Points the flyweight at the histogram at {@code ptr}, 0 for none, which the first value allocates.
     */
    StateHistogram of(long ptr) {
        this.ptr = ptr;
        sortedCount = -1;
        return this;
    }

    long ptr() {
        return ptr;
    }

    /**
     * Records a finite DOUBLE value, as DoubleHistogram.recordValue() does: a value outside the range shifts it, then
     * the integer histogram counts the value scaled to an integer. A negative value, one too large for any range and
     * one that the range cannot reach without losing the values recorded fail, with legacy's message.
     */
    void recordDouble(double value) {
        assert isDouble && Numbers.isFinite(value);
        sortedCount = -1;
        if (ptr == 0) {
            allocate();
        }
        if (value < Unsafe.getDouble(ptr + LOWEST_VALUE_IN_AUTO_RANGE) || value >= Unsafe.getDouble(ptr + HIGHEST_VALUE_LIMIT_IN_AUTO_RANGE)) {
            autoAdjustRangeForValue(value);
        }
        final long integerValue = (long) (value * Unsafe.getDouble(ptr + DOUBLE_TO_INTEGER_RATIO));
        final int index = countsArrayIndex(integerValue);
        final int length = length();
        final int offset = Unsafe.getInt(ptr + OFFSET);
        // the ratios are powers of 2, which scale a value in the range into the counts exactly, unless the range of a
        // subnormal value overflows the ratio to infinity, which scales the value to Long.MAX_VALUE: legacy's integer
        // histogram rejects its index, through its offset, or as flat counts reject it, as an array does, or as
        // packed ones do, with a message of their own
        if (offset != 0 && index > length) {
            throw nonTransientFailure(integerValue, messageOf("index out of covered value range"));
        }
        final int physicalIndex = normalizeIndex(index, offset, length);
        if (physicalIndex >= length) {
            throw nonTransientFailure(integerValue, isSparse
                    ? messageOf("Attempting access at index " + physicalIndex + ", beyond virtualLength " + length)
                    : "Array index out of range: " + physicalIndex);
        }
        addPhysicalCount(physicalIndex, 1);
        updateMinAndMax(integerValue);
        Unsafe.putLong(ptr + TOTAL_COUNT, getTotalCount() + 1);
    }

    /**
     * Records a LONG value, as AbstractHistogram.recordValue() of an auto-resizing histogram does: the histogram grows
     * to cover the value. A negative value fails, with legacy's message.
     */
    void recordLong(long value) {
        assert !isDouble;
        sortedCount = -1;
        final int index = countsArrayIndex(value);
        if (ptr == 0) {
            allocate();
        }
        if (index >= length()) {
            resize(value);
        }
        addPhysicalCount(index, 1);
        updateMinAndMax(value);
        Unsafe.putLong(ptr + TOTAL_COUNT, getTotalCount() + 1);
    }

    /**
     * Forgets the scratch of the percentiles, which the heap of the previous execution held.
     */
    void reopen() {
        sorted = 0;
        sortedCapacity = 0;
        sortedCount = -1;
    }

    private static int containingBinaryOrderOfMagnitude(long value) {
        return 64 - Long.numberOfLeadingZeros(value);
    }

    private static double highestAllowedValueEver() {
        double value = 1.0;
        while (value < Double.MAX_VALUE / 4.0) {
            value *= 2;
        }
        return value;
    }

    private static String messageOf(String failure) {
        return CairoException.nonCritical().put(failure).getMessage();
    }

    /**
     * DoubleHistogram retries a recording that its integer histogram rejects 64 times, which fail as the first one
     * did, then gives up.
     */
    private static CairoException nonTransientFailure(long integerValue, String cause) {
        final String failure = CairoException.nonCritical().put("value ").put(integerValue).put(" outside of histogram covered range. Caused by: ")
                .put(cause).getMessage();
        return CairoException.nonCritical().put("BUG: Unexpected non-transient AIOOB Exception caused by:\n").put(failure);
    }

    private void addPhysicalCount(int physicalIndex, long count) {
        final long counts = Unsafe.getLong(ptr + SPARSE_COUNTS);
        if (counts == 0) {
            final long address = ptr + headerSize + ((long) physicalIndex << 3);
            Unsafe.putLong(address, Unsafe.getLong(address) + count);
        } else if (isSparseKept(counts)) {
            map.inc(physicalIndex + 1L, count);
            Unsafe.putLong(ptr + SPARSE_COUNTS, map.ptr());
        } else {
            toFlat(counts);
            addPhysicalCount(physicalIndex, count);
        }
    }

    private void allocate() {
        final int length = initialLength;
        if (isSparse) {
            ptr = allocator.malloc(headerSize);
            Unsafe.putLong(ptr + SPARSE_COUNTS, map.of(0).ptr());
        } else {
            ptr = allocator.malloc(headerSize + ((long) length << 3));
            Unsafe.putLong(ptr + SPARSE_COUNTS, 0);
            Vect.memset(ptr + headerSize, (long) length << 3, 0);
        }
        Unsafe.putLong(ptr + TOTAL_COUNT, 0);
        Unsafe.putLong(ptr + MAX_VALUE, 0);
        Unsafe.putLong(ptr + MIN_NON_ZERO_VALUE, Long.MAX_VALUE);
        Unsafe.putLong(ptr + HIGHEST_TRACKABLE_VALUE, initialHighestTrackableValue);
        Unsafe.putInt(ptr + LENGTH, length);
        Unsafe.putInt(ptr + OFFSET, 0);
        if (isDouble) {
            Unsafe.putLong(ptr + HIGHEST_TO_LOWEST_VALUE_RATIO, INITIAL_RANGE);
            setTrackableValueRange(INITIAL_LOWEST_VALUE_IN_AUTO_RANGE, initialHighestValueLimitInAutoRange);
        }
    }

    /**
     * DoubleHistogram.autoAdjustRangeForValue(): shifts the range down to a value below it, or up to a value above it,
     * by a capped number of binary orders of magnitude at a time. A value that no range can take fails with the range
     * at the failure.
     */
    private void autoAdjustRangeForValue(double value) {
        if (value == 0.0) {
            return;
        }
        try {
            if (value < Unsafe.getDouble(ptr + LOWEST_VALUE_IN_AUTO_RANGE)) {
                if (value < 0.0) {
                    throw CairoException.nonCritical().put("Negative values cannot be recorded");
                }
                do {
                    shiftCoveredRangeToTheRight(cappedContainingBinaryOrderOfMagnitude(Math.ceil(Unsafe.getDouble(ptr + LOWEST_VALUE_IN_AUTO_RANGE) / value) - 1.0));
                } while (value < Unsafe.getDouble(ptr + LOWEST_VALUE_IN_AUTO_RANGE));
            } else if (value >= Unsafe.getDouble(ptr + HIGHEST_VALUE_LIMIT_IN_AUTO_RANGE)) {
                if (value > HIGHEST_ALLOWED_VALUE_EVER) {
                    throw CairoException.nonCritical().put("Values above ").put(HIGHEST_ALLOWED_VALUE_EVER).put(" cannot be recorded");
                }
                do {
                    // a value that is a whole multiple of the limit belongs with the next level up
                    shiftCoveredRangeToTheLeft(cappedContainingBinaryOrderOfMagnitude(
                            Math.ceil((value + Math.ulp(value)) / Unsafe.getDouble(ptr + HIGHEST_VALUE_LIMIT_IN_AUTO_RANGE)) - 1.0));
                } while (value >= Unsafe.getDouble(ptr + HIGHEST_VALUE_LIMIT_IN_AUTO_RANGE));
            }
        } catch (CairoException e) {
            if (e.isOutOfMemory()) {
                throw e;
            }
            final CairoException failure = CairoException.nonCritical().put("The value ").put(value)
                    .put(" is out of bounds for histogram, current covered range [").put(Unsafe.getDouble(ptr + LOWEST_VALUE_IN_AUTO_RANGE))
                    .put(", ").put(Unsafe.getDouble(ptr + HIGHEST_VALUE_LIMIT_IN_AUTO_RANGE))
                    .put(") cannot be extended any further.\nCaused by: ").put(e.getMessage())
                    .put("\nHint: Try normalizing your values to fit into the covered range");
            if (precision > 0) {
                failure.put("\nOr lower the histogram precision (for example, use approx_median(x, 0))");
            }
            throw failure;
        }
    }

    private int cappedContainingBinaryOrderOfMagnitude(double value) {
        final long highestToLowestValueRatio = Unsafe.getLong(ptr + HIGHEST_TO_LOWEST_VALUE_RATIO);
        if (value > highestToLowestValueRatio) {
            return (int) (Math.log(highestToLowestValueRatio) / Math.log(2));
        }
        if (value > LARGEST_SHIFT_RATIO) {
            return 50;
        }
        return containingBinaryOrderOfMagnitude((long) Math.ceil(value));
    }

    /**
     * The logical index of a value, which must not be negative.
     */
    private int countsArrayIndex(long value) {
        if (value < 0) {
            throw CairoException.nonCritical().put("Histogram recorded value cannot be negative.");
        }
        final int bucketIndex = leadingZeroCountBase - Long.numberOfLeadingZeros(value | subBucketMask);
        final int subBucketIndex = (int) (value >>> bucketIndex);
        return ((bucketIndex + 1) << subBucketHalfCountMagnitude) + subBucketIndex - subBucketHalfCount;
    }

    /**
     * The logical index at which the flat counts reach {@code count}, or -1 if they do not: the logical indexes start at
     * the physical index of logical 0.
     */
    private int flatIndexAtCount(long count) {
        final int length = length();
        final long counts = ptr + headerSize;
        int physicalIndex = normalizeIndex(0, Unsafe.getInt(ptr + OFFSET), length);
        long total = 0;
        for (int i = 0; i < length; i++) {
            total += Unsafe.getLong(counts + ((long) physicalIndex << 3));
            if (total >= count) {
                return i;
            }
            if (++physicalIndex == length) {
                physicalIndex = 0;
            }
        }
        return -1;
    }

    private long getCountAtIndex(int index) {
        return getPhysicalCount(normalizeIndex(index, Unsafe.getInt(ptr + OFFSET), length()));
    }

    private long getMaxValue() {
        final long maxValue = Unsafe.getLong(ptr + MAX_VALUE);
        return maxValue == 0 ? 0 : highestEquivalentValue(maxValue);
    }

    private long getMinNonZeroValue() {
        final long minNonZeroValue = Unsafe.getLong(ptr + MIN_NON_ZERO_VALUE);
        return minNonZeroValue == Long.MAX_VALUE ? Long.MAX_VALUE : lowestEquivalentValue(minNonZeroValue);
    }

    private long getPhysicalCount(int physicalIndex) {
        final long counts = Unsafe.getLong(ptr + SPARSE_COUNTS);
        return counts == 0 ? Unsafe.getLong(ptr + headerSize + ((long) physicalIndex << 3)) : map.of(counts).get(physicalIndex + 1L);
    }

    private long getTotalCount() {
        return Unsafe.getLong(ptr + TOTAL_COUNT);
    }

    /**
     * DoubleHistogram.handleShiftValuesException(): a shift that fails, for {@code cause}, grows the integer range by
     * the orders of magnitude of the shift instead, up to 63 binary orders.
     */
    private void growForShift(int numberOfBinaryOrdersOfMagnitude, String cause) {
        final int newContainingOrderOfMagnitude = numberOfBinaryOrdersOfMagnitude
                + containingBinaryOrderOfMagnitude(Unsafe.getLong(ptr + HIGHEST_TRACKABLE_VALUE));
        if (newContainingOrderOfMagnitude > 63) {
            throw CairoException.nonCritical().put("Cannot resize histogram covered range beyond (1L << 63) / (1L << ")
                    .put(subBucketHalfCountMagnitude).put(") - 1.\nCaused by: ").put(messageOf(cause));
        }
        resize((1L << newContainingOrderOfMagnitude) - 1);
        Unsafe.putLong(ptr + HIGHEST_TO_LOWEST_VALUE_RATIO, Unsafe.getLong(ptr + HIGHEST_TO_LOWEST_VALUE_RATIO) << numberOfBinaryOrdersOfMagnitude);
    }

    private long highestEquivalentValue(long value) {
        final int bucketIndex = leadingZeroCountBase - Long.numberOfLeadingZeros(value | subBucketMask);
        return lowestEquivalentValue(value) + (1L << bucketIndex) - 1;
    }

    /**
     * Whether sparse counts take one more index as they are: a map that would grow past the bytes of the flat counts
     * turns flat instead.
     */
    private boolean isSparseKept(long counts) {
        map.of(counts);
        return map.size() + 1 < map.sizeLimit() || (long) map.capacity() << 2 <= length();
    }

    private int length() {
        return Unsafe.getInt(ptr + LENGTH);
    }

    /**
     * AbstractHistogram.determineArrayLengthNeeded(): the logical indexes of the buckets that cover the value.
     */
    private int lengthNeeded(long highestTrackableValue) {
        long smallestUntrackableValue = subBucketCount;
        int bucketsNeeded = 1;
        while (smallestUntrackableValue <= highestTrackableValue) {
            if (smallestUntrackableValue > (Long.MAX_VALUE / 2)) {
                bucketsNeeded++;
                break;
            }
            smallestUntrackableValue <<= 1;
            bucketsNeeded++;
        }
        return (bucketsNeeded + 1) * subBucketHalfCount;
    }

    private long lowestEquivalentValue(long value) {
        final int bucketIndex = leadingZeroCountBase - Long.numberOfLeadingZeros(value | subBucketMask);
        return (value >>> bucketIndex) << bucketIndex;
    }

    /**
     * AbstractHistogram.normalizeIndex(): the physical index of a logical index, which is the index itself while the
     * offset is 0; a logical index past the counts fails otherwise.
     */
    private int normalizeIndex(int index, int normalizingIndexOffset, int length) {
        if (normalizingIndexOffset == 0) {
            return index;
        }
        if (index > length || index < 0) {
            throw CairoException.nonCritical().put("index out of covered value range");
        }
        int normalizedIndex = index - normalizingIndexOffset;
        if (normalizedIndex < 0) {
            normalizedIndex += length;
        } else if (normalizedIndex >= length) {
            normalizedIndex -= length;
        }
        return normalizedIndex;
    }

    /**
     * AbstractHistogram.resize() and establishSize(): the counts cover the value, those at and above the physical index
     * of logical 0 move up by the indexes the counts gain, so that each logical index keeps its count.
     */
    private void resize(long newHighestTrackableValue) {
        final int oldLength = length();
        final int oldZeroIndex = normalizeIndex(0, Unsafe.getInt(ptr + OFFSET), oldLength);
        final int newLength = lengthNeeded(newHighestTrackableValue);
        final int countsDelta = newLength - oldLength;
        final long counts = Unsafe.getLong(ptr + SPARSE_COUNTS);
        if (counts == 0) {
            ptr = allocator.realloc(ptr, headerSize + ((long) oldLength << 3), headerSize + ((long) newLength << 3));
            final long flat = ptr + headerSize;
            Vect.memset(flat + ((long) oldLength << 3), (long) countsDelta << 3, 0);
            if (oldZeroIndex != 0) {
                Vect.memmove(flat + ((long) (oldZeroIndex + countsDelta) << 3), flat + ((long) oldZeroIndex << 3), (long) (oldLength - oldZeroIndex) << 3);
                Vect.memset(flat + ((long) oldZeroIndex << 3), (long) countsDelta << 3, 0);
            }
        } else if (oldZeroIndex != 0) {
            final GroupByLongLongHashMap sparse = map.of(counts);
            movedMap.of(0);
            for (int i = 0, n = sparse.capacity(); i < n; i++) {
                final long key = sparse.keyAt(i);
                final long count = sparse.valueAt(i);
                if (key != 0 && count != 0) {
                    final long physicalIndex = key - 1;
                    movedMap.put((physicalIndex < oldZeroIndex ? physicalIndex : physicalIndex + countsDelta) + 1, count);
                }
            }
            sparse.free();
            Unsafe.putLong(ptr + SPARSE_COUNTS, movedMap.ptr());
        }
        Unsafe.putInt(ptr + LENGTH, newLength);
        Unsafe.putLong(ptr + HIGHEST_TRACKABLE_VALUE, newHighestTrackableValue);
    }

    private void setPhysicalCount(int physicalIndex, long count) {
        final long counts = Unsafe.getLong(ptr + SPARSE_COUNTS);
        if (counts == 0) {
            Unsafe.putLong(ptr + headerSize + ((long) physicalIndex << 3), count);
        } else if (count != 0 || map.of(counts).get(physicalIndex + 1L) != 0) {
            if (isSparseKept(counts)) {
                map.put(physicalIndex + 1L, count);
                Unsafe.putLong(ptr + SPARSE_COUNTS, map.ptr());
            } else {
                toFlat(counts);
                setPhysicalCount(physicalIndex, count);
            }
        }
    }

    private void setTrackableValueRange(double lowestValueInAutoRange, double highestValueInAutoRange) {
        Unsafe.putDouble(ptr + LOWEST_VALUE_IN_AUTO_RANGE, lowestValueInAutoRange);
        Unsafe.putDouble(ptr + HIGHEST_VALUE_LIMIT_IN_AUTO_RANGE, highestValueInAutoRange);
        final double integerToDoubleValueConversionRatio = lowestValueInAutoRange / subBucketHalfCount;
        Unsafe.putDouble(ptr + INTEGER_TO_DOUBLE_RATIO, integerToDoubleValueConversionRatio);
        Unsafe.putDouble(ptr + DOUBLE_TO_INTEGER_RATIO, 1.0 / integerToDoubleValueConversionRatio);
    }

    /**
     * DoubleHistogram.shiftCoveredRangeToTheLeft(): the range moves up, and the values right, keeping their double
     * values; a shift that would lose the precision of the lowest values grows the range at its top instead. The range
     * scales by the shift once: legacy's scales a range that moves with its values twice, so that its values read back
     * scaled by the shift, see testAggregateHdrShiftsRangeUpWithItsValues in BatchEngineTest.
     */
    private void shiftCoveredRangeToTheLeft(int numberOfBinaryOrdersOfMagnitude) {
        double newLowestValueInAutoRange = Unsafe.getDouble(ptr + LOWEST_VALUE_IN_AUTO_RANGE);
        double newHighestValueLimitInAutoRange = Unsafe.getDouble(ptr + HIGHEST_VALUE_LIMIT_IN_AUTO_RANGE);
        try {
            final double shiftMultiplier = 1.0 * (1L << numberOfBinaryOrdersOfMagnitude);
            if (getTotalCount() > getCountAtIndex(0)) {
                final String failure = shiftValuesRight(numberOfBinaryOrdersOfMagnitude);
                if (failure != null) {
                    growForShift(numberOfBinaryOrdersOfMagnitude, failure);
                    newLowestValueInAutoRange /= shiftMultiplier;
                }
            }
            newLowestValueInAutoRange *= shiftMultiplier;
            newHighestValueLimitInAutoRange *= shiftMultiplier;
        } finally {
            setTrackableValueRange(newLowestValueInAutoRange, newHighestValueLimitInAutoRange);
        }
    }

    /**
     * DoubleHistogram.shiftCoveredRangeToTheRight(): the range moves down, and the values left; a shift that would
     * overflow the highest value grows the integer range, then shifts.
     */
    private void shiftCoveredRangeToTheRight(int numberOfBinaryOrdersOfMagnitude) {
        double newLowestValueInAutoRange = Unsafe.getDouble(ptr + LOWEST_VALUE_IN_AUTO_RANGE);
        double newHighestValueLimitInAutoRange = Unsafe.getDouble(ptr + HIGHEST_VALUE_LIMIT_IN_AUTO_RANGE);
        try {
            final double shiftMultiplier = 1.0 / (1L << numberOfBinaryOrdersOfMagnitude);
            if (getTotalCount() > getCountAtIndex(0)) {
                final String failure = shiftValuesLeft(numberOfBinaryOrdersOfMagnitude);
                if (failure != null) {
                    growForShift(numberOfBinaryOrdersOfMagnitude, failure);
                    newHighestValueLimitInAutoRange /= shiftMultiplier;
                    final String retryFailure = shiftValuesLeft(numberOfBinaryOrdersOfMagnitude);
                    if (retryFailure != null) {
                        throw CairoException.nonCritical().put(retryFailure);
                    }
                }
            }
            newLowestValueInAutoRange *= shiftMultiplier;
            newHighestValueLimitInAutoRange *= shiftMultiplier;
        } finally {
            setTrackableValueRange(newLowestValueInAutoRange, newHighestValueLimitInAutoRange);
        }
    }

    /**
     * AbstractHistogram.nonConcurrentNormalizingIndexShift(): the logical indexes move by {@code shiftAmount}, and the
     * count of zeros stays at logical 0. The lowest half bucket of a DOUBLE histogram holds no count to move: its
     * lowest value maps to the middle of the counts, and every value recorded maps at or above it.
     */
    private void shiftNormalizingIndex(int shiftAmount, long minNonZeroValueBeforeShift) {
        assert minNonZeroValueBeforeShift >= subBucketHalfCount;
        final long zeroValueCount = getCountAtIndex(0);
        setPhysicalCount(normalizeIndex(0, Unsafe.getInt(ptr + OFFSET), length()), 0);
        Unsafe.putInt(ptr + OFFSET, Unsafe.getInt(ptr + OFFSET) + shiftAmount);
        setPhysicalCount(normalizeIndex(0, Unsafe.getInt(ptr + OFFSET), length()), zeroValueCount);
    }

    /**
     * AbstractHistogram.shiftValuesLeft(): the values double {@code numberOfBinaryOrdersOfMagnitude} times, or the
     * failure of a shift that would overflow the counts.
     */
    private String shiftValuesLeft(int numberOfBinaryOrdersOfMagnitude) {
        assert numberOfBinaryOrdersOfMagnitude > 0;
        if (getTotalCount() == getCountAtIndex(0)) {
            return null;
        }
        final int shiftAmount = numberOfBinaryOrdersOfMagnitude << subBucketHalfCountMagnitude;
        if (countsArrayIndex(getMaxValue()) >= length() - shiftAmount) {
            return SHIFT_OVERFLOW;
        }
        final long maxValueBeforeShift = Unsafe.getLong(ptr + MAX_VALUE);
        final long minNonZeroValueBeforeShift = Unsafe.getLong(ptr + MIN_NON_ZERO_VALUE);
        Unsafe.putLong(ptr + MAX_VALUE, 0);
        Unsafe.putLong(ptr + MIN_NON_ZERO_VALUE, Long.MAX_VALUE);
        shiftNormalizingIndex(shiftAmount, minNonZeroValueBeforeShift);
        updateMinAndMax(maxValueBeforeShift << numberOfBinaryOrdersOfMagnitude);
        if (minNonZeroValueBeforeShift < Long.MAX_VALUE) {
            updateMinAndMax(minNonZeroValueBeforeShift << numberOfBinaryOrdersOfMagnitude);
        }
        return null;
    }

    /**
     * AbstractHistogram.shiftValuesRight(): the values halve {@code numberOfBinaryOrdersOfMagnitude} times, or the
     * failure of a shift that would move a value into the lowest half bucket.
     */
    private String shiftValuesRight(int numberOfBinaryOrdersOfMagnitude) {
        assert numberOfBinaryOrdersOfMagnitude > 0;
        if (getTotalCount() == getCountAtIndex(0)) {
            return null;
        }
        final int shiftAmount = subBucketHalfCount * numberOfBinaryOrdersOfMagnitude;
        if (countsArrayIndex(getMinNonZeroValue()) < shiftAmount + subBucketHalfCount) {
            return SHIFT_UNDERFLOW;
        }
        final long maxValueBeforeShift = Unsafe.getLong(ptr + MAX_VALUE);
        final long minNonZeroValueBeforeShift = Unsafe.getLong(ptr + MIN_NON_ZERO_VALUE);
        Unsafe.putLong(ptr + MAX_VALUE, 0);
        Unsafe.putLong(ptr + MIN_NON_ZERO_VALUE, Long.MAX_VALUE);
        shiftNormalizingIndex(-shiftAmount, minNonZeroValueBeforeShift);
        updateMinAndMax(maxValueBeforeShift >> numberOfBinaryOrdersOfMagnitude);
        if (minNonZeroValueBeforeShift < Long.MAX_VALUE) {
            updateMinAndMax(minNonZeroValueBeforeShift >> numberOfBinaryOrdersOfMagnitude);
        }
        return null;
    }

    /**
     * The logical index at which the sparse counts reach {@code count}, or -1: the entries sort by logical index once
     * for the percentiles of a histogram.
     */
    private int sparseIndexAtCount(long count) {
        if (sortedCount < 0) {
            sortEntries();
        }
        long total = 0;
        for (int i = 0; i < sortedCount; i++) {
            final long entry = sorted + ((long) i << 4);
            total += Unsafe.getLong(entry + Long.BYTES);
            if (total >= count) {
                return (int) Unsafe.getLong(entry);
            }
        }
        return -1;
    }

    private void sortEntries() {
        final GroupByLongLongHashMap counts = map.of(Unsafe.getLong(ptr + SPARSE_COUNTS));
        final long entryCount = counts.size();
        if (sortedCapacity < entryCount) {
            final long newCapacity = Math.max(entryCount, sortedCapacity << 1);
            sorted = sorted == 0 ? allocator.malloc(newCapacity << 4) : allocator.realloc(sorted, sortedCapacity << 4, newCapacity << 4);
            sortedCapacity = newCapacity;
        }
        final int length = length();
        final int zeroIndex = normalizeIndex(0, Unsafe.getInt(ptr + OFFSET), length);
        int n = 0;
        for (int i = 0, slots = counts.capacity(); i < slots; i++) {
            final long key = counts.keyAt(i);
            final long count = counts.valueAt(i);
            if (key != 0 && count != 0) {
                int logicalIndex = (int) (key - 1) - zeroIndex;
                if (logicalIndex < 0) {
                    logicalIndex += length;
                }
                final long entry = sorted + ((long) n++ << 4);
                Unsafe.putLong(entry, logicalIndex);
                Unsafe.putLong(entry + Long.BYTES, count);
            }
        }
        Vect.sortLongIndexAscInPlace(sorted, n);
        sortedCount = n;
    }

    private void toFlat(long counts) {
        final int length = length();
        final long flat = allocator.malloc(headerSize + ((long) length << 3));
        Vect.memcpy(flat, ptr, headerSize);
        Vect.memset(flat + headerSize, (long) length << 3, 0);
        final GroupByLongLongHashMap sparse = map.of(counts);
        for (int i = 0, n = sparse.capacity(); i < n; i++) {
            final long key = sparse.keyAt(i);
            if (key != 0) {
                Unsafe.putLong(flat + headerSize + ((key - 1) << 3), sparse.valueAt(i));
            }
        }
        Unsafe.putLong(flat + SPARSE_COUNTS, 0);
        sparse.free();
        allocator.free(ptr, headerSize);
        ptr = flat;
    }

    private void updateMinAndMax(long value) {
        if (value > Unsafe.getLong(ptr + MAX_VALUE)) {
            Unsafe.putLong(ptr + MAX_VALUE, value);
        }
        if (value > 0 && value < Unsafe.getLong(ptr + MIN_NON_ZERO_VALUE)) {
            Unsafe.putLong(ptr + MIN_NON_ZERO_VALUE, value);
        }
    }

    private long valueFromIndex(int index) {
        int bucketIndex = (index >> subBucketHalfCountMagnitude) - 1;
        int subBucketIndex = (index & (subBucketHalfCount - 1)) + subBucketHalfCount;
        if (bucketIndex < 0) {
            subBucketIndex -= subBucketHalfCount;
            bucketIndex = 0;
        }
        return ((long) subBucketIndex) << bucketIndex;
    }
}
