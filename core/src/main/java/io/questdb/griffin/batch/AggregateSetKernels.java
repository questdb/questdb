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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByCharSequenceLongHashMap;
import io.questdb.griffin.engine.groupby.GroupByCharSink;
import io.questdb.griffin.engine.groupby.GroupByIntHashSet;
import io.questdb.griffin.engine.groupby.GroupByLong128HashSet;
import io.questdb.griffin.engine.groupby.GroupByLong256HashSet;
import io.questdb.griffin.engine.groupby.GroupByLongHashSet;
import io.questdb.griffin.engine.groupby.GroupByLongLongHashMap;
import io.questdb.griffin.engine.groupby.GroupByUtf8SequenceLongHashMap;
import io.questdb.griffin.engine.groupby.GroupByUtf8Sink;
import io.questdb.griffin.engine.groupby.hyperloglog.HyperLogLog;
import io.questdb.std.Chars;
import io.questdb.std.Hash;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import io.questdb.std.str.DirectString;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8SplitString;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.Nullable;

/**
 * The hand-written kernels of the families whose state grows with the values of a group: count_distinct() over fixed
 * types and text, approx_count_distinct(), mode(), string_distinct_agg() and min()/max() over text. Each kernel works
 * the legacy function's flyweights over the {@link StateHeap} of its aggregation, so a group's record holds only the
 * fixed part of its state and pointers into the heap, and a value is copied into the heap only when it joins a set or
 * becomes a group's result, never per row onto the Java heap. The flyweights take the legacy function's initial
 * capacity and load factor, so a hash layout that decides a tie, such as mode()'s, is legacy's.
 * <p>
 * A record of a kernel of variable-size state is zero for a group that no value reached, the empty state of every such
 * family, and a group starts empty and adds its first row as any other, see {@link AggregateKernel#isStartedEmpty()}.
 * A kernel reads a STRING or a VARCHAR argument with {@link AggregateArguments#stringAt} or
 * {@link AggregateArguments#varcharAt}.
 */
final class AggregateSetKernels {
    // the initial capacity of legacy's mode() maps
    private static final int MODE_CAPACITY = 4;

    private AggregateSetKernels() {
    }

    static AggregateKernel approxCountDistinct(int argumentType, int precision, StateHeap heap) {
        return switch (ColumnType.tagOf(argumentType)) {
            case ColumnType.INT -> new ApproxCountDistinctInt(argumentType, Numbers.INT_NULL, precision, heap);
            case ColumnType.IPv4 -> new ApproxCountDistinctInt(argumentType, Numbers.IPv4_NULL, precision, heap);
            case ColumnType.SYMBOL -> new ApproxCountDistinctInt(argumentType, SymbolTable.VALUE_IS_NULL, precision, heap);
            case ColumnType.LONG -> new ApproxCountDistinctLong(precision, heap);
            default -> throw unreachable("approx_count_distinct", argumentType);
        };
    }

    static AggregateKernel countDistinct(int argumentType, CairoConfiguration configuration, StateHeap heap) {
        final int capacity = configuration.getCountDistinctCapacity();
        final double loadFactor = configuration.getCountDistinctLoadFactor();
        return switch (ColumnType.tagOf(argumentType)) {
            case ColumnType.BOOLEAN -> CountDistinctBoolean.INSTANCE;
            case ColumnType.INT -> new CountDistinctInt(argumentType, Numbers.INT_NULL, capacity, loadFactor, heap);
            // IPv4's NULL is 0, which the set takes as its empty slot, as legacy's does
            case ColumnType.IPv4 -> new CountDistinctInt(argumentType, Numbers.IPv4_NULL, capacity, loadFactor, heap);
            case ColumnType.SYMBOL -> new CountDistinctInt(argumentType, SymbolTable.VALUE_IS_NULL, capacity, loadFactor, heap);
            case ColumnType.LONG -> new CountDistinctLong(capacity, loadFactor, heap);
            case ColumnType.UUID -> new CountDistinctUuid(capacity, loadFactor, heap);
            case ColumnType.LONG256 -> new CountDistinctLong256(capacity, loadFactor, heap);
            case ColumnType.STRING -> new CountDistinctString(capacity, loadFactor, heap);
            case ColumnType.VARCHAR -> new CountDistinctVarchar(capacity, loadFactor, heap);
            default -> throw unreachable("count_distinct", argumentType);
        };
    }

    static AggregateKernel maxText(int argumentType, StateHeap heap) {
        return ColumnType.tagOf(argumentType) == ColumnType.STRING ? new MinMaxString(true, heap) : new MinMaxVarchar(true, heap);
    }

    static AggregateKernel minText(int argumentType, StateHeap heap) {
        return ColumnType.tagOf(argumentType) == ColumnType.STRING ? new MinMaxString(false, heap) : new MinMaxVarchar(false, heap);
    }

    static AggregateKernel mode(int argumentType, CairoConfiguration configuration, StateHeap heap) {
        final double loadFactor = configuration.getSqlFastMapLoadFactor();
        return switch (ColumnType.tagOf(argumentType)) {
            case ColumnType.BOOLEAN -> ModeBoolean.INSTANCE;
            case ColumnType.DOUBLE -> new ModeDouble(loadFactor, heap);
            case ColumnType.LONG -> new ModeLong(loadFactor, heap);
            case ColumnType.SYMBOL -> new ModeSymbol(loadFactor, heap);
            case ColumnType.STRING -> new ModeString(loadFactor, heap);
            case ColumnType.VARCHAR -> new ModeVarchar(loadFactor, heap);
            default -> throw unreachable("mode", argumentType);
        };
    }

    static AggregateKernel stringDistinctAgg(int argumentType, char delimiter, CairoConfiguration configuration, StateHeap heap) {
        final int capacity = configuration.getCountDistinctCapacity();
        final double loadFactor = configuration.getCountDistinctLoadFactor();
        return switch (ColumnType.tagOf(argumentType)) {
            case ColumnType.STRING -> new StringDistinctAggString(delimiter, capacity, loadFactor, heap);
            case ColumnType.SYMBOL -> new StringDistinctAggSymbol(delimiter, capacity, loadFactor, heap);
            case ColumnType.VARCHAR -> new StringDistinctAggVarchar(delimiter, capacity, loadFactor, heap);
            default -> throw unreachable("string_distinct_agg", argumentType);
        };
    }

    private static void finishCounts(long states, long offset, int count, long output) {
        for (int i = 0; i < count; i++) {
            Unsafe.putLong(output + ((long) i << 3), Unsafe.getLong(Unsafe.getLong(states + ((long) i << 3)) + offset));
        }
    }

    /**
     * Merges the sketches of the groups that {@code sources} lists into those of {@code destinations}, as legacy's
     * approx_count_distinct() merges: a group without a sketch takes the other's.
     */
    private static void mergeSketches(HyperLogLog hllA, HyperLogLog hllB, long destinations, long sources, long offset, int count) {
        for (int i = 0; i < count; i++) {
            final long destination = Unsafe.getLong(destinations + ((long) i << 3)) + offset;
            final long sourcePtr = Unsafe.getLong(Unsafe.getLong(sources + ((long) i << 3)) + offset);
            if (sourcePtr == 0) {
                continue;
            }
            final long destinationPtr = Unsafe.getLong(destination);
            Unsafe.putLong(destination, destinationPtr == 0 ? sourcePtr : HyperLogLog.merge(hllA.of(destinationPtr), hllB.of(sourcePtr)));
        }
    }

    /**
     * The first key of the highest count in the slot order of {@code map}, as legacy's mode() reads its map, or NULL.
     */
    private static long modeKey(GroupByLongLongHashMap map) {
        long modeKey = Numbers.LONG_NULL;
        long modeCount = -1;
        for (int i = 0, n = map.capacity(); i < n; i++) {
            final long key = map.keyAt(i);
            if (key != Numbers.LONG_NULL) {
                final long count = map.valueAt(i);
                if (count > modeCount) {
                    modeKey = key;
                    modeCount = count;
                }
            }
        }
        return modeKey;
    }

    /**
     * The address of the first key of the highest count in the slot order of {@code map}, see
     * {@link #modeKey(GroupByLongLongHashMap)}.
     */
    private static long modeKey(GroupByCharSequenceLongHashMap map) {
        long modeKey = Numbers.LONG_NULL;
        long modeCount = -1;
        for (int i = 0, n = map.capacity(); i < n; i++) {
            final long key = map.keyAt(i);
            if (key != Numbers.LONG_NULL) {
                final long count = map.valueAt(i);
                if (count > modeCount) {
                    modeKey = key;
                    modeCount = count;
                }
            }
        }
        return modeKey;
    }

    /**
     * The address of the first key of the highest count in the slot order of {@code map}, see
     * {@link #modeKey(GroupByLongLongHashMap)}.
     */
    private static long modeKey(GroupByUtf8SequenceLongHashMap map) {
        long modeKey = Numbers.LONG_NULL;
        long modeCount = -1;
        for (int i = 0, n = map.capacity(); i < n; i++) {
            final long key = map.keyAt(i);
            if (key != Numbers.LONG_NULL) {
                final long count = map.valueAt(i);
                if (count > modeCount) {
                    modeKey = key;
                    modeCount = count;
                }
            }
        }
        return modeKey;
    }

    private static GroupByLongLongHashMap modeMap(double loadFactor, GroupByAllocator allocator) {
        final GroupByLongLongHashMap map = new GroupByLongLongHashMap(MODE_CAPACITY, loadFactor, Numbers.LONG_NULL, Numbers.LONG_NULL);
        map.setAllocator(allocator);
        return map;
    }

    private static void putSet(long state, long count, long ptr) {
        Unsafe.putLong(state, count);
        Unsafe.putLong(state + Long.BYTES, ptr);
    }

    private static AssertionError unreachable(String family, int argumentType) {
        return new AssertionError("no signature of " + family + " accepts " + ColumnType.nameOf(argumentType));
    }

    /**
     * A kernel whose state is zero for a group without heap state, and whose groups start empty.
     */
    abstract static class HeapKernel implements AggregateKernel {
        private final int argumentType;
        private final int resultType;
        private final int stateSize;

        HeapKernel(int argumentType, int resultType, int stateSize) {
            assert (stateSize & 7) == 0;
            this.argumentType = argumentType;
            this.resultType = resultType;
            this.stateSize = stateSize;
        }

        @Override
        public void addRows(long state, long rows) {
            throw new UnsupportedOperationException(getClass().getSimpleName() + " reads its argument");
        }

        @Override
        public int argumentType() {
            return argumentType;
        }

        @Override
        public void empty(long state) {
            for (int i = 0; i < stateSize; i += Long.BYTES) {
                Unsafe.putLong(state + i, 0);
            }
        }

        @Override
        public void first(long states, long offset, long values, long rows, int count) {
            for (int i = 0; i < count; i++) {
                empty(Unsafe.getLong(states + ((long) Unsafe.getInt(rows + ((long) i << 2)) << 3)) + offset);
            }
        }

        @Override
        public boolean isStartedEmpty() {
            return true;
        }

        /**
         * A family whose partial states merge by no rule, see {@link BatchAggregateCompiler.MergeRule}, runs on one
         * driver, and merges none.
         */
        @Override
        public void merge(long destinations, long sources, long offset, int count) {
            throw new UnsupportedOperationException(getClass().getSimpleName() + " merges no partial states");
        }

        @Override
        public int resultType() {
            return resultType;
        }

        @Override
        public int stateSize() {
            return stateSize;
        }
    }

    /**
     * A kernel whose result is a text, which it appends to the output buffer value by value.
     */
    abstract static class TextResultKernel extends HeapKernel {
        TextResultKernel(int argumentType, int resultType, int stateSize) {
            super(argumentType, resultType, stateSize);
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            throw new UnsupportedOperationException(getClass().getSimpleName() + " appends its text results to a buffer");
        }
    }

    /**
     * approx_count_distinct() of an INT, an IPv4 or the keys of a SYMBOL: the address of the group's HyperLogLog, zero
     * before a value other than NULL reached the group.
     */
    private static final class ApproxCountDistinctInt extends HeapKernel {
        private final HyperLogLog hllA;
        private final HyperLogLog hllB;
        private final int nullValue;

        ApproxCountDistinctInt(int argumentType, int nullValue, int precision, StateHeap heap) {
            super(argumentType, ColumnType.LONG, Long.BYTES);
            this.nullValue = nullValue;
            hllA = new HyperLogLog(precision);
            hllB = new HyperLogLog(precision);
            hllA.setAllocator(heap.allocator());
            hllB.setAllocator(heap.allocator());
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                final long ptr = Unsafe.getLong(Unsafe.getLong(states + ((long) i << 3)) + offset);
                Unsafe.putLong(output + ((long) i << 3), ptr == 0 ? 0 : hllA.of(ptr).computeCardinality());
            }
        }

        @Override
        public int mapValueSize() {
            // the cached estimate, the sketch's address and the flag of a value a fill wrote
            return 2 * Long.BYTES + Byte.BYTES;
        }

        @Override
        public void merge(long destinations, long sources, long offset, int count) {
            mergeSketches(hllA, hllB, destinations, sources, offset, count);
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                add(Unsafe.getLong(states + ((long) row << 3)) + offset, Unsafe.getInt(values + ((long) row << 2)));
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                add(state, Unsafe.getInt(values + ((long) row << 2)));
            }
        }

        private void add(long state, int value) {
            if (value != nullValue) {
                hllA.of(Unsafe.getLong(state)).addAndComputeCardinalityFast(Hash.murmur3ToLong(value));
                Unsafe.putLong(state, hllA.ptr());
            }
        }
    }

    /**
     * approx_count_distinct() of a LONG, see {@link ApproxCountDistinctInt}.
     */
    private static final class ApproxCountDistinctLong extends HeapKernel {
        private final HyperLogLog hllA;
        private final HyperLogLog hllB;

        ApproxCountDistinctLong(int precision, StateHeap heap) {
            super(ColumnType.LONG, ColumnType.LONG, Long.BYTES);
            hllA = new HyperLogLog(precision);
            hllB = new HyperLogLog(precision);
            hllA.setAllocator(heap.allocator());
            hllB.setAllocator(heap.allocator());
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                final long ptr = Unsafe.getLong(Unsafe.getLong(states + ((long) i << 3)) + offset);
                Unsafe.putLong(output + ((long) i << 3), ptr == 0 ? 0 : hllA.of(ptr).computeCardinality());
            }
        }

        @Override
        public int mapValueSize() {
            return 2 * Long.BYTES + Byte.BYTES;
        }

        @Override
        public void merge(long destinations, long sources, long offset, int count) {
            mergeSketches(hllA, hllB, destinations, sources, offset, count);
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                add(Unsafe.getLong(states + ((long) row << 3)) + offset, Unsafe.getLong(values + ((long) row << 3)));
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                add(state, Unsafe.getLong(values + ((long) row << 3)));
            }
        }

        private void add(long state, long value) {
            if (value != Numbers.LONG_NULL) {
                hllA.of(Unsafe.getLong(state)).addAndComputeCardinalityFast(Hash.murmur3ToLong(value));
                Unsafe.putLong(state, hllA.ptr());
            }
        }
    }

    /**
     * count_distinct() of a BOOLEAN: a two-bit mask in one long, bit 0 for false and bit 1 for true, zero before any
     * row reached the group; the result is the mask's bit count. Legacy keeps count and one bitset word (two longs).
     */
    private static final class CountDistinctBoolean implements AggregateKernel {
        static final CountDistinctBoolean INSTANCE = new CountDistinctBoolean();

        @Override
        public void addRows(long state, long rows) {
            throw new UnsupportedOperationException("CountDistinctBoolean reads its argument");
        }

        @Override
        public int argumentType() {
            return ColumnType.BOOLEAN;
        }

        @Override
        public void empty(long state) {
            Unsafe.putLong(state, 0);
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                Unsafe.putLong(output + ((long) i << 3), Long.bitCount(Unsafe.getLong(Unsafe.getLong(states + ((long) i << 3)) + offset)));
            }
        }

        @Override
        public void first(long states, long offset, long values, long rows, int count) {
            for (int i = 0; i < count; i++) {
                final int row = Unsafe.getInt(rows + ((long) i << 2));
                Unsafe.putLong(Unsafe.getLong(states + ((long) row << 3)) + offset, Unsafe.getByte(values + row) != 0 ? 2L : 1L);
            }
        }

        @Override
        public int mapValueSize() {
            return 2 * Long.BYTES;
        }

        @Override
        public void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                final long destination = Unsafe.getLong(destinations + ((long) i << 3)) + offset;
                final long source = Unsafe.getLong(Unsafe.getLong(sources + ((long) i << 3)) + offset);
                Unsafe.putLong(destination, Unsafe.getLong(destination) | source);
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                final long state = Unsafe.getLong(states + ((long) row << 3)) + offset;
                Unsafe.putLong(state, Unsafe.getLong(state) | (Unsafe.getByte(values + row) != 0 ? 2L : 1L));
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            long mask = Unsafe.getLong(state);
            for (int row = lo; row < hi; row++) {
                mask |= Unsafe.getByte(values + row) != 0 ? 2L : 1L;
            }
            Unsafe.putLong(state, mask);
        }

        @Override
        public int resultType() {
            return ColumnType.LONG;
        }

        @Override
        public int stateSize() {
            return Long.BYTES;
        }
    }

    /**
     * count_distinct() of an INT, an IPv4 or the keys of a SYMBOL: the count of distinct values, then the only value
     * inline while the count is 1, else the address of the group's set, as legacy lays them out.
     */
    private static final class CountDistinctInt extends HeapKernel {
        private final int nullValue;
        private final GroupByIntHashSet setA;
        private final GroupByIntHashSet setB;
        private long cardinality;

        CountDistinctInt(int argumentType, int nullValue, int capacity, double loadFactor, StateHeap heap) {
            super(argumentType, ColumnType.LONG, 2 * Long.BYTES);
            this.nullValue = nullValue;
            setA = new GroupByIntHashSet(capacity, loadFactor, nullValue);
            setB = new GroupByIntHashSet(capacity, loadFactor, nullValue);
            setA.setAllocator(heap.allocator());
            setB.setAllocator(heap.allocator());
        }

        @Override
        public long cardinality() {
            return cardinality;
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            finishCounts(states, offset, count, output);
        }

        @Override
        public void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                final long destination = Unsafe.getLong(destinations + ((long) i << 3)) + offset;
                final long source = Unsafe.getLong(sources + ((long) i << 3)) + offset;
                final long sourceCount = Unsafe.getLong(source);
                if (sourceCount == 0) {
                    continue;
                }
                final long destinationCount = Unsafe.getLong(destination);
                if (destinationCount == 0) {
                    Unsafe.putLong(destination, sourceCount);
                    Unsafe.putLong(destination + Long.BYTES, Unsafe.getLong(source + Long.BYTES));
                } else if (sourceCount == 1) {
                    final int sourceValue = (int) Unsafe.getLong(source + Long.BYTES);
                    if (destinationCount == 1) {
                        final int destinationValue = (int) Unsafe.getLong(destination + Long.BYTES);
                        if (destinationValue != sourceValue) {
                            setA.of(0).add(sourceValue);
                            setA.add(destinationValue);
                            putSet(destination, setA.size(), setA.ptr());
                        }
                    } else {
                        setA.of(Unsafe.getLong(destination + Long.BYTES)).add(sourceValue);
                        putSet(destination, setA.size(), setA.ptr());
                    }
                } else if (destinationCount == 1) {
                    setA.of(Unsafe.getLong(source + Long.BYTES)).add((int) Unsafe.getLong(destination + Long.BYTES));
                    putSet(destination, setA.size(), setA.ptr());
                } else {
                    setA.of(Unsafe.getLong(destination + Long.BYTES));
                    setB.of(Unsafe.getLong(source + Long.BYTES));
                    if (setA.size() > (setB.size() >>> 1)) {
                        setA.merge(setB);
                        putSet(destination, setA.size(), setA.ptr());
                    } else {
                        // the smaller set merges into the larger one
                        setB.merge(setA);
                        putSet(destination, setB.size(), setB.ptr());
                    }
                }
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                add(Unsafe.getLong(states + ((long) row << 3)) + offset, Unsafe.getInt(values + ((long) row << 2)));
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                add(state, Unsafe.getInt(values + ((long) row << 2)));
            }
        }

        private void add(long state, int value) {
            if (value == nullValue) {
                return;
            }
            final long count = Unsafe.getLong(state);
            if (count == 0) {
                Unsafe.putLong(state, 1);
                Unsafe.putLong(state + Long.BYTES, value);
                cardinality++;
            } else if (count == 1) {
                final int inlined = (int) Unsafe.getLong(state + Long.BYTES);
                if (value != inlined) {
                    setA.of(0).add(value);
                    setA.add(inlined);
                    putSet(state, 2, setA.ptr());
                    cardinality++;
                }
            } else {
                final long index = setA.of(Unsafe.getLong(state + Long.BYTES)).keyIndex(value);
                if (index >= 0) {
                    setA.addAt(index, value);
                    putSet(state, count + 1, setA.ptr());
                    cardinality++;
                }
            }
        }
    }

    /**
     * count_distinct() of a LONG, see {@link CountDistinctInt}.
     */
    private static final class CountDistinctLong extends HeapKernel {
        private final GroupByLongHashSet setA;
        private final GroupByLongHashSet setB;
        private long cardinality;

        CountDistinctLong(int capacity, double loadFactor, StateHeap heap) {
            super(ColumnType.LONG, ColumnType.LONG, 2 * Long.BYTES);
            setA = new GroupByLongHashSet(capacity, loadFactor, Numbers.LONG_NULL);
            setB = new GroupByLongHashSet(capacity, loadFactor, Numbers.LONG_NULL);
            setA.setAllocator(heap.allocator());
            setB.setAllocator(heap.allocator());
        }

        @Override
        public long cardinality() {
            return cardinality;
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            finishCounts(states, offset, count, output);
        }

        @Override
        public void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                final long destination = Unsafe.getLong(destinations + ((long) i << 3)) + offset;
                final long source = Unsafe.getLong(sources + ((long) i << 3)) + offset;
                final long sourceCount = Unsafe.getLong(source);
                if (sourceCount == 0) {
                    continue;
                }
                final long destinationCount = Unsafe.getLong(destination);
                if (destinationCount == 0) {
                    Unsafe.putLong(destination, sourceCount);
                    Unsafe.putLong(destination + Long.BYTES, Unsafe.getLong(source + Long.BYTES));
                } else if (sourceCount == 1) {
                    final long sourceValue = Unsafe.getLong(source + Long.BYTES);
                    if (destinationCount == 1) {
                        final long destinationValue = Unsafe.getLong(destination + Long.BYTES);
                        if (destinationValue != sourceValue) {
                            setA.of(0).add(sourceValue);
                            setA.add(destinationValue);
                            putSet(destination, setA.size(), setA.ptr());
                        }
                    } else {
                        setA.of(Unsafe.getLong(destination + Long.BYTES)).add(sourceValue);
                        putSet(destination, setA.size(), setA.ptr());
                    }
                } else if (destinationCount == 1) {
                    setA.of(Unsafe.getLong(source + Long.BYTES)).add(Unsafe.getLong(destination + Long.BYTES));
                    putSet(destination, setA.size(), setA.ptr());
                } else {
                    setA.of(Unsafe.getLong(destination + Long.BYTES));
                    setB.of(Unsafe.getLong(source + Long.BYTES));
                    if (setA.size() > (setB.size() >>> 1)) {
                        setA.merge(setB);
                        putSet(destination, setA.size(), setA.ptr());
                    } else {
                        setB.merge(setA);
                        putSet(destination, setB.size(), setB.ptr());
                    }
                }
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                add(Unsafe.getLong(states + ((long) row << 3)) + offset, Unsafe.getLong(values + ((long) row << 3)));
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                add(state, Unsafe.getLong(values + ((long) row << 3)));
            }
        }

        private void add(long state, long value) {
            if (value == Numbers.LONG_NULL) {
                return;
            }
            final long count = Unsafe.getLong(state);
            if (count == 0) {
                Unsafe.putLong(state, 1);
                Unsafe.putLong(state + Long.BYTES, value);
                cardinality++;
            } else if (count == 1) {
                final long inlined = Unsafe.getLong(state + Long.BYTES);
                if (value != inlined) {
                    setA.of(0).add(value);
                    setA.add(inlined);
                    putSet(state, 2, setA.ptr());
                    cardinality++;
                }
            } else {
                final long index = setA.of(Unsafe.getLong(state + Long.BYTES)).keyIndex(value);
                if (index >= 0) {
                    setA.addAt(index, value);
                    putSet(state, count + 1, setA.ptr());
                    cardinality++;
                }
            }
        }
    }

    /**
     * count_distinct() of a LONG256: the count of distinct values and the address of the group's set. A value is NULL
     * when its four words are NULL.
     */
    private static final class CountDistinctLong256 extends HeapKernel {
        private final GroupByLong256HashSet setA;
        private final GroupByLong256HashSet setB;
        private long cardinality;

        CountDistinctLong256(int capacity, double loadFactor, StateHeap heap) {
            super(ColumnType.LONG256, ColumnType.LONG, 2 * Long.BYTES);
            setA = new GroupByLong256HashSet(capacity, loadFactor, Numbers.LONG_NULL);
            setB = new GroupByLong256HashSet(capacity, loadFactor, Numbers.LONG_NULL);
            setA.setAllocator(heap.allocator());
            setB.setAllocator(heap.allocator());
        }

        @Override
        public long cardinality() {
            return cardinality;
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            finishCounts(states, offset, count, output);
        }

        @Override
        public void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                final long destination = Unsafe.getLong(destinations + ((long) i << 3)) + offset;
                final long source = Unsafe.getLong(sources + ((long) i << 3)) + offset;
                final long sourceCount = Unsafe.getLong(source);
                if (sourceCount == 0) {
                    continue;
                }
                if (Unsafe.getLong(destination) == 0) {
                    Unsafe.putLong(destination, sourceCount);
                    Unsafe.putLong(destination + Long.BYTES, Unsafe.getLong(source + Long.BYTES));
                    continue;
                }
                setA.of(Unsafe.getLong(destination + Long.BYTES));
                setB.of(Unsafe.getLong(source + Long.BYTES));
                if (setA.size() > (setB.size() >>> 1)) {
                    setA.merge(setB);
                    putSet(destination, setA.size(), setA.ptr());
                } else {
                    setB.merge(setA);
                    putSet(destination, setB.size(), setB.ptr());
                }
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                add(Unsafe.getLong(states + ((long) row << 3)) + offset, values + ((long) row << 5));
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                add(state, values + ((long) row << 5));
            }
        }

        private void add(long state, long value) {
            final long l0 = Unsafe.getLong(value);
            final long l1 = Unsafe.getLong(value + Long.BYTES);
            final long l2 = Unsafe.getLong(value + 2 * Long.BYTES);
            final long l3 = Unsafe.getLong(value + 3 * Long.BYTES);
            if (l0 == Numbers.LONG_NULL && l1 == Numbers.LONG_NULL && l2 == Numbers.LONG_NULL && l3 == Numbers.LONG_NULL) {
                return;
            }
            final long index = setA.of(Unsafe.getLong(state + Long.BYTES)).keyIndex(l0, l1, l2, l3);
            if (index >= 0) {
                setA.addAt(index, l0, l1, l2, l3);
                putSet(state, Unsafe.getLong(state) + 1, setA.ptr());
                cardinality++;
            }
        }
    }

    /**
     * count_distinct() of a STRING: the address of the group's set of values, zero before a value other than NULL
     * reached the group, whose size is the count. Legacy's map value holds a count and the index of a set of its own.
     */
    private static final class CountDistinctString extends HeapKernel {
        private final GroupByCharSequenceLongHashMap set;
        private final DirectString value = new DirectString();

        CountDistinctString(int capacity, double loadFactor, StateHeap heap) {
            super(ColumnType.STRING, ColumnType.LONG, Long.BYTES);
            set = new GroupByCharSequenceLongHashMap(capacity, loadFactor, 0, 0);
            set.setAllocator(heap.allocator());
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                final long ptr = Unsafe.getLong(Unsafe.getLong(states + ((long) i << 3)) + offset);
                Unsafe.putLong(output + ((long) i << 3), ptr == 0 ? 0 : set.of(ptr).size());
            }
        }

        @Override
        public int mapValueSize() {
            return Long.BYTES + Integer.BYTES;
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                add(Unsafe.getLong(states + ((long) row << 3)) + offset, AggregateArguments.stringAt(values, row, value));
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                add(state, AggregateArguments.stringAt(values, row, value));
            }
        }

        private void add(long state, @Nullable CharSequence value) {
            if (value != null) {
                set.of(Unsafe.getLong(state)).put(value, 0);
                Unsafe.putLong(state, set.ptr());
            }
        }
    }

    /**
     * count_distinct() of a UUID: the count of distinct values and the address of the group's set. A value is NULL
     * when both its halves are NULL.
     */
    private static final class CountDistinctUuid extends HeapKernel {
        private final GroupByLong128HashSet setA;
        private final GroupByLong128HashSet setB;
        private long cardinality;

        CountDistinctUuid(int capacity, double loadFactor, StateHeap heap) {
            super(ColumnType.UUID, ColumnType.LONG, 2 * Long.BYTES);
            setA = new GroupByLong128HashSet(capacity, loadFactor, Numbers.LONG_NULL);
            setB = new GroupByLong128HashSet(capacity, loadFactor, Numbers.LONG_NULL);
            setA.setAllocator(heap.allocator());
            setB.setAllocator(heap.allocator());
        }

        @Override
        public long cardinality() {
            return cardinality;
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            finishCounts(states, offset, count, output);
        }

        @Override
        public void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                final long destination = Unsafe.getLong(destinations + ((long) i << 3)) + offset;
                final long source = Unsafe.getLong(sources + ((long) i << 3)) + offset;
                final long sourceCount = Unsafe.getLong(source);
                if (sourceCount == 0) {
                    continue;
                }
                if (Unsafe.getLong(destination) == 0) {
                    Unsafe.putLong(destination, sourceCount);
                    Unsafe.putLong(destination + Long.BYTES, Unsafe.getLong(source + Long.BYTES));
                    continue;
                }
                setA.of(Unsafe.getLong(destination + Long.BYTES));
                setB.of(Unsafe.getLong(source + Long.BYTES));
                if (setA.size() > (setB.size() >>> 1)) {
                    setA.merge(setB);
                    putSet(destination, setA.size(), setA.ptr());
                } else {
                    setB.merge(setA);
                    putSet(destination, setB.size(), setB.ptr());
                }
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                final long value = values + ((long) row << 4);
                add(Unsafe.getLong(states + ((long) row << 3)) + offset, Unsafe.getLong(value), Unsafe.getLong(value + Long.BYTES));
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                final long value = values + ((long) row << 4);
                add(state, Unsafe.getLong(value), Unsafe.getLong(value + Long.BYTES));
            }
        }

        private void add(long state, long lo, long hi) {
            if (lo == Numbers.LONG_NULL && hi == Numbers.LONG_NULL) {
                return;
            }
            final long index = setA.of(Unsafe.getLong(state + Long.BYTES)).keyIndex(lo, hi);
            if (index >= 0) {
                setA.addAt(index, lo, hi);
                putSet(state, Unsafe.getLong(state) + 1, setA.ptr());
                cardinality++;
            }
        }
    }

    /**
     * count_distinct() of a VARCHAR, see {@link CountDistinctString}.
     */
    private static final class CountDistinctVarchar extends HeapKernel {
        private final GroupByUtf8SequenceLongHashMap set;
        private final Utf8SplitString value = new Utf8SplitString();

        CountDistinctVarchar(int capacity, double loadFactor, StateHeap heap) {
            super(ColumnType.VARCHAR, ColumnType.LONG, Long.BYTES);
            set = new GroupByUtf8SequenceLongHashMap(capacity, loadFactor, 0, 0);
            set.setAllocator(heap.allocator());
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                final long ptr = Unsafe.getLong(Unsafe.getLong(states + ((long) i << 3)) + offset);
                Unsafe.putLong(output + ((long) i << 3), ptr == 0 ? 0 : set.of(ptr).size());
            }
        }

        @Override
        public int mapValueSize() {
            return Long.BYTES + Integer.BYTES;
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                add(Unsafe.getLong(states + ((long) row << 3)) + offset, AggregateArguments.varcharAt(values, row, value));
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                add(state, AggregateArguments.varcharAt(values, row, value));
            }
        }

        private void add(long state, @Nullable Utf8Sequence value) {
            if (value != null) {
                set.of(Unsafe.getLong(state)).put(value, 0);
                Unsafe.putLong(state, set.ptr());
            }
        }
    }

    /**
     * min() or max() of a STRING: the address of the group's copy of its extreme value, zero before a value other than
     * NULL reached the group. A merge takes the other group's copy.
     */
    private static final class MinMaxString extends TextResultKernel {
        private final boolean isMax;
        private final GroupByCharSink sinkA = new GroupByCharSink();
        private final GroupByCharSink sinkB = new GroupByCharSink();
        private final DirectString value = new DirectString();

        MinMaxString(boolean isMax, StateHeap heap) {
            super(ColumnType.STRING, ColumnType.STRING, Long.BYTES);
            this.isMax = isMax;
            sinkA.setAllocator(heap.allocator());
            sinkB.setAllocator(heap.allocator());
        }

        @Override
        public void finish(long states, long offset, int count, ColumnBuffer output) {
            for (int i = 0; i < count; i++) {
                final long ptr = Unsafe.getLong(Unsafe.getLong(states + ((long) i << 3)) + offset);
                output.appendStr(ptr == 0 ? null : sinkA.of(ptr));
            }
        }

        @Override
        public void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                final long destination = Unsafe.getLong(destinations + ((long) i << 3)) + offset;
                final long sourcePtr = Unsafe.getLong(Unsafe.getLong(sources + ((long) i << 3)) + offset);
                if (sourcePtr == 0) {
                    continue;
                }
                final long destinationPtr = Unsafe.getLong(destination);
                if (destinationPtr == 0 || isReplacedBy(Chars.compare(sinkA.of(destinationPtr), sinkB.of(sourcePtr)))) {
                    Unsafe.putLong(destination, sourcePtr);
                }
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                add(Unsafe.getLong(states + ((long) row << 3)) + offset, AggregateArguments.stringAt(values, row, value));
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                add(state, AggregateArguments.stringAt(values, row, value));
            }
        }

        private void add(long state, @Nullable CharSequence value) {
            if (value == null) {
                return;
            }
            final long ptr = Unsafe.getLong(state);
            if (ptr == 0) {
                sinkA.of(0).put(value);
                Unsafe.putLong(state, sinkA.ptr());
            } else if (isReplacedBy(Chars.compare(sinkA.of(ptr), value))) {
                sinkA.clear();
                sinkA.put(value);
                Unsafe.putLong(state, sinkA.ptr());
            }
        }

        /**
         * Whether a value that compares to the stored one as {@code comparison} does replaces it.
         */
        private boolean isReplacedBy(int comparison) {
            return isMax ? comparison < 0 : comparison > 0;
        }
    }

    /**
     * min() or max() of a VARCHAR, see {@link MinMaxString}.
     */
    private static final class MinMaxVarchar extends TextResultKernel {
        private final boolean isMax;
        private final GroupByUtf8Sink sinkA = new GroupByUtf8Sink();
        private final GroupByUtf8Sink sinkB = new GroupByUtf8Sink();
        private final Utf8SplitString value = new Utf8SplitString();

        MinMaxVarchar(boolean isMax, StateHeap heap) {
            super(ColumnType.VARCHAR, ColumnType.VARCHAR, Long.BYTES);
            this.isMax = isMax;
            sinkA.setAllocator(heap.allocator());
            sinkB.setAllocator(heap.allocator());
        }

        @Override
        public void finish(long states, long offset, int count, ColumnBuffer output) {
            for (int i = 0; i < count; i++) {
                final long ptr = Unsafe.getLong(Unsafe.getLong(states + ((long) i << 3)) + offset);
                output.appendVarchar(ptr == 0 ? null : sinkA.of(ptr));
            }
        }

        @Override
        public void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                final long destination = Unsafe.getLong(destinations + ((long) i << 3)) + offset;
                final long sourcePtr = Unsafe.getLong(Unsafe.getLong(sources + ((long) i << 3)) + offset);
                if (sourcePtr == 0) {
                    continue;
                }
                final long destinationPtr = Unsafe.getLong(destination);
                if (destinationPtr == 0 || isReplacedBy(Utf8s.compare(sinkA.of(destinationPtr), sinkB.of(sourcePtr)))) {
                    Unsafe.putLong(destination, sourcePtr);
                }
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                add(Unsafe.getLong(states + ((long) row << 3)) + offset, AggregateArguments.varcharAt(values, row, value));
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                add(state, AggregateArguments.varcharAt(values, row, value));
            }
        }

        private void add(long state, @Nullable Utf8Sequence value) {
            if (value == null) {
                return;
            }
            final long ptr = Unsafe.getLong(state);
            if (ptr == 0) {
                sinkA.of(0).put(value);
                Unsafe.putLong(state, sinkA.headerPtr());
            } else if (isReplacedBy(Utf8s.compare(sinkA.of(ptr), value))) {
                sinkA.clear();
                sinkA.put(value);
                Unsafe.putLong(state, sinkA.headerPtr());
            }
        }

        private boolean isReplacedBy(int comparison) {
            return isMax ? comparison < 0 : comparison > 0;
        }
    }

    /**
     * mode() of a BOOLEAN: the sum of 1 for each true and -1 for each false, NULL before a row reached the group; the
     * result is true when the sum is not negative. Its state is a number, and merges by adding.
     */
    private static final class ModeBoolean implements AggregateKernel {
        static final ModeBoolean INSTANCE = new ModeBoolean();

        @Override
        public void addRows(long state, long rows) {
            throw new UnsupportedOperationException("ModeBoolean reads its argument");
        }

        @Override
        public int argumentType() {
            return ColumnType.BOOLEAN;
        }

        @Override
        public void empty(long state) {
            Unsafe.putLong(state, Numbers.LONG_NULL);
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                Unsafe.putByte(output + i, (byte) (Unsafe.getLong(Unsafe.getLong(states + ((long) i << 3)) + offset) >= 0 ? 1 : 0));
            }
        }

        @Override
        public void first(long states, long offset, long values, long rows, int count) {
            for (int i = 0; i < count; i++) {
                final int row = Unsafe.getInt(rows + ((long) i << 2));
                Unsafe.putLong(Unsafe.getLong(states + ((long) row << 3)) + offset, Unsafe.getByte(values + row) != 0 ? 1 : -1);
            }
        }

        @Override
        public void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                final long destination = Unsafe.getLong(destinations + ((long) i << 3)) + offset;
                final long source = Unsafe.getLong(Unsafe.getLong(sources + ((long) i << 3)) + offset);
                final long sum = Unsafe.getLong(destination);
                if (source != Numbers.LONG_NULL) {
                    Unsafe.putLong(destination, sum == Numbers.LONG_NULL ? source : sum + source);
                }
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                final long state = Unsafe.getLong(states + ((long) row << 3)) + offset;
                Unsafe.putLong(state, Unsafe.getLong(state) + (Unsafe.getByte(values + row) != 0 ? 1 : -1));
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            long sum = Unsafe.getLong(state);
            for (int row = lo; row < hi; row++) {
                sum += Unsafe.getByte(values + row) != 0 ? 1 : -1;
            }
            Unsafe.putLong(state, sum);
        }

        @Override
        public int resultType() {
            return ColumnType.BOOLEAN;
        }

        @Override
        public int stateSize() {
            return Long.BYTES;
        }
    }

    /**
     * mode() of a DOUBLE: the address of the group's map of the values' bits to their counts, zero before a value other
     * than NULL, NaN or an infinity reached the group. Both -0.0 and 0.0 count under the key of 0.0 (0L), matching
     * legacy's map, since -0.0 has the bit pattern of LONG_NULL, the map's empty-slot marker.
     */
    private static final class ModeDouble extends HeapKernel {
        private final GroupByLongLongHashMap map;

        ModeDouble(double loadFactor, StateHeap heap) {
            super(ColumnType.DOUBLE, ColumnType.DOUBLE, Long.BYTES);
            map = modeMap(loadFactor, heap.allocator());
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                final long ptr = Unsafe.getLong(Unsafe.getLong(states + ((long) i << 3)) + offset);
                final long bits = ptr == 0 ? Numbers.LONG_NULL : modeKey(map.of(ptr));
                Unsafe.putDouble(output + ((long) i << 3), bits == Numbers.LONG_NULL ? Double.NaN : Double.longBitsToDouble(bits));
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                add(Unsafe.getLong(states + ((long) row << 3)) + offset, Unsafe.getDouble(values + ((long) row << 3)));
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                add(state, Unsafe.getDouble(values + ((long) row << 3)));
            }
        }

        private void add(long state, double value) {
            if (!Numbers.isNull(value)) {
                map.of(Unsafe.getLong(state)).inc(value == 0.0 ? 0L : Double.doubleToRawLongBits(value));
                Unsafe.putLong(state, map.ptr());
            }
        }
    }

    /**
     * mode() of a LONG: the address of the group's map of values to their counts, zero before a value other than NULL
     * reached the group; the result is the first value of the highest count in the map's slot order.
     */
    private static final class ModeLong extends HeapKernel {
        private final GroupByLongLongHashMap map;

        ModeLong(double loadFactor, StateHeap heap) {
            super(ColumnType.LONG, ColumnType.LONG, Long.BYTES);
            map = modeMap(loadFactor, heap.allocator());
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                final long ptr = Unsafe.getLong(Unsafe.getLong(states + ((long) i << 3)) + offset);
                Unsafe.putLong(output + ((long) i << 3), ptr == 0 ? Numbers.LONG_NULL : modeKey(map.of(ptr)));
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                add(Unsafe.getLong(states + ((long) row << 3)) + offset, Unsafe.getLong(values + ((long) row << 3)));
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                add(state, Unsafe.getLong(values + ((long) row << 3)));
            }
        }

        private void add(long state, long value) {
            if (value != Numbers.LONG_NULL) {
                map.of(Unsafe.getLong(state)).inc(value);
                Unsafe.putLong(state, map.ptr());
            }
        }
    }

    /**
     * mode() of a STRING: the address of the group's map of values to their counts, see {@link ModeLong}.
     */
    private static final class ModeString extends TextResultKernel {
        private final GroupByCharSequenceLongHashMap map;
        private final GroupByCharSink sink = new GroupByCharSink();
        private final DirectString value = new DirectString();

        ModeString(double loadFactor, StateHeap heap) {
            super(ColumnType.STRING, ColumnType.STRING, Long.BYTES);
            map = new GroupByCharSequenceLongHashMap(MODE_CAPACITY, loadFactor, Numbers.LONG_NULL, Numbers.LONG_NULL);
            map.setAllocator(heap.allocator());
            sink.setAllocator(heap.allocator());
        }

        @Override
        public void finish(long states, long offset, int count, ColumnBuffer output) {
            for (int i = 0; i < count; i++) {
                final long ptr = Unsafe.getLong(Unsafe.getLong(states + ((long) i << 3)) + offset);
                if (ptr == 0) {
                    output.appendStr(null);
                    continue;
                }
                output.appendStr(sink.of(modeKey(map.of(ptr))));
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                add(Unsafe.getLong(states + ((long) row << 3)) + offset, AggregateArguments.stringAt(values, row, value));
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                add(state, AggregateArguments.stringAt(values, row, value));
            }
        }

        private void add(long state, @Nullable CharSequence value) {
            if (value != null) {
                map.of(Unsafe.getLong(state)).inc(value);
                Unsafe.putLong(state, map.ptr());
            }
        }
    }

    /**
     * mode() of the keys of a SYMBOL, whose result keeps the argument's dictionary, see {@link ModeLong}.
     */
    private static final class ModeSymbol extends HeapKernel {
        private final GroupByLongLongHashMap map;

        ModeSymbol(double loadFactor, StateHeap heap) {
            super(ColumnType.SYMBOL, ColumnType.SYMBOL, Long.BYTES);
            map = modeMap(loadFactor, heap.allocator());
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                final long ptr = Unsafe.getLong(Unsafe.getLong(states + ((long) i << 3)) + offset);
                Unsafe.putInt(output + ((long) i << 2), ptr == 0 ? SymbolTable.VALUE_IS_NULL : (int) modeKey(map.of(ptr)));
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                add(Unsafe.getLong(states + ((long) row << 3)) + offset, Unsafe.getInt(values + ((long) row << 2)));
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                add(state, Unsafe.getInt(values + ((long) row << 2)));
            }
        }

        private void add(long state, int key) {
            if (key != SymbolTable.VALUE_IS_NULL) {
                map.of(Unsafe.getLong(state)).inc(key);
                Unsafe.putLong(state, map.ptr());
            }
        }
    }

    /**
     * mode() of a VARCHAR, see {@link ModeString}.
     */
    private static final class ModeVarchar extends TextResultKernel {
        private final GroupByUtf8SequenceLongHashMap map;
        private final GroupByUtf8Sink sink = new GroupByUtf8Sink();
        private final Utf8SplitString value = new Utf8SplitString();

        ModeVarchar(double loadFactor, StateHeap heap) {
            super(ColumnType.VARCHAR, ColumnType.VARCHAR, Long.BYTES);
            map = new GroupByUtf8SequenceLongHashMap(MODE_CAPACITY, loadFactor, Numbers.LONG_NULL, Numbers.LONG_NULL);
            map.setAllocator(heap.allocator());
            sink.setAllocator(heap.allocator());
        }

        @Override
        public void finish(long states, long offset, int count, ColumnBuffer output) {
            for (int i = 0; i < count; i++) {
                final long ptr = Unsafe.getLong(Unsafe.getLong(states + ((long) i << 3)) + offset);
                if (ptr == 0) {
                    output.appendVarchar(null);
                    continue;
                }
                output.appendVarchar(sink.of(modeKey(map.of(ptr))));
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                add(Unsafe.getLong(states + ((long) row << 3)) + offset, AggregateArguments.varcharAt(values, row, value));
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                add(state, AggregateArguments.varcharAt(values, row, value));
            }
        }

        private void add(long state, @Nullable Utf8Sequence value) {
            if (value != null) {
                map.of(Unsafe.getLong(state)).inc(value);
                Unsafe.putLong(state, map.ptr());
            }
        }
    }

    /**
     * string_distinct_agg() of a STRING: the address of the group's set of the values it saw, and the address of the
     * text that joins them with the delimiter in the order of their first rows, both zero before a value other than
     * NULL reached the group. Legacy's map value holds the index of a set of its own.
     */
    private static final class StringDistinctAggString extends TextResultKernel {
        private final char delimiter;
        private final GroupByCharSequenceLongHashMap set;
        private final GroupByCharSink text = new GroupByCharSink();
        private final DirectString value = new DirectString();

        StringDistinctAggString(char delimiter, int capacity, double loadFactor, StateHeap heap) {
            super(ColumnType.STRING, ColumnType.STRING, 2 * Long.BYTES);
            this.delimiter = delimiter;
            set = new GroupByCharSequenceLongHashMap(capacity, loadFactor, 0, 0);
            set.setAllocator(heap.allocator());
            text.setAllocator(heap.allocator());
        }

        @Override
        public void finish(long states, long offset, int count, ColumnBuffer output) {
            for (int i = 0; i < count; i++) {
                final long state = Unsafe.getLong(states + ((long) i << 3)) + offset;
                output.appendStr(Unsafe.getLong(state) == 0 ? null : text.of(Unsafe.getLong(state + Long.BYTES)));
            }
        }

        @Override
        public int mapValueSize() {
            return Integer.BYTES;
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                add(Unsafe.getLong(states + ((long) row << 3)) + offset, AggregateArguments.stringAt(values, row, value));
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                add(state, AggregateArguments.stringAt(values, row, value));
            }
        }

        private void add(long state, @Nullable CharSequence value) {
            if (value == null) {
                return;
            }
            final long setPtr = Unsafe.getLong(state);
            final int size = set.of(setPtr).size();
            set.put(value, 0);
            if (set.size() > size) {
                text.of(Unsafe.getLong(state + Long.BYTES));
                if (setPtr != 0) {
                    text.putAscii(delimiter);
                }
                text.put(value);
                Unsafe.putLong(state, set.ptr());
                Unsafe.putLong(state + Long.BYTES, text.ptr());
            }
        }
    }

    /**
     * string_distinct_agg() of the keys of a SYMBOL, which the argument's dictionary resolves: the address of the
     * group's set of keys, and the address of the text that joins their values, see {@link StringDistinctAggString}.
     */
    private static final class StringDistinctAggSymbol extends TextResultKernel {
        private final char delimiter;
        private final GroupByIntHashSet set;
        private final GroupByCharSink text = new GroupByCharSink();
        private SymbolTable symbols;

        StringDistinctAggSymbol(char delimiter, int capacity, double loadFactor, StateHeap heap) {
            super(ColumnType.SYMBOL, ColumnType.STRING, 2 * Long.BYTES);
            this.delimiter = delimiter;
            set = new GroupByIntHashSet(capacity, loadFactor, SymbolTable.VALUE_IS_NULL);
            set.setAllocator(heap.allocator());
            text.setAllocator(heap.allocator());
        }

        @Override
        public void finish(long states, long offset, int count, ColumnBuffer output) {
            for (int i = 0; i < count; i++) {
                final long state = Unsafe.getLong(states + ((long) i << 3)) + offset;
                output.appendStr(Unsafe.getLong(state) == 0 ? null : text.of(Unsafe.getLong(state + Long.BYTES)));
            }
        }

        @Override
        public int mapValueSize() {
            return Long.BYTES + Integer.BYTES;
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                add(Unsafe.getLong(states + ((long) row << 3)) + offset, Unsafe.getInt(values + ((long) row << 2)));
            }
        }

        @Override
        public void open(@Nullable SymbolTable symbols, SqlExecutionContext context) {
            // a set that merges partial states computes no argument and resolves no key
            this.symbols = symbols;
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                add(state, Unsafe.getInt(values + ((long) row << 2)));
            }
        }

        private void add(long state, int key) {
            if (key == SymbolTable.VALUE_IS_NULL) {
                return;
            }
            final long setPtr = Unsafe.getLong(state);
            final long index = set.of(setPtr).keyIndex(key);
            if (index >= 0) {
                text.of(Unsafe.getLong(state + Long.BYTES));
                if (setPtr != 0) {
                    text.putAscii(delimiter);
                }
                set.addAt(index, key);
                text.put(symbols.valueOf(key));
                Unsafe.putLong(state, set.ptr());
                Unsafe.putLong(state + Long.BYTES, text.ptr());
            }
        }
    }

    /**
     * string_distinct_agg() of a VARCHAR, see {@link StringDistinctAggString}. The delimiter joins the text as its low
     * byte, which leaves the text's ASCII flag as it is, as legacy's sink writes it.
     */
    private static final class StringDistinctAggVarchar extends TextResultKernel {
        private final Utf8String delimiter;
        private final GroupByUtf8SequenceLongHashMap set;
        private final GroupByUtf8Sink text = new GroupByUtf8Sink();
        private final Utf8SplitString value = new Utf8SplitString();

        StringDistinctAggVarchar(char delimiter, int capacity, double loadFactor, StateHeap heap) {
            super(ColumnType.VARCHAR, ColumnType.VARCHAR, 2 * Long.BYTES);
            this.delimiter = new Utf8String(new byte[]{(byte) delimiter}, true);
            set = new GroupByUtf8SequenceLongHashMap(capacity, loadFactor, 0, 0);
            set.setAllocator(heap.allocator());
            text.setAllocator(heap.allocator());
        }

        @Override
        public void finish(long states, long offset, int count, ColumnBuffer output) {
            for (int i = 0; i < count; i++) {
                final long state = Unsafe.getLong(states + ((long) i << 3)) + offset;
                output.appendVarchar(Unsafe.getLong(state) == 0 ? null : text.of(Unsafe.getLong(state + Long.BYTES)));
            }
        }

        @Override
        public int mapValueSize() {
            return Integer.BYTES;
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                add(Unsafe.getLong(states + ((long) row << 3)) + offset, AggregateArguments.varcharAt(values, row, value));
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                add(state, AggregateArguments.varcharAt(values, row, value));
            }
        }

        private void add(long state, @Nullable Utf8Sequence value) {
            if (value == null) {
                return;
            }
            final long setPtr = Unsafe.getLong(state);
            final int size = set.of(setPtr).size();
            set.put(value, 0);
            if (set.size() > size) {
                text.of(Unsafe.getLong(state + Long.BYTES));
                if (setPtr != 0) {
                    text.put(delimiter);
                }
                text.put(value);
                Unsafe.putLong(state, set.ptr());
                Unsafe.putLong(state + Long.BYTES, text.headerPtr());
            }
        }
    }
}
