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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.arr.ArrayTypeDriver;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.BorrowedArray;
import io.questdb.griffin.AggregateLowering;
import io.questdb.griffin.engine.functions.constants.ArrayConstant;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByCharSink;
import io.questdb.griffin.engine.groupby.GroupByUtf8Sink;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import io.questdb.std.str.DirectString;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8SplitString;

/**
 * The hand-written kernels of the ordered families over values of variable size: first(), last() and their _not_null
 * forms over a STRING, a VARCHAR or an array, and arg_max() and arg_min() of a VARCHAR at the extreme of an INT, a
 * LONG, a TIMESTAMP or a DOUBLE key. Their transitions are those of the fixed-width forms in
 * {@link io.questdb.griffin.batch.kernel.AggregateKernels}: a group keeps the value of the row its family takes by the
 * row's token, see {@link AggregateKernel#readsOrder()}, or by its key, whose ties the token breaks for the earlier row,
 * and the partial states of any split of the rows merge to the state of all of them, see
 * {@link BatchAggregateCompiler.MergeRule#BY_TOKEN}.
 * <p>
 * A group's record holds the token and, for arg_max() and arg_min(), the key, and a value word: the address of the
 * group's copy of its value in the {@link StateHeap} of its aggregation, which the record keeps for the copy of the
 * next value it takes, with the top bit set when the value is NULL; 0 before the group copied a value. A group starts
 * empty, see {@link AggregateKernel#isStartedEmpty()}, and a merge takes the other group's word, as a merge of legacy's
 * map values takes the other value's pointer, so a merged group points into the heap of another aggregation of the
 * execution, which lives until the execution releases it.
 * <p>
 * A group copies the value of each row it takes. A batch of first() or last() runs its rows in the order that meets
 * the row each group keeps first, and a reduction of rows into one group copies the value of the row it kept alone, so
 * a group of rows of ordered tokens copies one value a batch. The demand pass lists the rows whose value legacy's
 * function reads, which {@link AggregateKernel#apply} copies in turn.
 */
final class AggregateOrderedKernels {
    // the bytes before an array's compact value in its buffer: the bytes the buffer holds for that value
    private static final long ARRAY_HEADER = Long.BYTES;
    // the bit of a value word that marks a NULL value
    private static final long NULL_VALUE = Long.MIN_VALUE;

    private AggregateOrderedKernels() {
    }

    /**
     * The kernel of {@code family} over values of {@code valueType}, whose copies {@code allocator} holds: first(),
     * last() or a _not_null form over a STRING, a VARCHAR or an array, or arg_max() or arg_min() of a VARCHAR at the
     * extreme of a key of {@code keyType}, an INT, a LONG, a TIMESTAMP or a DOUBLE.
     */
    static AggregateKernel of(AggregateLowering.Family family, int valueType, int keyType, GroupByAllocator allocator) {
        return switch (family) {
            case ARG_MAX -> new ByKey(true, keyType, allocator);
            case ARG_MIN -> new ByKey(false, keyType, allocator);
            case FIRST -> new ByToken(false, false, valueType, allocator);
            case FIRST_NOT_NULL -> new ByToken(false, true, valueType, allocator);
            case LAST -> new ByToken(true, false, valueType, allocator);
            case LAST_NOT_NULL -> new ByToken(true, true, valueType, allocator);
            default -> throw new AssertionError(family + " keeps no value by its row's place or key");
        };
    }

    private static long stateOf(long states, int index, long offset) {
        return Unsafe.getLong(states + ((long) index << 3)) + offset;
    }

    /**
     * arg_max() or arg_min() of a VARCHAR: the key, the value word and the token of the row of the extreme key, the
     * token {@link Numbers#LONG_NULL} before a row with a key other than NULL reached the group. The value is read at
     * the rows whose key wins alone, see {@link #demand}.
     */
    private static final class ByKey extends AggregateSetKernels.TextResultKernel {
        private final Values copies;
        private final boolean isDouble;
        private final boolean isInt;
        private final boolean isMax;
        private final int keyType;

        ByKey(boolean isMax, int keyType, GroupByAllocator allocator) {
            super(ColumnType.VARCHAR, ColumnType.VARCHAR, 3 * Long.BYTES);
            this.isMax = isMax;
            this.keyType = keyType;
            this.isDouble = ColumnType.tagOf(keyType) == ColumnType.DOUBLE;
            this.isInt = ColumnType.tagOf(keyType) == ColumnType.INT;
            this.copies = new Values(ColumnType.VARCHAR, allocator);
        }

        @Override
        public void apply(long states, long offset, long values, long rows, int count) {
            for (int i = 0; i < count; i++) {
                final long state = stateOf(states, Unsafe.getInt(rows + ((long) i << 2)), offset);
                Unsafe.putLong(state + Long.BYTES, copies.store(Unsafe.getLong(state + Long.BYTES), values, i));
            }
        }

        @Override
        public int argumentCount() {
            return 2;
        }

        @Override
        public int argumentType(int index) {
            return index == 0 ? ColumnType.VARCHAR : keyType;
        }

        @Override
        public int demand(long states, long offset, long values, long firstRows, int firstCount, int count, long rows) {
            final long keys = Unsafe.getLong(values + Long.BYTES);
            final long tokens = Unsafe.getLong(values + 2 * Long.BYTES);
            int demanded = 0;
            for (int row = 0, first = 0; row < count; row++) {
                final long state = stateOf(states, row, offset);
                if (first < firstCount && Unsafe.getInt(firstRows + ((long) first << 2)) == row) {
                    first++;
                    empty(state);
                }
                final long key = keyAt(keys, row);
                final long token = Unsafe.getLong(tokens + ((long) row << 3));
                if (!isNullKey(key) && isTaken(state, key, token)) {
                    Unsafe.putLong(state, key);
                    Unsafe.putLong(state + 2 * Long.BYTES, token);
                    Unsafe.putInt(rows + ((long) demanded++ << 2), row);
                }
            }
            return demanded;
        }

        @Override
        public void empty(long state) {
            Unsafe.putLong(state, 0);
            Unsafe.putLong(state + Long.BYTES, 0);
            Unsafe.putLong(state + 2 * Long.BYTES, Numbers.LONG_NULL);
        }

        @Override
        public void finish(long states, long offset, int count, ColumnBuffer output) {
            for (int i = 0; i < count; i++) {
                copies.append(Unsafe.getLong(stateOf(states, i, offset) + Long.BYTES), output);
            }
        }

        @Override
        public boolean hasDemandPass() {
            return true;
        }

        @Override
        public boolean isDemanded(long state, long values, int row) {
            final long key = keyAt(Unsafe.getLong(values + Long.BYTES), row);
            return !isNullKey(key) && (state == 0 || isTaken(state, key, Unsafe.getLong(Unsafe.getLong(values + 2 * Long.BYTES) + ((long) row << 3))));
        }

        @Override
        public int mapValueSize() {
            // legacy's map value: the key, the address of the value and its NULL flag
            return (isInt ? Integer.BYTES : Long.BYTES) + Long.BYTES + 1;
        }

        @Override
        public void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                final long destination = stateOf(destinations, i, offset);
                final long source = stateOf(sources, i, offset);
                final long token = Unsafe.getLong(source + 2 * Long.BYTES);
                if (token != Numbers.LONG_NULL && isTaken(destination, Unsafe.getLong(source), token)) {
                    Unsafe.putLong(destination, Unsafe.getLong(source));
                    Unsafe.putLong(destination + Long.BYTES, Unsafe.getLong(source + Long.BYTES));
                    Unsafe.putLong(destination + 2 * Long.BYTES, token);
                }
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            final long arguments = Unsafe.getLong(values);
            final long keys = Unsafe.getLong(values + Long.BYTES);
            final long tokens = Unsafe.getLong(values + 2 * Long.BYTES);
            for (int row = 0; row < count; row++) {
                final long state = stateOf(states, row, offset);
                if (take(state, keys, tokens, row)) {
                    Unsafe.putLong(state + Long.BYTES, copies.store(Unsafe.getLong(state + Long.BYTES), arguments, row));
                }
            }
        }

        @Override
        public boolean readsOrder() {
            return true;
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            final long keys = Unsafe.getLong(values + Long.BYTES);
            final long tokens = Unsafe.getLong(values + 2 * Long.BYTES);
            int taken = -1;
            for (int row = lo; row < hi; row++) {
                if (take(state, keys, tokens, row)) {
                    taken = row;
                }
            }
            if (taken >= 0) {
                Unsafe.putLong(state + Long.BYTES, copies.store(Unsafe.getLong(state + Long.BYTES), Unsafe.getLong(values), taken));
            }
        }

        /**
         * Whether {@code key} is NULL: a DOUBLE that is NaN or infinite, which legacy's function skips, or the sentinel of
         * an integral key.
         */
        private boolean isNullKey(long key) {
            if (isDouble) {
                return Numbers.isNull(Double.longBitsToDouble(key));
            }
            return isInt ? key == Numbers.INT_NULL : key == Numbers.LONG_NULL;
        }

        /**
         * Whether the group whose state is at {@code state} takes the value of a row of {@code key}, other than NULL,
         * and of {@code token}: a group without a key takes it, and a group takes a key past its own, or its own key
         * of an earlier row.
         */
        private boolean isTaken(long state, long key, long token) {
            final long groupToken = Unsafe.getLong(state + 2 * Long.BYTES);
            if (groupToken == Numbers.LONG_NULL) {
                return true;
            }
            final long groupKey = Unsafe.getLong(state);
            if (isDouble) {
                final double k = Double.longBitsToDouble(key);
                final double g = Double.longBitsToDouble(groupKey);
                return (isMax ? k > g : k < g) || k == g && token < groupToken;
            }
            return (isMax ? key > groupKey : key < groupKey) || key == groupKey && token < groupToken;
        }

        /**
         * The key of row {@code row} of the keys at {@code keys}: the bits of a DOUBLE, or an integral key widened to a
         * LONG.
         */
        private long keyAt(long keys, int row) {
            return isInt ? Unsafe.getInt(keys + ((long) row << 2)) : Unsafe.getLong(keys + ((long) row << 3));
        }

        /**
         * Gives the group whose state is at {@code state} the key and the token of row {@code row} when it takes the row,
         * and returns whether it does; the caller copies the value.
         */
        private boolean take(long state, long keys, long tokens, int row) {
            final long key = keyAt(keys, row);
            final long token = Unsafe.getLong(tokens + ((long) row << 3));
            if (!isNullKey(key) && isTaken(state, key, token)) {
                Unsafe.putLong(state, key);
                Unsafe.putLong(state + 2 * Long.BYTES, token);
                return true;
            }
            return false;
        }
    }

    /**
     * first(), last() and their _not_null forms over a STRING, a VARCHAR or an array: the token and the value word of
     * the row the family takes, the token {@link Numbers#LONG_NULL} before a row reached the group, or a row with a value
     * other than NULL for the _not_null forms. first() and last() read the value at the rows whose token wins alone,
     * see {@link #demand}; the _not_null forms read every row.
     */
    private static final class ByToken extends AggregateSetKernels.HeapKernel {
        private final Values copies;
        private final boolean isLast;
        private final boolean isNotNull;

        ByToken(boolean isLast, boolean isNotNull, int valueType, GroupByAllocator allocator) {
            super(valueType, valueType, 2 * Long.BYTES);
            this.isLast = isLast;
            this.isNotNull = isNotNull;
            this.copies = new Values(valueType, allocator);
        }

        @Override
        public void apply(long states, long offset, long values, long rows, int count) {
            for (int i = 0; i < count; i++) {
                final long state = stateOf(states, Unsafe.getInt(rows + ((long) i << 2)), offset);
                Unsafe.putLong(state + Long.BYTES, copies.store(Unsafe.getLong(state + Long.BYTES), values, i));
            }
        }

        @Override
        public int demand(long states, long offset, long values, long firstRows, int firstCount, int count, long rows) {
            final long tokens = Unsafe.getLong(values + Long.BYTES);
            int demanded = 0;
            for (int row = 0, first = 0; row < count; row++) {
                final long state = stateOf(states, row, offset);
                if (first < firstCount && Unsafe.getInt(firstRows + ((long) first << 2)) == row) {
                    first++;
                    empty(state);
                }
                final long token = Unsafe.getLong(tokens + ((long) row << 3));
                if (isTaken(Unsafe.getLong(state), token)) {
                    Unsafe.putLong(state, token);
                    Unsafe.putInt(rows + ((long) demanded++ << 2), row);
                }
            }
            return demanded;
        }

        @Override
        public void empty(long state) {
            Unsafe.putLong(state, Numbers.LONG_NULL);
            Unsafe.putLong(state + Long.BYTES, 0);
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            throw new UnsupportedOperationException("first() and last() of a value of variable size append their results to a buffer");
        }

        @Override
        public void finish(long states, long offset, int count, ColumnBuffer output) {
            for (int i = 0; i < count; i++) {
                copies.append(Unsafe.getLong(stateOf(states, i, offset) + Long.BYTES), output);
            }
        }

        @Override
        public boolean hasDemandPass() {
            return !isNotNull;
        }

        @Override
        public boolean isDemanded(long state, long values, int row) {
            return isNotNull || state == 0 || isTaken(Unsafe.getLong(state), Unsafe.getLong(Unsafe.getLong(values + Long.BYTES) + ((long) row << 3)));
        }

        @Override
        public int mapValueSize() {
            // legacy's map value: the row id and the address of the value, and the NULL flag of a text
            return 2 * Long.BYTES + (copies.isArray() ? 0 : 1);
        }

        @Override
        public void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                final long destination = stateOf(destinations, i, offset);
                final long source = stateOf(sources, i, offset);
                final long token = Unsafe.getLong(source);
                if (token != Numbers.LONG_NULL && isTaken(Unsafe.getLong(destination), token)) {
                    Unsafe.putLong(destination, token);
                    Unsafe.putLong(destination + Long.BYTES, Unsafe.getLong(source + Long.BYTES));
                }
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            final long arguments = Unsafe.getLong(values);
            final long tokens = Unsafe.getLong(values + Long.BYTES);
            // the rows run in the order that meets the row a group keeps first, the earliest for first() over ascending
            // tokens and the latest for last(), so that a group copies one value a batch over ordered tokens
            if (count < 2 || isLast != (Unsafe.getLong(tokens) <= Unsafe.getLong(tokens + ((long) (count - 1) << 3)))) {
                for (int row = 0; row < count; row++) {
                    add(stateOf(states, row, offset), arguments, tokens, row);
                }
            } else {
                for (int row = count - 1; row >= 0; row--) {
                    add(stateOf(states, row, offset), arguments, tokens, row);
                }
            }
        }

        @Override
        public boolean readsOrder() {
            return true;
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            final long arguments = Unsafe.getLong(values);
            final long tokens = Unsafe.getLong(values + Long.BYTES);
            int taken = -1;
            for (int row = lo; row < hi; row++) {
                if (take(state, arguments, Unsafe.getLong(tokens + ((long) row << 3)), row)) {
                    taken = row;
                }
            }
            if (taken >= 0) {
                Unsafe.putLong(state + Long.BYTES, copies.store(Unsafe.getLong(state + Long.BYTES), arguments, taken));
            }
        }

        private void add(long state, long arguments, long tokens, int row) {
            if (take(state, arguments, Unsafe.getLong(tokens + ((long) row << 3)), row)) {
                Unsafe.putLong(state + Long.BYTES, copies.store(Unsafe.getLong(state + Long.BYTES), arguments, row));
            }
        }

        /**
         * Whether a group whose token is {@code groupToken} takes a row of {@code token}: first() takes the earliest
         * row, last() the latest.
         */
        private boolean isTaken(long groupToken, long token) {
            return isLast ? token > groupToken : groupToken == Numbers.LONG_NULL || token < groupToken;
        }

        /**
         * Gives the group whose state is at {@code state} the token {@code token} of row {@code row} when it takes the
         * row, a row whose value is not NULL for a _not_null form, and returns whether it does; the caller copies the
         * value.
         */
        private boolean take(long state, long arguments, long token, int row) {
            if (isTaken(Unsafe.getLong(state), token) && !(isNotNull && copies.isNull(arguments, row))) {
                Unsafe.putLong(state, token);
                return true;
            }
            return false;
        }
    }

    /**
     * The values of one type that a kernel copies into the heap of its aggregation and appends to its results: STRING,
     * VARCHAR or array values, which it reads as the entries of {@link AggregateArguments}. A group's copy lives in a
     * buffer of its own, which the next value it takes reuses: a text in the buffer of legacy's sink of its type, an
     * array in a buffer that holds the bytes of its capacity and the compact value, see
     * {@link ArrayTypeDriver#appendCompactPlainValue}.
     */
    private static final class Values {
        private final GroupByAllocator allocator;
        private final BorrowedArray array;
        private final GroupByCharSink chars;
        private final int dimensionCount;
        private final int elementSize;
        private final BorrowedArray result;
        private final int shift;
        private final DirectString string;
        private final int tag;
        private final int type;
        private final GroupByUtf8Sink utf8;
        private final Utf8SplitString varchar;

        Values(int type, GroupByAllocator allocator) {
            this.type = type;
            this.tag = ColumnType.tagOf(type);
            this.shift = AggregateArguments.shiftOf(type);
            this.allocator = allocator;
            final boolean isArray = tag == ColumnType.ARRAY;
            this.array = isArray ? new BorrowedArray() : null;
            this.result = isArray ? new BorrowedArray() : null;
            this.dimensionCount = isArray ? ColumnType.decodeArrayDimensionality(type) : 0;
            this.elementSize = isArray ? ColumnType.sizeOf(ColumnType.decodeArrayElementType(type)) : 0;
            this.string = tag == ColumnType.STRING ? new DirectString() : null;
            this.chars = tag == ColumnType.STRING ? new GroupByCharSink() : null;
            this.varchar = tag == ColumnType.VARCHAR ? new Utf8SplitString() : null;
            this.utf8 = tag == ColumnType.VARCHAR ? new GroupByUtf8Sink() : null;
            if (chars != null) {
                chars.setAllocator(allocator);
            }
            if (utf8 != null) {
                utf8.setAllocator(allocator);
            }
        }

        /**
         * Appends the value of the value word {@code word} to {@code output}.
         */
        void append(long word, ColumnBuffer output) {
            final boolean isNull = word <= 0;
            switch (tag) {
                case ColumnType.STRING -> output.appendStr(isNull ? null : chars.of(word));
                case ColumnType.VARCHAR -> output.appendVarchar(isNull ? null : utf8.of(word));
                default -> output.appendArray(isNull ? ArrayConstant.NULL
                        : ArrayTypeDriver.getCompactPlainValue(word + ARRAY_HEADER, type, dimensionCount, result));
            }
        }

        boolean isArray() {
            return tag == ColumnType.ARRAY;
        }

        /**
         * Whether the value of row {@code row} of the entries at {@code entries} is NULL.
         */
        boolean isNull(long entries, int row) {
            return AggregateArguments.isNullEntry(tag, entries + ((long) row << shift));
        }

        /**
         * Copies the value of row {@code row} of the entries at {@code entries} into the buffer of the value word
         * {@code word}, or a new buffer, and returns the word of the copy: a NULL value keeps the buffer.
         */
        long store(long word, long entries, int row) {
            final long buffer = word & ~NULL_VALUE;
            switch (tag) {
                case ColumnType.STRING -> {
                    final CharSequence value = AggregateArguments.stringAt(entries, row, string);
                    if (value == null) {
                        return word | NULL_VALUE;
                    }
                    chars.of(buffer).clear();
                    chars.put(value);
                    return chars.ptr();
                }
                case ColumnType.VARCHAR -> {
                    final Utf8Sequence value = AggregateArguments.varcharAt(entries, row, varchar);
                    if (value == null) {
                        return word | NULL_VALUE;
                    }
                    utf8.of(buffer).clear();
                    utf8.put(value);
                    return utf8.headerPtr();
                }
                default -> {
                    final ArrayView value = AggregateArguments.arrayAt(entries, row, array);
                    if (value.isNull()) {
                        return word | NULL_VALUE;
                    }
                    return storeArray(buffer, value);
                }
            }
        }

        private long storeArray(long buffer, ArrayView value) {
            // the copy holds the lengths of the kernel's dimensions
            if (value.getDimCount() != dimensionCount) {
                throw ColumnBuffer.arrayDimensionalityMismatch(type, value.getType());
            }
            final long size = ArrayTypeDriver.getCompactPlainValueSize(value);
            if (buffer == 0) {
                buffer = allocator.malloc(ARRAY_HEADER + size);
                Unsafe.putLong(buffer, size);
            } else {
                final long capacity = Unsafe.getLong(buffer);
                if (capacity < size) {
                    buffer = allocator.realloc(buffer, ARRAY_HEADER + capacity, ARRAY_HEADER + size);
                    Unsafe.putLong(buffer, size);
                }
            }
            ArrayTypeDriver.appendCompactPlainValue(buffer + ARRAY_HEADER, value, dimensionCount, elementSize);
            return buffer;
        }
    }
}
