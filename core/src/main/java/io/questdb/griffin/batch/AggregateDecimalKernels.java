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
import io.questdb.cairo.ColumnType;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimal64;
import io.questdb.std.Decimals;
import io.questdb.std.NumericException;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;

/**
 * The kernels of sum(), avg(), min() and max() over DECIMAL, one per width of the argument and of the state that legacy's
 * function of that width keeps. A state is the function's map value byte for byte and its transitions are the
 * function's: a sum that outgrows its 64 or 128 bits carries on in the wider slot that the function switches to, and a
 * sum or average of DECIMAL256 that outgrows 256 bits fails the query at the row, as the function does. A kernel of
 * avg(), or of the sum of a DECIMAL256, belongs to one call, whose position its errors carry, and to one aggregation,
 * whose groups it finishes through decimals of its own; the other kernels hold no state and serve any call.
 */
final class AggregateDecimalKernels {
    static final AggregateKernel MAX_DECIMAL128 = new MinMax128(true);
    static final AggregateKernel MAX_DECIMAL16 = new MinMaxFixed(ColumnType.DECIMAL16, 1, true);
    static final AggregateKernel MAX_DECIMAL256 = new MinMax256(true);
    static final AggregateKernel MAX_DECIMAL32 = new MinMaxFixed(ColumnType.DECIMAL32, 2, true);
    static final AggregateKernel MAX_DECIMAL64 = new MinMaxFixed(ColumnType.DECIMAL64, 3, true);
    static final AggregateKernel MAX_DECIMAL8 = new MinMaxFixed(ColumnType.DECIMAL8, 0, true);
    static final AggregateKernel MIN_DECIMAL128 = new MinMax128(false);
    static final AggregateKernel MIN_DECIMAL16 = new MinMaxFixed(ColumnType.DECIMAL16, 1, false);
    static final AggregateKernel MIN_DECIMAL256 = new MinMax256(false);
    static final AggregateKernel MIN_DECIMAL32 = new MinMaxFixed(ColumnType.DECIMAL32, 2, false);
    static final AggregateKernel MIN_DECIMAL64 = new MinMaxFixed(ColumnType.DECIMAL64, 3, false);
    static final AggregateKernel MIN_DECIMAL8 = new MinMaxFixed(ColumnType.DECIMAL8, 0, false);
    static final AggregateKernel SUM_DECIMAL128 = new Sum256Of128();
    static final AggregateKernel SUM_DECIMAL16 = new SumLong(ColumnType.DECIMAL16, 1);
    static final AggregateKernel SUM_DECIMAL32 = new Sum128(ColumnType.DECIMAL32, 2);
    static final AggregateKernel SUM_DECIMAL64 = new Sum128(ColumnType.DECIMAL64, 3);
    static final AggregateKernel SUM_DECIMAL8 = new SumLong(ColumnType.DECIMAL8, 0);
    // the message of Decimal256's addition past 256 bits, which the sum and the average of a DECIMAL256 report
    private static final String OVERFLOW_256 = "Overflow in addition: result exceeds 256-bit capacity";

    private AggregateDecimalKernels() {
    }

    /**
     * The kernel of avg() at {@code position} over a DECIMAL of {@code argumentType} whose result has
     * {@code resultType}: the argument's own type, or, {@code isRescaled}, the type of avg(value, scale), which divides
     * at the constant scale as legacy's {@code AvgDecimal*Rescale256GroupByFunction} does.
     */
    static AggregateKernel avg(int argumentType, int resultType, boolean isRescaled, int position) {
        return switch (ColumnType.tagOf(argumentType)) {
            case ColumnType.DECIMAL8 -> new AvgLong(argumentType, resultType, position, 0, isRescaled);
            case ColumnType.DECIMAL16 -> new AvgLong(argumentType, resultType, position, 1, isRescaled);
            case ColumnType.DECIMAL32 -> new Avg128(argumentType, resultType, position, 2, isRescaled);
            case ColumnType.DECIMAL64 -> new Avg128(argumentType, resultType, position, 3, isRescaled);
            case ColumnType.DECIMAL128 -> new Avg256Of128(argumentType, resultType, position);
            default -> new Avg256(argumentType, resultType, position, isRescaled);
        };
    }

    /**
     * The kernel of the sum of a DECIMAL256 at {@code position}.
     */
    static AggregateKernel sum256(int position) {
        return new Sum256(position);
    }

    /**
     * Adds the 256-bit values at {@code a} and {@code b} into {@code target}, as {@code a.uncheckedAdd(b)} of
     * Decimal256 adds them, and returns false, writing nothing, when the sum is past 256 bits, where that addition
     * fails.
     */
    private static boolean addChecked256(long target, long a, long b) {
        final long aHh = Unsafe.getLong(a);
        final long bHh = Unsafe.getLong(b);
        long sum = Unsafe.getLong(a + 24) + Unsafe.getLong(b + 24);
        long carry = Decimal256.hasCarry(Unsafe.getLong(a + 24), sum) ? 1 : 0;
        final long ll = sum;
        long t = Unsafe.getLong(a + 16) + carry;
        carry = Decimal256.hasCarry(Unsafe.getLong(a + 16), t) ? 1 : 0;
        sum = t + Unsafe.getLong(b + 16);
        carry |= Decimal256.hasCarry(t, sum) ? 1 : 0;
        final long lh = sum;
        t = Unsafe.getLong(a + 8) + carry;
        carry = Decimal256.hasCarry(Unsafe.getLong(a + 8), t) ? 1 : 0;
        sum = t + Unsafe.getLong(b + 8);
        carry |= Decimal256.hasCarry(t, sum) ? 1 : 0;
        final long hl = sum;
        t = aHh + carry;
        sum = t + bHh;
        if (((bHh ^ sum) & (t ^ sum)) < 0L || ((aHh ^ t) & (carry ^ t)) < 0L) {
            return false;
        }
        Decimal256.put(sum, hl, lh, ll, target);
        return true;
    }

    /**
     * Adds {@code b} to {@code a}, the 64-bit sum at {@code narrow}, as legacy's {@code add(mapValue, a, b)} does:
     * past 64 bits, the 128-bit sum of {@code b} and {@code a} goes to the wide slot at {@code state} and the flag at
     * {@code flag} records the switch.
     */
    private static void addNarrow64(long state, long narrow, long flag, long a, long b) {
        final long sum = a + b;
        if (((a ^ sum) & (b ^ sum)) < 0) {
            Unsafe.putLong(state, b < 0 ? -1 : 0);
            Unsafe.putLong(state + 8, b);
            DecimalLimbs.add128(state, a < 0 ? -1 : 0, a);
            Unsafe.putByte(flag, (byte) 1);
        } else {
            Unsafe.putLong(narrow, sum);
        }
    }

    /**
     * Adds {@code b} to {@code a}, the 128-bit sum at {@code narrow}, as {@code a.uncheckedAdd(b)} of Decimal128 does:
     * past 128 bits, where that addition fails, the 256-bit sum of {@code a} and {@code b} goes to the wide slot at
     * {@code state} and the flag at {@code flag} records the switch.
     */
    private static void addNarrow128(long state, long narrow, long flag, long aHigh, long aLow, long bHigh, long bLow) {
        final long low = aLow + bLow;
        final long carry = Decimal256.hasCarry(aLow, low) ? 1 : 0;
        final long bWithCarry = bHigh + carry;
        final long high = aHigh + bWithCarry;
        if (((bHigh ^ bWithCarry) & (carry ^ bWithCarry)) < 0 || ((aHigh ^ high) & (bWithCarry ^ high)) < 0) {
            final long aSign = aHigh < 0 ? -1 : 0;
            final long bSign = bHigh < 0 ? -1 : 0;
            Decimal256.put(aSign, aSign, aHigh, aLow, state);
            DecimalLimbs.add256(state, bSign, bSign, bHigh, bLow, 0);
            Unsafe.putByte(flag, (byte) 1);
        } else {
            Unsafe.putLong(narrow, high);
            Unsafe.putLong(narrow + 8, low);
        }
    }

    private static CairoException failure(int position, String aggregate, CharSequence message) {
        return CairoException.nonCritical().position(position).put(aggregate).put(" aggregation failed: ").put(message);
    }

    private static boolean isDecimal256(long address) {
        return !Decimal256.isNull(Unsafe.getLong(address), Unsafe.getLong(address + 8), Unsafe.getLong(address + 16), Unsafe.getLong(address + 24));
    }

    /**
     * NULL of a DECIMAL of {@code 1 << shift} bytes, at most 8.
     */
    private static long nullOf(int shift) {
        return switch (shift) {
            case 0 -> Decimals.DECIMAL8_NULL;
            case 1 -> Decimals.DECIMAL16_NULL;
            case 2 -> Decimals.DECIMAL32_NULL;
            default -> Decimals.DECIMAL64_NULL;
        };
    }

    private static long stateOf(long states, int index, long offset) {
        return Unsafe.getLong(states + ((long) index << 3)) + offset;
    }

    private static void write(long address, long value, int shift) {
        switch (shift) {
            case 0 -> Unsafe.putByte(address, (byte) value);
            case 1 -> Unsafe.putShort(address, (short) value);
            case 2 -> Unsafe.putInt(address, (int) value);
            default -> Unsafe.putLong(address, value);
        }
    }

    /**
     * avg() over a DECIMAL: the state of its width and how its result divides, into a scratch decimal of its own, and
     * leaves the quotient there for {@link #finish}, which writes it at the result's width as legacy's getter of that
     * width reads it. A group that cannot divide leaves the reason in {@link #failure}, the error of its cell.
     */
    private abstract static class Avg implements AggregateKernel {
        final int argumentScale;
        final int argumentType;
        final Decimal256 decimal256 = new Decimal256();
        final StringSink failure = new StringSink();
        final int position;
        final int resultScale;
        final int resultType;
        final int stateSize;

        Avg(int argumentType, int resultType, int position, int stateSize) {
            this.argumentType = argumentType;
            this.resultType = resultType;
            this.position = position;
            this.stateSize = stateSize;
            this.argumentScale = ColumnType.getDecimalScale(argumentType);
            this.resultScale = ColumnType.getDecimalScale(resultType);
        }

        @Override
        public void addRows(long state, long rows) {
            throw new UnsupportedOperationException("avg() reads its argument");
        }

        @Override
        public int argumentType() {
            return argumentType;
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            throw new UnsupportedOperationException("avg() can fail to finish a group, see finish(..., ColumnBuffer)");
        }

        @Override
        public void finish(long states, long offset, int count, ColumnBuffer output) {
            for (int i = 0; i < count; i++) {
                failure.clear();
                final boolean hasRows = divide(stateOf(states, i, offset));
                if (!failure.isEmpty()) {
                    output.appendFailedValue(i, position, failure);
                } else if (hasRows) {
                    store(output.appendFixedRows(1));
                } else {
                    storeNull(output.appendFixedRows(1));
                }
            }
        }

        @Override
        public int resultType() {
            return resultType;
        }

        @Override
        public int stateSize() {
            return stateSize;
        }

        /**
         * Divides the sum of the group at {@code state} by its count into {@link #decimal256}, or tells the
         * {@link #failure}, and returns true, or returns false for a group that no value reached.
         */
        abstract boolean divide(long state);

        /**
         * Divides {@link #decimal256}, of the argument's scale, by {@code count} at the result's scale.
         */
        void divide256(long count) {
            try {
                DecimalLimbs.average256(decimal256, argumentScale, count, resultScale);
            } catch (NumericException e) {
                fail(e.getFlyweightMessage());
            }
        }

        void fail(CharSequence reason) {
            failure.put("avg aggregation failed: ").put(reason);
        }

        private void store(long address) {
            switch (ColumnType.tagOf(resultType)) {
                case ColumnType.DECIMAL8 -> Unsafe.putByte(address, (byte) decimal256.getLl());
                case ColumnType.DECIMAL16 -> Unsafe.putShort(address, (short) decimal256.getLl());
                case ColumnType.DECIMAL32 -> Unsafe.putInt(address, (int) decimal256.getLl());
                case ColumnType.DECIMAL64 -> Unsafe.putLong(address, decimal256.getLl());
                case ColumnType.DECIMAL128 -> {
                    Unsafe.putLong(address, decimal256.getLh());
                    Unsafe.putLong(address + 8, decimal256.getLl());
                }
                default -> Decimal256.put(decimal256, address);
            }
        }

        private void storeNull(long address) {
            switch (ColumnType.tagOf(resultType)) {
                case ColumnType.DECIMAL8 -> Unsafe.putByte(address, Decimals.DECIMAL8_NULL);
                case ColumnType.DECIMAL16 -> Unsafe.putShort(address, Decimals.DECIMAL16_NULL);
                case ColumnType.DECIMAL32 -> Unsafe.putInt(address, Decimals.DECIMAL32_NULL);
                case ColumnType.DECIMAL64 -> Unsafe.putLong(address, Decimals.DECIMAL64_NULL);
                case ColumnType.DECIMAL128 -> Decimal128.putNull(address);
                default -> Decimal256.putNull(address);
            }
        }
    }

    /**
     * avg() over DECIMAL128: the 128-bit sum, the 256-bit sum it switches to past 128 bits, the count and the switch,
     * as {@code AvgDecimal128GroupByFunction} keeps them.
     */
    private static final class Avg256Of128 extends Avg {
        private static final int COUNT = 48;
        private static final int FLAG = 56;
        private static final int NARROW = 32;

        Avg256Of128(int argumentType, int resultType, int position) {
            super(argumentType, resultType, position, 57);
        }

        @Override
        public void empty(long state) {
            Unsafe.putLong(state + NARROW, 0);
            Unsafe.putLong(state + NARROW + 8, 0);
            Unsafe.putLong(state + COUNT, 0);
            Unsafe.putByte(state + FLAG, (byte) 0);
        }

        @Override
        public void first(long states, long offset, long values, long rows, int count) {
            for (int i = 0; i < count; i++) {
                final int row = Unsafe.getInt(rows + ((long) i << 2));
                final long state = stateOf(states, row, offset);
                final long value = values + ((long) row << 4);
                if (Decimal128.isNull(Unsafe.getLong(value), Unsafe.getLong(value + 8))) {
                    empty(state);
                } else {
                    ColumnBuffer.copyValue(value, state + NARROW, 4);
                    Unsafe.putLong(state + COUNT, 1);
                    Unsafe.putByte(state + FLAG, (byte) 0);
                }
            }
        }

        @Override
        public void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                final long destination = stateOf(destinations, i, offset);
                final long source = stateOf(sources, i, offset);
                final long sourceCount = Unsafe.getLong(source + COUNT);
                final long destinationCount = Unsafe.getLong(destination + COUNT);
                final boolean isSourceWide = Unsafe.getByte(source + FLAG) != 0;
                final boolean isDestinationWide = Unsafe.getByte(destination + FLAG) != 0;
                if (!isSourceWide && !isDestinationWide) {
                    if (sourceCount != 0) {
                        if (destinationCount != 0) {
                            addNarrow128(destination, destination + NARROW, destination + FLAG, Unsafe.getLong(destination + NARROW),
                                    Unsafe.getLong(destination + NARROW + 8), Unsafe.getLong(source + NARROW), Unsafe.getLong(source + NARROW + 8));
                            Unsafe.putLong(destination + COUNT, destinationCount + sourceCount);
                        } else {
                            ColumnBuffer.copyValue(source + NARROW, destination + NARROW, 4);
                            Unsafe.putLong(destination + COUNT, sourceCount);
                        }
                    }
                } else if (isSourceWide && !isDestinationWide) {
                    final long high = Unsafe.getLong(destination + NARROW);
                    final long low = Unsafe.getLong(destination + NARROW + 8);
                    ColumnBuffer.copyValue(source, destination, 5);
                    if (destinationCount != 0) {
                        final long sign = high < 0 ? -1 : 0;
                        DecimalLimbs.add256(destination, sign, sign, high, low, 0);
                    }
                    Unsafe.putLong(destination + COUNT, destinationCount + sourceCount);
                    Unsafe.putByte(destination + FLAG, (byte) 1);
                } else if (!isSourceWide) {
                    if (sourceCount != 0) {
                        final long high = Unsafe.getLong(source + NARROW);
                        final long sign = high < 0 ? -1 : 0;
                        DecimalLimbs.add256(destination, sign, sign, high, Unsafe.getLong(source + NARROW + 8), 0);
                        Unsafe.putLong(destination + COUNT, destinationCount + sourceCount);
                    }
                } else {
                    DecimalLimbs.add256(destination, Unsafe.getLong(source), Unsafe.getLong(source + 8), Unsafe.getLong(source + 16), Unsafe.getLong(source + 24), 0);
                    Unsafe.putLong(destination + COUNT, destinationCount + sourceCount);
                }
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                add(stateOf(states, row, offset), values + ((long) row << 4));
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                add(state, values + ((long) row << 4));
            }
        }

        @Override
        boolean divide(long state) {
            final long count = Unsafe.getLong(state + COUNT);
            if (count <= 0) {
                return false;
            }
            if (Unsafe.getByte(state + FLAG) != 0) {
                decimal256.ofRawAddress(state);
            } else {
                decimal256.ofRaw(Unsafe.getLong(state + NARROW), Unsafe.getLong(state + NARROW + 8));
            }
            divide256(count);
            return true;
        }

        private static void add(long state, long value) {
            final long high = Unsafe.getLong(value);
            final long low = Unsafe.getLong(value + 8);
            if (Decimal128.isNull(high, low)) {
                return;
            }
            if (Unsafe.getByte(state + FLAG) == 0) {
                addNarrow128(state, state + NARROW, state + FLAG, Unsafe.getLong(state + NARROW), Unsafe.getLong(state + NARROW + 8), high, low);
            } else {
                final long sign = high < 0 ? -1 : 0;
                DecimalLimbs.add256(state, sign, sign, high, low, 0);
            }
            Unsafe.putLong(state + COUNT, Unsafe.getLong(state + COUNT) + 1);
        }
    }

    /**
     * avg() over DECIMAL256: the sum and the count, as {@code AvgDecimal256GroupByFunction} keeps them, whose empty sum
     * is zero, or, rescaled, {@code AvgDecimal256Rescale256GroupByFunction}, whose empty sum is NULL; a sum past 256 bits
     * fails the query at the row, and one past the precision fails the group's result.
     */
    private static final class Avg256 extends Avg {
        private static final int COUNT = 32;
        private final boolean isRescaled;

        Avg256(int argumentType, int resultType, int position, boolean isRescaled) {
            super(argumentType, resultType, position, 40);
            this.isRescaled = isRescaled;
        }

        @Override
        public void empty(long state) {
            if (isRescaled) {
                Decimal256.putNull(state);
            } else {
                Decimal256.put(0, 0, 0, 0, state);
            }
            Unsafe.putLong(state + COUNT, 0);
        }

        @Override
        public void first(long states, long offset, long values, long rows, int count) {
            for (int i = 0; i < count; i++) {
                final int row = Unsafe.getInt(rows + ((long) i << 2));
                final long state = stateOf(states, row, offset);
                final long value = values + ((long) row << 5);
                if (isDecimal256(value)) {
                    ColumnBuffer.copyValue(value, state, 5);
                    Unsafe.putLong(state + COUNT, 1);
                } else {
                    empty(state);
                }
            }
        }

        @Override
        public boolean isUpdateFallible() {
            return true;
        }

        @Override
        public void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                final long source = stateOf(sources, i, offset);
                final long sourceCount = Unsafe.getLong(source + COUNT);
                if (sourceCount > 0) {
                    final long destination = stateOf(destinations, i, offset);
                    final long destinationCount = Unsafe.getLong(destination + COUNT);
                    if (destinationCount == 0) {
                        ColumnBuffer.copyValue(source, destination, 5);
                        Unsafe.putLong(destination + COUNT, sourceCount);
                    } else {
                        if (!addChecked256(destination, source, destination)) {
                            throw failure(position, "avg", OVERFLOW_256);
                        }
                        Unsafe.putLong(destination + COUNT, destinationCount + sourceCount);
                    }
                }
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                add(stateOf(states, row, offset), values + ((long) row << 5));
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                add(state, values + ((long) row << 5));
            }
        }

        @Override
        boolean divide(long state) {
            final long count = Unsafe.getLong(state + COUNT);
            if (count <= 0) {
                return false;
            }
            decimal256.ofRawAddress(state);
            if (decimal256.hasOverflowed()) {
                fail("an overflow occurred");
            } else {
                divide256(count);
            }
            return true;
        }

        private void add(long state, long value) {
            if (!isDecimal256(value)) {
                return;
            }
            if (!isDecimal256(state)) {
                ColumnBuffer.copyValue(value, state, 5);
            } else if (!addChecked256(state, value, state)) {
                throw failure(position, "avg", OVERFLOW_256);
            }
            Unsafe.putLong(state + COUNT, Unsafe.getLong(state + COUNT) + 1);
        }
    }

    /**
     * avg() over DECIMAL32 and DECIMAL64: the 64-bit sum, the 128-bit sum it switches to past 64 bits, the count and
     * the switch, as {@code AvgDecimal32GroupByFunction} and {@code AvgDecimal64GroupByFunction} keep them. The result
     * divides as theirs, through a Decimal128 at the argument's scale, or, rescaled, as their
     * {@code Rescale256} siblings', through a Decimal256.
     */
    private static final class Avg128 extends Avg {
        private static final int COUNT = 24;
        private static final int FLAG = 32;
        private static final int NARROW = 16;
        private final Decimal128 decimal128 = new Decimal128();
        private final boolean isRescaled;
        private final long nil;
        private final int shift;

        Avg128(int argumentType, int resultType, int position, int shift, boolean isRescaled) {
            super(argumentType, resultType, position, 33);
            this.shift = shift;
            this.isRescaled = isRescaled;
            this.nil = nullOf(shift);
        }

        @Override
        public void empty(long state) {
            Unsafe.putLong(state + NARROW, 0);
            Unsafe.putLong(state + COUNT, 0);
            Unsafe.putByte(state + FLAG, (byte) 0);
        }

        @Override
        public void first(long states, long offset, long values, long rows, int count) {
            for (int i = 0; i < count; i++) {
                final int row = Unsafe.getInt(rows + ((long) i << 2));
                final long state = stateOf(states, row, offset);
                final long value = DecimalLimbs.read(values + ((long) row << shift), shift);
                if (value == nil) {
                    empty(state);
                } else {
                    Unsafe.putLong(state + NARROW, value);
                    Unsafe.putLong(state + COUNT, 1);
                    Unsafe.putByte(state + FLAG, (byte) 0);
                }
            }
        }

        @Override
        public void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                final long destination = stateOf(destinations, i, offset);
                final long source = stateOf(sources, i, offset);
                final long sourceCount = Unsafe.getLong(source + COUNT);
                final long destinationCount = Unsafe.getLong(destination + COUNT);
                final boolean isSourceWide = Unsafe.getByte(source + FLAG) != 0;
                final boolean isDestinationWide = Unsafe.getByte(destination + FLAG) != 0;
                if (!isSourceWide && !isDestinationWide) {
                    if (sourceCount != 0) {
                        final long sum = Unsafe.getLong(source + NARROW);
                        if (destinationCount != 0) {
                            addNarrow64(destination, destination + NARROW, destination + FLAG, sum, Unsafe.getLong(destination + NARROW));
                            Unsafe.putLong(destination + COUNT, destinationCount + sourceCount);
                        } else {
                            Unsafe.putLong(destination + NARROW, sum);
                            Unsafe.putLong(destination + COUNT, sourceCount);
                        }
                    }
                } else if (isSourceWide && !isDestinationWide) {
                    final long sum = Unsafe.getLong(destination + NARROW);
                    ColumnBuffer.copyValue(source, destination, 4);
                    if (destinationCount != 0) {
                        DecimalLimbs.add128(destination, sum < 0 ? -1 : 0, sum);
                    }
                    Unsafe.putLong(destination + COUNT, destinationCount + sourceCount);
                    Unsafe.putByte(destination + FLAG, (byte) 1);
                } else if (!isSourceWide) {
                    if (sourceCount != 0) {
                        final long sum = Unsafe.getLong(source + NARROW);
                        DecimalLimbs.add128(destination, sum < 0 ? -1 : 0, sum);
                        Unsafe.putLong(destination + COUNT, destinationCount + sourceCount);
                    }
                } else {
                    DecimalLimbs.add128(destination, Unsafe.getLong(source), Unsafe.getLong(source + 8));
                    Unsafe.putLong(destination + COUNT, destinationCount + sourceCount);
                }
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                final long value = DecimalLimbs.read(values + ((long) row << shift), shift);
                if (value != nil) {
                    add(stateOf(states, row, offset), value);
                }
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                final long value = DecimalLimbs.read(values + ((long) row << shift), shift);
                if (value != nil) {
                    add(state, value);
                }
            }
        }

        @Override
        boolean divide(long state) {
            final long count = Unsafe.getLong(state + COUNT);
            if (count <= 0) {
                return false;
            }
            final boolean isWide = Unsafe.getByte(state + FLAG) != 0;
            if (isRescaled) {
                if (isWide) {
                    final long high = Unsafe.getLong(state);
                    final long sign = high < 0 ? -1 : 0;
                    decimal256.ofRaw(sign, sign, high, Unsafe.getLong(state + 8));
                } else {
                    decimal256.ofRaw(Unsafe.getLong(state + NARROW));
                }
                divide256(count);
                return true;
            }
            if (isWide) {
                DecimalLimbs.average128(decimal128, Unsafe.getLong(state), Unsafe.getLong(state + 8), argumentScale, count);
            } else {
                final long narrow = Unsafe.getLong(state + NARROW);
                DecimalLimbs.average128(decimal128, narrow < 0 ? -1 : 0, narrow, argumentScale, count);
            }
            decimal256.ofRaw(decimal128.getHigh(), decimal128.getLow());
            return true;
        }

        private static void add(long state, long value) {
            if (Unsafe.getByte(state + FLAG) == 0) {
                addNarrow64(state, state + NARROW, state + FLAG, value, Unsafe.getLong(state + NARROW));
            } else {
                DecimalLimbs.add128(state, value < 0 ? -1 : 0, value);
            }
            Unsafe.putLong(state + COUNT, Unsafe.getLong(state + COUNT) + 1);
        }
    }

    /**
     * avg() over DECIMAL8 and DECIMAL16: the sum, a LONG that wraps, and the count, as
     * {@code AvgDecimal8GroupByFunction} and {@code AvgDecimal16GroupByFunction} keep them. The result divides as
     * theirs, through a Decimal64 at the argument's scale, or, rescaled, as their {@code Rescale256} siblings', through
     * a Decimal256.
     */
    private static final class AvgLong extends Avg {
        private final Decimal64 decimal64 = new Decimal64();
        private final boolean isRescaled;
        private final long nil;
        private final int shift;

        AvgLong(int argumentType, int resultType, int position, int shift, boolean isRescaled) {
            super(argumentType, resultType, position, 16);
            this.shift = shift;
            this.isRescaled = isRescaled;
            this.nil = nullOf(shift);
        }

        @Override
        public void empty(long state) {
            Unsafe.putLong(state, 0);
            Unsafe.putLong(state + 8, 0);
        }

        @Override
        public void first(long states, long offset, long values, long rows, int count) {
            for (int i = 0; i < count; i++) {
                final int row = Unsafe.getInt(rows + ((long) i << 2));
                final long state = stateOf(states, row, offset);
                final long value = DecimalLimbs.read(values + ((long) row << shift), shift);
                final boolean isValue = value != nil;
                Unsafe.putLong(state, isValue ? value : 0);
                Unsafe.putLong(state + 8, isValue ? 1 : 0);
            }
        }

        @Override
        public void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                final long source = stateOf(sources, i, offset);
                final long sourceCount = Unsafe.getLong(source + 8);
                if (sourceCount > 0) {
                    final long destination = stateOf(destinations, i, offset);
                    Unsafe.putLong(destination, Unsafe.getLong(destination) + Unsafe.getLong(source));
                    Unsafe.putLong(destination + 8, Unsafe.getLong(destination + 8) + sourceCount);
                }
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                final long value = DecimalLimbs.read(values + ((long) row << shift), shift);
                if (value != nil) {
                    final long state = stateOf(states, row, offset);
                    Unsafe.putLong(state, Unsafe.getLong(state) + value);
                    Unsafe.putLong(state + 8, Unsafe.getLong(state + 8) + 1);
                }
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            long sum = Unsafe.getLong(state);
            long count = Unsafe.getLong(state + 8);
            for (int row = lo; row < hi; row++) {
                final long value = DecimalLimbs.read(values + ((long) row << shift), shift);
                if (value != nil) {
                    sum += value;
                    count++;
                }
            }
            Unsafe.putLong(state, sum);
            Unsafe.putLong(state + 8, count);
        }

        @Override
        boolean divide(long state) {
            final long count = Unsafe.getLong(state + 8);
            if (count <= 0) {
                return false;
            }
            if (isRescaled) {
                decimal256.ofRaw(Unsafe.getLong(state));
                divide256(count);
                return true;
            }
            decimal256.ofRaw(DecimalLimbs.average64(decimal64, Unsafe.getLong(state), argumentScale, count));
            return true;
        }
    }

    /**
     * min() or max() over DECIMAL128: the extreme, a signed 128-bit compare, as {@code MinMaxDecimal128Func} keeps it.
     */
    private static final class MinMax128 implements AggregateKernel {
        private final boolean isMax;

        MinMax128(boolean isMax) {
            this.isMax = isMax;
        }

        @Override
        public void addRows(long state, long rows) {
            throw new UnsupportedOperationException("min() and max() read their argument");
        }

        @Override
        public int argumentType() {
            return ColumnType.DECIMAL128;
        }

        @Override
        public void empty(long state) {
            Decimal128.putNull(state);
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                ColumnBuffer.copyValue(stateOf(states, i, offset), output + ((long) i << 4), 4);
            }
        }

        @Override
        public void first(long states, long offset, long values, long rows, int count) {
            for (int i = 0; i < count; i++) {
                final int row = Unsafe.getInt(rows + ((long) i << 2));
                ColumnBuffer.copyValue(values + ((long) row << 4), stateOf(states, row, offset), 4);
            }
        }

        @Override
        public void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                keep(stateOf(destinations, i, offset), stateOf(sources, i, offset));
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                keep(stateOf(states, row, offset), values + ((long) row << 4));
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                keep(state, values + ((long) row << 4));
            }
        }

        @Override
        public int resultType() {
            return ColumnType.DECIMAL128;
        }

        @Override
        public int stateSize() {
            return 16;
        }

        /**
         * Keeps the value at {@code value} at {@code state} when it is not NULL and the state is NULL or less extreme.
         */
        private void keep(long state, long value) {
            final long high = Unsafe.getLong(value);
            final long low = Unsafe.getLong(value + 8);
            if (Decimal128.isNull(high, low)) {
                return;
            }
            final int compare = DecimalLimbs.compare(value, state, 4);
            if ((isMax ? compare > 0 : compare < 0) || Decimal128.isNull(Unsafe.getLong(state), Unsafe.getLong(state + 8))) {
                Unsafe.putLong(state, high);
                Unsafe.putLong(state + 8, low);
            }
        }
    }

    /**
     * min() or max() over DECIMAL256: the extreme, a signed 256-bit compare, as {@code MinMaxDecimal256Func} keeps it.
     */
    private static final class MinMax256 implements AggregateKernel {
        private final boolean isMax;

        MinMax256(boolean isMax) {
            this.isMax = isMax;
        }

        @Override
        public void addRows(long state, long rows) {
            throw new UnsupportedOperationException("min() and max() read their argument");
        }

        @Override
        public int argumentType() {
            return ColumnType.DECIMAL256;
        }

        @Override
        public void empty(long state) {
            Decimal256.putNull(state);
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                ColumnBuffer.copyValue(stateOf(states, i, offset), output + ((long) i << 5), 5);
            }
        }

        @Override
        public void first(long states, long offset, long values, long rows, int count) {
            for (int i = 0; i < count; i++) {
                final int row = Unsafe.getInt(rows + ((long) i << 2));
                ColumnBuffer.copyValue(values + ((long) row << 5), stateOf(states, row, offset), 5);
            }
        }

        @Override
        public void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                keep(stateOf(destinations, i, offset), stateOf(sources, i, offset));
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                keep(stateOf(states, row, offset), values + ((long) row << 5));
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                keep(state, values + ((long) row << 5));
            }
        }

        @Override
        public int resultType() {
            return ColumnType.DECIMAL256;
        }

        @Override
        public int stateSize() {
            return 32;
        }

        /**
         * Keeps the value at {@code value} at {@code state} when it is not NULL and the state is NULL or less extreme.
         */
        private void keep(long state, long value) {
            final long hh = Unsafe.getLong(value);
            final long hl = Unsafe.getLong(value + 8);
            final long lh = Unsafe.getLong(value + 16);
            final long ll = Unsafe.getLong(value + 24);
            if (Decimal256.isNull(hh, hl, lh, ll)) {
                return;
            }
            final int compare = DecimalLimbs.compare(value, state, 5);
            if ((isMax ? compare > 0 : compare < 0) || !isDecimal256(state)) {
                Decimal256.put(hh, hl, lh, ll, state);
            }
        }
    }

    /**
     * min() or max() over a DECIMAL of up to 64 bits, {@code 1 << shift} bytes: the extreme, as
     * {@code MinMaxDecimal8Func} to {@code MinMaxDecimal64Func} keep it.
     */
    private static final class MinMaxFixed implements AggregateKernel {
        private final boolean isMax;
        private final long nil;
        private final int shift;
        private final int type;

        MinMaxFixed(int type, int shift, boolean isMax) {
            this.type = type;
            this.shift = shift;
            this.isMax = isMax;
            this.nil = nullOf(shift);
        }

        @Override
        public void addRows(long state, long rows) {
            throw new UnsupportedOperationException("min() and max() read their argument");
        }

        @Override
        public int argumentType() {
            return type;
        }

        @Override
        public void empty(long state) {
            write(state, nil, shift);
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                write(output + ((long) i << shift), DecimalLimbs.read(stateOf(states, i, offset), shift), shift);
            }
        }

        @Override
        public void first(long states, long offset, long values, long rows, int count) {
            for (int i = 0; i < count; i++) {
                final int row = Unsafe.getInt(rows + ((long) i << 2));
                write(stateOf(states, row, offset), DecimalLimbs.read(values + ((long) row << shift), shift), shift);
            }
        }

        @Override
        public void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                final long value = DecimalLimbs.read(stateOf(sources, i, offset), shift);
                if (value != nil) {
                    final long destination = stateOf(destinations, i, offset);
                    if (isKept(value, DecimalLimbs.read(destination, shift))) {
                        write(destination, value, shift);
                    }
                }
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                final long value = DecimalLimbs.read(values + ((long) row << shift), shift);
                if (value != nil) {
                    final long state = stateOf(states, row, offset);
                    if (isKept(value, DecimalLimbs.read(state, shift))) {
                        write(state, value, shift);
                    }
                }
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            long extreme = DecimalLimbs.read(state, shift);
            for (int row = lo; row < hi; row++) {
                final long value = DecimalLimbs.read(values + ((long) row << shift), shift);
                if (value != nil && isKept(value, extreme)) {
                    extreme = value;
                }
            }
            write(state, extreme, shift);
        }

        @Override
        public int resultType() {
            return type;
        }

        @Override
        public int stateSize() {
            return 1 << shift;
        }

        /**
         * Whether {@code value}, not NULL, replaces {@code extreme}.
         */
        private boolean isKept(long value, long extreme) {
            return (isMax ? value > extreme : value < extreme) || extreme == nil;
        }
    }

    /**
     * The sum of a DECIMAL32 or DECIMAL64 as a DECIMAL128: the 128-bit sum it switches to past 64 bits, the 64-bit
     * sum, NULL until a value reaches it, and the switch, as {@code SumDecimal32GroupByFunction} and
     * {@code SumDecimal64GroupByFunction} keep them; the 128-bit sum wraps.
     */
    private static final class Sum128 implements AggregateKernel {
        private static final int FLAG = 24;
        private static final int NARROW = 16;
        private final long nil;
        private final int shift;
        private final int type;

        Sum128(int type, int shift) {
            this.type = type;
            this.shift = shift;
            this.nil = nullOf(shift);
        }

        @Override
        public void addRows(long state, long rows) {
            throw new UnsupportedOperationException("sum() reads its argument");
        }

        @Override
        public int argumentType() {
            return type;
        }

        @Override
        public void empty(long state) {
            Decimal128.putNull(state);
            Unsafe.putLong(state + NARROW, Decimals.DECIMAL64_NULL);
            Unsafe.putByte(state + FLAG, (byte) 0);
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                final long state = stateOf(states, i, offset);
                final long result = output + ((long) i << 4);
                if (Unsafe.getByte(state + FLAG) != 0) {
                    ColumnBuffer.copyValue(state, result, 4);
                } else {
                    final long sum = Unsafe.getLong(state + NARROW);
                    if (sum == Decimals.DECIMAL64_NULL) {
                        Decimal128.putNull(result);
                    } else {
                        Unsafe.putLong(result, sum < 0 ? -1 : 0);
                        Unsafe.putLong(result + 8, sum);
                    }
                }
            }
        }

        @Override
        public void first(long states, long offset, long values, long rows, int count) {
            for (int i = 0; i < count; i++) {
                final int row = Unsafe.getInt(rows + ((long) i << 2));
                final long state = stateOf(states, row, offset);
                final long value = DecimalLimbs.read(values + ((long) row << shift), shift);
                Unsafe.putLong(state + NARROW, value == nil ? Decimals.DECIMAL64_NULL : value);
                Unsafe.putByte(state + FLAG, (byte) 0);
            }
        }

        @Override
        public void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                final long destination = stateOf(destinations, i, offset);
                final long source = stateOf(sources, i, offset);
                final boolean isSourceWide = Unsafe.getByte(source + FLAG) != 0;
                final boolean isDestinationWide = Unsafe.getByte(destination + FLAG) != 0;
                if (!isSourceWide && !isDestinationWide) {
                    final long sourceSum = Unsafe.getLong(source + NARROW);
                    final long destinationSum = Unsafe.getLong(destination + NARROW);
                    if (destinationSum != Decimals.DECIMAL64_NULL && sourceSum != Decimals.DECIMAL64_NULL) {
                        addNarrow64(destination, destination + NARROW, destination + FLAG, destinationSum, sourceSum);
                    } else if (destinationSum == Decimals.DECIMAL64_NULL) {
                        Unsafe.putLong(destination + NARROW, sourceSum);
                    }
                } else if (isSourceWide && !isDestinationWide) {
                    final long sum = Unsafe.getLong(destination + NARROW);
                    ColumnBuffer.copyValue(source, destination, 4);
                    if (sum != Decimals.DECIMAL64_NULL) {
                        DecimalLimbs.add128(destination, sum < 0 ? -1 : 0, sum);
                    }
                    Unsafe.putByte(destination + FLAG, (byte) 1);
                } else if (!isSourceWide) {
                    final long sum = Unsafe.getLong(source + NARROW);
                    if (sum != Decimals.DECIMAL64_NULL) {
                        DecimalLimbs.add128(destination, sum < 0 ? -1 : 0, sum);
                    }
                } else {
                    DecimalLimbs.add128(destination, Unsafe.getLong(source), Unsafe.getLong(source + 8));
                }
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                final long value = DecimalLimbs.read(values + ((long) row << shift), shift);
                if (value != nil) {
                    add(stateOf(states, row, offset), value);
                }
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                final long value = DecimalLimbs.read(values + ((long) row << shift), shift);
                if (value != nil) {
                    add(state, value);
                }
            }
        }

        @Override
        public int resultType() {
            return ColumnType.DECIMAL128;
        }

        @Override
        public int stateSize() {
            return 25;
        }

        private static void add(long state, long value) {
            if (Unsafe.getByte(state + FLAG) == 0) {
                final long sum = Unsafe.getLong(state + NARROW);
                if (sum == Decimals.DECIMAL64_NULL) {
                    Unsafe.putLong(state + NARROW, value);
                } else {
                    addNarrow64(state, state + NARROW, state + FLAG, value, sum);
                }
            } else {
                DecimalLimbs.add128(state, value < 0 ? -1 : 0, value);
            }
        }
    }

    /**
     * The sum of a DECIMAL256: NULL until a value reaches it; a sum past 256 bits fails the query at the row, and one
     * past the precision fails the group's result, as {@code SumDecimal256GroupByFunction} raises them.
     */
    private static final class Sum256 implements AggregateKernel {
        private final Decimal256 decimal256 = new Decimal256();
        private final int position;

        Sum256(int position) {
            this.position = position;
        }

        @Override
        public void addRows(long state, long rows) {
            throw new UnsupportedOperationException("sum() reads its argument");
        }

        @Override
        public int argumentType() {
            return ColumnType.DECIMAL256;
        }

        @Override
        public void empty(long state) {
            Decimal256.putNull(state);
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            throw new UnsupportedOperationException("sum() of DECIMAL256 can fail to finish a group, see finish(..., ColumnBuffer)");
        }

        @Override
        public void finish(long states, long offset, int count, ColumnBuffer output) {
            for (int i = 0; i < count; i++) {
                final long state = stateOf(states, i, offset);
                decimal256.ofRawAddress(state);
                if (!decimal256.isNull() && decimal256.hasOverflowed()) {
                    output.appendFailedValue(i, position, "sum aggregation failed: an overflow occurred");
                } else {
                    ColumnBuffer.copyValue(state, output.appendFixedRows(1), 5);
                }
            }
        }

        @Override
        public void first(long states, long offset, long values, long rows, int count) {
            for (int i = 0; i < count; i++) {
                final int row = Unsafe.getInt(rows + ((long) i << 2));
                ColumnBuffer.copyValue(values + ((long) row << 5), stateOf(states, row, offset), 5);
            }
        }

        @Override
        public boolean isUpdateFallible() {
            return true;
        }

        @Override
        public void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                add(stateOf(destinations, i, offset), stateOf(sources, i, offset));
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                add(stateOf(states, row, offset), values + ((long) row << 5));
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                add(state, values + ((long) row << 5));
            }
        }

        @Override
        public int resultType() {
            return ColumnType.DECIMAL256;
        }

        @Override
        public int stateSize() {
            return 32;
        }

        private void add(long state, long value) {
            if (isDecimal256(value)) {
                if (!isDecimal256(state)) {
                    ColumnBuffer.copyValue(value, state, 5);
                } else if (!addChecked256(state, value, state)) {
                    throw failure(position, "sum", OVERFLOW_256);
                }
            }
        }
    }

    /**
     * The sum of a DECIMAL128 as a DECIMAL256: the 256-bit sum it switches to past 128 bits, the 128-bit sum, NULL until
     * a value reaches it, and the switch, as {@code SumDecimal128GroupByFunction} keeps them; the 256-bit sum wraps.
     */
    private static final class Sum256Of128 implements AggregateKernel {
        private static final int FLAG = 48;
        private static final int NARROW = 32;

        @Override
        public void addRows(long state, long rows) {
            throw new UnsupportedOperationException("sum() reads its argument");
        }

        @Override
        public int argumentType() {
            return ColumnType.DECIMAL128;
        }

        @Override
        public void empty(long state) {
            Decimal256.putNull(state);
            Decimal128.putNull(state + NARROW);
            Unsafe.putByte(state + FLAG, (byte) 0);
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                final long state = stateOf(states, i, offset);
                final long result = output + ((long) i << 5);
                if (Unsafe.getByte(state + FLAG) != 0) {
                    ColumnBuffer.copyValue(state, result, 5);
                } else {
                    final long high = Unsafe.getLong(state + NARROW);
                    final long low = Unsafe.getLong(state + NARROW + 8);
                    if (Decimal128.isNull(high, low)) {
                        Decimal256.putNull(result);
                    } else {
                        final long sign = high < 0 ? -1 : 0;
                        Decimal256.put(sign, sign, high, low, result);
                    }
                }
            }
        }

        @Override
        public void first(long states, long offset, long values, long rows, int count) {
            for (int i = 0; i < count; i++) {
                final int row = Unsafe.getInt(rows + ((long) i << 2));
                final long state = stateOf(states, row, offset);
                ColumnBuffer.copyValue(values + ((long) row << 4), state + NARROW, 4);
                Unsafe.putByte(state + FLAG, (byte) 0);
            }
        }

        @Override
        public void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                final long destination = stateOf(destinations, i, offset);
                final long source = stateOf(sources, i, offset);
                final boolean isSourceWide = Unsafe.getByte(source + FLAG) != 0;
                final boolean isDestinationWide = Unsafe.getByte(destination + FLAG) != 0;
                if (!isSourceWide && !isDestinationWide) {
                    final long sourceHigh = Unsafe.getLong(source + NARROW);
                    final long sourceLow = Unsafe.getLong(source + NARROW + 8);
                    final long destinationHigh = Unsafe.getLong(destination + NARROW);
                    final long destinationLow = Unsafe.getLong(destination + NARROW + 8);
                    final boolean isDestinationNull = Decimal128.isNull(destinationHigh, destinationLow);
                    if (!isDestinationNull && !Decimal128.isNull(sourceHigh, sourceLow)) {
                        addNarrow128(destination, destination + NARROW, destination + FLAG, destinationHigh, destinationLow, sourceHigh, sourceLow);
                    } else if (isDestinationNull) {
                        ColumnBuffer.copyValue(source + NARROW, destination + NARROW, 4);
                    }
                } else if (isSourceWide && !isDestinationWide) {
                    final long high = Unsafe.getLong(destination + NARROW);
                    final long low = Unsafe.getLong(destination + NARROW + 8);
                    ColumnBuffer.copyValue(source, destination, 5);
                    if (!Decimal128.isNull(high, low)) {
                        final long sign = high < 0 ? -1 : 0;
                        DecimalLimbs.add256(destination, sign, sign, high, low, 0);
                    }
                    Unsafe.putByte(destination + FLAG, (byte) 1);
                } else if (!isSourceWide) {
                    final long high = Unsafe.getLong(source + NARROW);
                    final long low = Unsafe.getLong(source + NARROW + 8);
                    if (!Decimal128.isNull(high, low)) {
                        final long sign = high < 0 ? -1 : 0;
                        DecimalLimbs.add256(destination, sign, sign, high, low, 0);
                    }
                } else {
                    DecimalLimbs.add256(destination, Unsafe.getLong(source), Unsafe.getLong(source + 8), Unsafe.getLong(source + 16), Unsafe.getLong(source + 24), 0);
                }
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                add(stateOf(states, row, offset), values + ((long) row << 4));
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                add(state, values + ((long) row << 4));
            }
        }

        @Override
        public int resultType() {
            return ColumnType.DECIMAL256;
        }

        @Override
        public int stateSize() {
            return 49;
        }

        private static void add(long state, long value) {
            final long high = Unsafe.getLong(value);
            final long low = Unsafe.getLong(value + 8);
            if (Decimal128.isNull(high, low)) {
                return;
            }
            if (Unsafe.getByte(state + FLAG) == 0) {
                final long sumHigh = Unsafe.getLong(state + NARROW);
                final long sumLow = Unsafe.getLong(state + NARROW + 8);
                if (Decimal128.isNull(sumHigh, sumLow)) {
                    Unsafe.putLong(state + NARROW, high);
                    Unsafe.putLong(state + NARROW + 8, low);
                } else {
                    addNarrow128(state, state + NARROW, state + FLAG, sumHigh, sumLow, high, low);
                }
            } else {
                final long sign = high < 0 ? -1 : 0;
                DecimalLimbs.add256(state, sign, sign, high, low, 0);
            }
        }
    }

    /**
     * The sum of a DECIMAL8 or DECIMAL16 as a DECIMAL64: a LONG that wraps, NULL until a value reaches it, as
     * {@code SumDecimal8GroupByFunction} and {@code SumDecimal16GroupByFunction} keep it; a sum that lands on NULL
     * reads NULL and restarts at the next value.
     */
    private static final class SumLong implements AggregateKernel {
        private final long nil;
        private final int shift;
        private final int type;

        SumLong(int type, int shift) {
            this.type = type;
            this.shift = shift;
            this.nil = nullOf(shift);
        }

        @Override
        public void addRows(long state, long rows) {
            throw new UnsupportedOperationException("sum() reads its argument");
        }

        @Override
        public int argumentType() {
            return type;
        }

        @Override
        public void empty(long state) {
            Unsafe.putLong(state, Decimals.DECIMAL64_NULL);
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                Unsafe.putLong(output + ((long) i << 3), Unsafe.getLong(stateOf(states, i, offset)));
            }
        }

        @Override
        public void first(long states, long offset, long values, long rows, int count) {
            for (int i = 0; i < count; i++) {
                final int row = Unsafe.getInt(rows + ((long) i << 2));
                final long value = DecimalLimbs.read(values + ((long) row << shift), shift);
                Unsafe.putLong(stateOf(states, row, offset), value == nil ? Decimals.DECIMAL64_NULL : value);
            }
        }

        @Override
        public void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                final long sum = Unsafe.getLong(stateOf(sources, i, offset));
                if (sum != Decimals.DECIMAL64_NULL) {
                    final long destination = stateOf(destinations, i, offset);
                    final long current = Unsafe.getLong(destination);
                    Unsafe.putLong(destination, current == Decimals.DECIMAL64_NULL ? sum : sum + current);
                }
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                final long value = DecimalLimbs.read(values + ((long) row << shift), shift);
                if (value != nil) {
                    final long state = stateOf(states, row, offset);
                    final long sum = Unsafe.getLong(state);
                    Unsafe.putLong(state, (sum == Decimals.DECIMAL64_NULL ? 0 : sum) + value);
                }
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            long sum = Unsafe.getLong(state);
            for (int row = lo; row < hi; row++) {
                final long value = DecimalLimbs.read(values + ((long) row << shift), shift);
                if (value != nil) {
                    sum = (sum == Decimals.DECIMAL64_NULL ? 0 : sum) + value;
                }
            }
            Unsafe.putLong(state, sum);
        }

        @Override
        public int resultType() {
            return ColumnType.DECIMAL64;
        }

        @Override
        public int stateSize() {
            return 8;
        }
    }
}
