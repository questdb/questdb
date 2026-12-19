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
import io.questdb.griffin.engine.functions.window.AvgDecimalRescaleWindowFunctionFactory;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimal64;
import io.questdb.std.NumericException;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

/**
 * The frame aggregates of windows over DECIMAL values: sum(), avg() and avg(x, scale), over the frame shapes of
 * {@link WindowFrameKernels}, as legacy's classes of each input width evaluate them:
 * <ul>
 *     <li>a sum keeps the scale of its values, in a DECIMAL64 for DECIMAL8 and DECIMAL16 values, which wraps, a
 *     DECIMAL128 for DECIMAL32 and DECIMAL64 values and a DECIMAL256 for wider ones; a sum past 38 digits, or past 76
 *     for DECIMAL128 and DECIMAL256 values, fails;</li>
 *     <li>avg() divides the sum by the count of its values with HALF_EVEN rounding into the values' type, in a long that
 *     wraps for DECIMAL8 to DECIMAL32 values, and fails as the sum of the same values fails;</li>
 *     <li>avg(x, scale) divides a sum of 76 digits into the scale the call names, failing as legacy's division fails.</li>
 * </ul>
 * A NULL value contributes nothing, and a frame of no values is NULL. The kernels keep every sum in 256 bits and check
 * it where legacy checks its accumulator of the width: after each value a frame adds, and as a sum is written, which
 * catches a sliding sum that a value leaving its frame took past the limit. A failing result fails the window with
 * legacy's error at the call's argument, after the rows before it on the streaming path.
 */
final class WindowDecimalKernels {
    static final int AVG = 0;
    static final int AVG_RESCALE = 1;
    static final int SUM = 2;
    private static final String AVG_FAILURE = "avg aggregation failed: ";
    // the most significant limbs of the largest unscaled values of 38 and 76 digits, and of their negations
    private static final long MAX_38_HIGH = Decimal128.MAX_VALUE.getHigh();
    private static final long MAX_76_HIGH = Decimal256.MAX_VALUE.getHh();
    private static final long MIN_38_HIGH = Decimal128.MIN_VALUE.getHigh();
    private static final long MIN_76_HIGH = Decimal256.MIN_VALUE.getHh();
    private static final String OVERFLOW = "an overflow occurred";
    private static final String SUM_FAILURE = "sum aggregation failed: ";

    private WindowDecimalKernels() {
    }

    /**
     * The kernel of family {@code op} over DECIMAL values of {@code type} in {@code frame}, writing results of
     * {@code resultType}, whose scale avg(x, scale) divides into; its errors name {@code position}.
     */
    static WindowKernel accumulate(int op, int type, int resultType, WindowFrame frame, int position) {
        return new Accumulate(op, type, resultType, frame, position);
    }

    /**
     * Whether the 256 bits at {@code address} are past the largest unscaled value of {@code digits} digits, 38 or 76,
     * either way.
     */
    private static boolean isOverflow(long address, int digits) {
        final long hh = Unsafe.getLong(address);
        final long hl = Unsafe.getLong(address + 8);
        final long lh = Unsafe.getLong(address + 16);
        final long ll = Unsafe.getLong(address + 24);
        if (digits == 38) {
            // a third limb strictly within the bounds' decides alone
            if (hh == 0 && hl == 0 && lh >= 0 && lh < MAX_38_HIGH || hh == -1 && hl == -1 && lh < 0 && lh > MIN_38_HIGH) {
                return false;
            }
            return Decimal256.compare(hh, hl, lh, ll, 0, 0, MAX_38_HIGH, Decimal128.MAX_VALUE.getLow()) > 0
                    || Decimal256.compare(hh, hl, lh, ll, -1, -1, MIN_38_HIGH, Decimal128.MIN_VALUE.getLow()) < 0;
        }
        // a first limb strictly within the bounds' decides alone
        if (hh < MAX_76_HIGH && hh > MIN_76_HIGH) {
            return false;
        }
        return Decimal256.compare(hh, hl, lh, ll, MAX_76_HIGH, Decimal256.MAX_VALUE.getHl(), Decimal256.MAX_VALUE.getLh(), Decimal256.MAX_VALUE.getLl()) > 0
                || Decimal256.compare(hh, hl, lh, ll, MIN_76_HIGH, Decimal256.MIN_VALUE.getHl(), Decimal256.MIN_VALUE.getLh(), Decimal256.MIN_VALUE.getLl()) < 0;
    }

    /**
     * sum(), avg() and avg(x, scale) over DECIMAL values. A state's accumulator holds the 256 bits of the sum of the
     * frame's values that are not NULL, from the most significant limb, and their count.
     */
    static final class Accumulate extends WindowFrameKernels.Frame {
        static final int COUNT = 4 * Long.BYTES;
        private static final int ACCUMULATOR_SIZE = COUNT + Long.BYTES;
        // the streaming state past the accumulator: the rows of the partition, its ring, and for a RANGE frame the
        // position after the ring's last entry and the first position the frame does not hold
        static final int ROW = ACCUMULATOR_SIZE;
        static final int RING = ROW + Long.BYTES;
        static final int END = RING + WindowRing.SIZE;
        static final int FRAME_END = END + Long.BYTES;
        private static final int STATE_SIZE = FRAME_END + Long.BYTES;
        final int op;
        private final int argumentScale;
        private final Decimal128 decimal128 = new Decimal128();
        private final Decimal256 decimal256 = new Decimal256();
        private final Decimal64 decimal64 = new Decimal64();
        // the digits past which a sum fails as a value adds to it, 0 for a sum that wraps
        private final int digits;
        private final int inputShift;
        final int inputTag;
        private final int outputShift;
        private final int outputTag;
        private final int position;
        private final Decimal256 quotient = new Decimal256();
        // a RANGE ring's record: a timestamp and a value
        private final int recordSize;
        private final int targetScale;
        private final int width;
        private @Nullable CairoException failure;

        Accumulate(int op, int type, int resultType, WindowFrame frame, int position) {
            super(frame);
            this.op = op;
            this.inputTag = ColumnType.tagOf(type);
            this.inputShift = ColumnType.pow2SizeOf(type);
            this.width = 1 << inputShift;
            this.outputTag = ColumnType.tagOf(resultType);
            this.outputShift = ColumnType.pow2SizeOf(resultType);
            this.argumentScale = ColumnType.getDecimalScale(type);
            this.targetScale = ColumnType.getDecimalScale(resultType);
            this.position = position;
            this.recordSize = Long.BYTES + Math.max(width, Long.BYTES);
            this.digits = switch (inputTag) {
                case ColumnType.DECIMAL8, ColumnType.DECIMAL16 -> op == AVG_RESCALE ? 76 : 0;
                case ColumnType.DECIMAL32 -> op == AVG_RESCALE ? 76 : op == SUM ? 38 : 0;
                case ColumnType.DECIMAL64 -> op == AVG_RESCALE ? 76 : 38;
                default -> 76;
            };
        }

        @Override
        public void evaluate(Run run) {
            assert shape == WindowFrameKernels.FOLLOWING;
            final long state = run.state;
            final int lo = run.lo;
            final int count = run.hi - lo;
            final long following = hi;
            initialize(state);
            for (int i = 0; i < count; i++) {
                if (!add(state, readFollowingValue(run, ordinal(run, lo + i)))
                        || i >= following && !write(state, result(run, (int) (lo + i - following)))) {
                    throw takeFailure();
                }
                if (innerLo != Long.MIN_VALUE && i + innerLo >= 0) {
                    subtract(state, value(run.values, ordinal(run, (int) (lo + i + innerLo))));
                }
            }
            // from position max(0, count - f) on, frames end at the partition's last row: one that starts at its first
            // row is the frame the last row evaluated, and any other one is evaluated anew from its first row
            final long whole = state + ACCUMULATOR_SIZE;
            Vect.memcpy(whole, state, ACCUMULATOR_SIZE);
            for (long position = Math.max(0, count - following); position < count; position++) {
                final long target = result(run, (int) (lo + position));
                if (position > preceding) {
                    initialize(state);
                    for (long k = position - preceding; k < count; k++) {
                        if (!add(state, readFollowingValue(run, ordinal(run, (int) (lo + k))))) {
                            throw takeFailure();
                        }
                    }
                    if (!write(state, target)) {
                        throw takeFailure();
                    }
                } else if (!write(whole, target)) {
                    throw takeFailure();
                }
            }
        }

        @Override
        public void initialize(long state) {
            Vect.memset(state, ACCUMULATOR_SIZE, 0);
            if (shape == WindowFrameKernels.ROWS || shape == WindowFrameKernels.RANGE) {
                Unsafe.putLong(state + ROW, 0);
                WindowRing.initialize(state + RING);
                if (shape == WindowFrameKernels.RANGE) {
                    Unsafe.putLong(state + END, 0);
                    Unsafe.putLong(state + FRAME_END, 0);
                }
            }
        }

        @Override
        public void raise() {
            throw takeFailure();
        }

        /**
         * Reduces each partition, in the window's order, to the sum of its values, then writes each row's result; a
         * frame that excludes the current row writes the partition's sum less the row's value.
         */
        @Override
        public void reduce(Reduction reduction) {
            final int size = reductionSize();
            for (int p = 0; p < reduction.partitionCount; p++) {
                Vect.memset(reduction.reductions + (long) p * size, ACCUMULATOR_SIZE, 0);
            }
            if (addRows(reduction, 0, reduction.count) < reduction.count) {
                throw takeFailure();
            }
            publish(reduction);
        }

        /** Adds a range of ordered input rows and returns the first failing position, or hi. */
        int addRows(Reduction reduction, int lo, int hi) {
            final boolean running = shape == WindowFrameKernels.RUNNING;
            final int size = stateSize();
            for (int i = lo; i < hi; i++) {
                final int row = reduction.sequenceAt(i);
                final long state = reduction.reductionOf(row, size);
                if (!add(state, value(reduction.values, row))
                        || running && !write(state, reduction.results + ((long) row << outputShift))) {
                    return i;
                }
            }
            return hi;
        }

        /** Writes the completed whole-partition states without reading the operand again. */
        void publish(Reduction reduction) {
            final int size = reductionSize();
            for (int i = 0; i < reduction.count; i++) {
                final int row = reduction.rowAt(i);
                long sum = reduction.reductionOf(row, size);
                if (isExcluding) {
                    // the partition's sum less the row's value, in the second half of the partition's reduction
                    Vect.memcpy(sum + ACCUMULATOR_SIZE, sum, ACCUMULATOR_SIZE);
                    sum += ACCUMULATOR_SIZE;
                    subtract(sum, value(reduction.values, row));
                }
                publishValue(sum, reduction.results + ((long) row << outputShift));
            }
        }

        void publishValue(long sum, long target) {
            if (!write(sum, target)) {
                throw takeFailure();
            }
        }

        @Override
        public int reductionSize() {
            return shape != WindowFrameKernels.WHOLE ? 0 : isExcluding ? 2 * ACCUMULATOR_SIZE : ACCUMULATOR_SIZE;
        }

        @Override
        public int stateSize() {
            return switch (shape) {
                case WindowFrameKernels.CURRENT, WindowFrameKernels.EMPTY -> 0;
                case WindowFrameKernels.WHOLE -> reductionSize();
                // the state of the frame that ends at the current row, and of the last row's frame
                case WindowFrameKernels.FOLLOWING -> 2 * ACCUMULATOR_SIZE;
                case WindowFrameKernels.RANGE -> STATE_SIZE;
                case WindowFrameKernels.ROWS -> END;
                default -> ACCUMULATOR_SIZE;
            };
        }

        @Override
        public int stream(Batch batch, long output) {
            switch (shape) {
                case WindowFrameKernels.WHOLE -> {
                    for (int i = 0; i < batch.count; i++) {
                        final long state = Unsafe.getLong(batch.states + ((long) i << 3)) + batch.offset;
                        if (!add(state, value(batch.values, i))) {
                            return i;
                        }
                    }
                }
                case WindowFrameKernels.EMPTY -> {
                    for (int i = 0; i < batch.count; i++) {
                        WindowValues.putNull(outputTag, output + ((long) i << outputShift));
                    }
                }
                case WindowFrameKernels.CURRENT -> {
                    for (int i = 0; i < batch.count; i++) {
                        if (!writeCurrent(value(batch.values, i), output + ((long) i << outputShift))) {
                            return i;
                        }
                    }
                }
                case WindowFrameKernels.RUNNING -> {
                    for (int i = 0; i < batch.count; i++) {
                        final long state = Unsafe.getLong(batch.states + ((long) i << 3)) + batch.offset;
                        if (!add(state, value(batch.values, i)) || !write(state, output + ((long) i << outputShift))) {
                            return i;
                        }
                    }
                }
                case WindowFrameKernels.ROWS -> {
                    return streamRows(batch, output);
                }
                case WindowFrameKernels.RANGE -> {
                    return streamRange(batch, output);
                }
                default -> throw new AssertionError("a frame that reads rows after the current one does not stream");
            }
            return batch.count;
        }

        /** Width of the accumulated sum in the bound legacy function, before division or rescaling. */
        int sumBytes() {
            return switch (digits) {
                case 0 -> Long.BYTES;
                case 38 -> 2 * Long.BYTES;
                default -> 4 * Long.BYTES;
            };
        }

        /**
         * Adds the value at {@code value}, unless it is NULL, to the accumulator at {@code state}; false when the sum
         * fails, see {@link #takeFailure}.
         */
        boolean add(long state, long value) {
            if (WindowValues.isNull(inputTag, value)) {
                return true;
            }
            switch (inputTag) {
                case ColumnType.DECIMAL8 -> addLong(state, Unsafe.getByte(value), 0);
                case ColumnType.DECIMAL16 -> addLong(state, Unsafe.getShort(value), 0);
                case ColumnType.DECIMAL32 -> addLong(state, Unsafe.getInt(value), 0);
                case ColumnType.DECIMAL64 -> addLong(state, Unsafe.getLong(value), 0);
                case ColumnType.DECIMAL128 -> {
                    final long high = Unsafe.getLong(value);
                    final long sign = high >> 63;
                    DecimalLimbs.add256(state, sign, sign, high, Unsafe.getLong(value + 8), 0);
                }
                default -> DecimalLimbs.add256(state, Unsafe.getLong(value), Unsafe.getLong(value + 8), Unsafe.getLong(value + 16),
                        Unsafe.getLong(value + 24), 0);
            }
            Unsafe.putLong(state + COUNT, Unsafe.getLong(state + COUNT) + 1);
            return digits == 0 || !isOverflow(state, digits) || fail(op == SUM ? SUM_FAILURE : AVG_FAILURE, OVERFLOW);
        }

        private void addLong(long state, long value, long carry) {
            final long sign = value >> 63;
            DecimalLimbs.add256(state, sign, sign, sign, value, carry);
        }

        private boolean fail(String prefix, CharSequence message) {
            failure = CairoException.nonCritical().position(position).put(prefix).put(message);
            return false;
        }

        /**
         * Loads the value at {@code value}, which is not NULL, into {@code sink}.
         */
        private void load(Decimal256 sink, long value) {
            switch (inputTag) {
                case ColumnType.DECIMAL8 -> loadLong(sink, Unsafe.getByte(value));
                case ColumnType.DECIMAL16 -> loadLong(sink, Unsafe.getShort(value));
                case ColumnType.DECIMAL32 -> loadLong(sink, Unsafe.getInt(value));
                case ColumnType.DECIMAL64 -> loadLong(sink, Unsafe.getLong(value));
                case ColumnType.DECIMAL128 -> {
                    final long high = Unsafe.getLong(value);
                    final long sign = high >> 63;
                    sink.ofRaw(sign, sign, high, Unsafe.getLong(value + 8));
                }
                default -> sink.ofRaw(Unsafe.getLong(value), Unsafe.getLong(value + 8), Unsafe.getLong(value + 16), Unsafe.getLong(value + 24));
            }
        }

        private void loadLong(Decimal256 sink, long value) {
            final long sign = value >> 63;
            sink.ofRaw(sign, sign, sign, value);
        }

        /**
         * Writes the 256 bits of {@code hh}, {@code hl}, {@code lh} and {@code ll} at {@code target} as a value of the
         * result's type, which holds them.
         */
        private void put(long target, long hh, long hl, long lh, long ll) {
            switch (outputTag) {
                case ColumnType.DECIMAL8 -> Unsafe.putByte(target, (byte) ll);
                case ColumnType.DECIMAL16 -> Unsafe.putShort(target, (short) ll);
                case ColumnType.DECIMAL32 -> Unsafe.putInt(target, (int) ll);
                case ColumnType.DECIMAL64 -> Unsafe.putLong(target, ll);
                case ColumnType.DECIMAL128 -> {
                    Unsafe.putLong(target, lh);
                    Unsafe.putLong(target + 8, ll);
                }
                default -> {
                    Unsafe.putLong(target, hh);
                    Unsafe.putLong(target + 8, hl);
                    Unsafe.putLong(target + 16, lh);
                    Unsafe.putLong(target + 24, ll);
                }
            }
        }

        private void put(long target, Decimal256 value) {
            put(target, value.getHh(), value.getHl(), value.getLh(), value.getLl());
        }

        /**
         * Writes the average of the {@code count} values whose sum is at {@code state}, as legacy's class of the values'
         * width divides it: a long sum for DECIMAL8 to DECIMAL32 values, 128 bits for DECIMAL64 ones, 256 otherwise.
         */
        private boolean putAverage(long state, long count, long target) {
            try {
                switch (inputTag) {
                    case ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32 ->
                            put(target, 0, 0, 0, DecimalLimbs.average64(decimal64, Unsafe.getLong(state + 24), argumentScale, count));
                    case ColumnType.DECIMAL64 -> {
                        DecimalLimbs.average128(decimal128, Unsafe.getLong(state + 16), Unsafe.getLong(state + 24), argumentScale, count);
                        put(target, 0, 0, 0, decimal128.getLow());
                    }
                    default -> {
                        decimal256.ofRaw(Unsafe.getLong(state), Unsafe.getLong(state + 8), Unsafe.getLong(state + 16), Unsafe.getLong(state + 24));
                        DecimalLimbs.average256(decimal256, argumentScale, count, argumentScale);
                        put(target, decimal256);
                    }
                }
            } catch (NumericException e) {
                return fail(AVG_FAILURE, e.getFlyweightMessage());
            }
            return true;
        }

        /**
         * Writes {@code value}, a sum of {@code count} values, divided by the count into the target scale.
         */
        private boolean putRescaled(Decimal256 value, long count, long target) {
            try {
                AvgDecimalRescaleWindowFunctionFactory.doDivide(value, count, argumentScale, targetScale, position, quotient);
            } catch (CairoException e) {
                failure = e;
                return false;
            }
            put(target, quotient);
            return true;
        }

        private long result(Run run, int position) {
            return run.results + ((long) ordinal(run, position) << outputShift);
        }

        /**
         * The RANGE frame of each row: the partition's ring keeps its rows' timestamps and the values that are not
         * NULL, from the frame's first one, or, from UNBOUNDED PRECEDING, those that did not enter the frame yet. The
         * values too old for the frame leave it, the current one enters the ring, then those whose distance from the
         * current timestamp is within the frame's bounds enter the frame, in timestamp order, each checked as it adds.
         */
        private int streamRange(Batch batch, long output) {
            final long minDiff = -hi;
            final long maxDiff = -lo;
            for (int i = 0; i < batch.count; i++) {
                final long state = Unsafe.getLong(batch.states + ((long) i << 3)) + batch.offset;
                final long ring = state + RING;
                final long timestamp = Unsafe.getLong(batch.timestamps + ((long) i << 3));
                long end = Unsafe.getLong(state + END);
                long frameEnd = Unsafe.getLong(state + FRAME_END);
                long base = WindowRing.baseOf(ring);
                if (lo != Long.MIN_VALUE) {
                    while (base < end && Numbers.saturatedAbsDiff(timestamp, Unsafe.getLong(WindowRing.addressOf(ring, recordSize, base))) > maxDiff) {
                        if (base < frameEnd) {
                            subtract(state, WindowRing.addressOf(ring, recordSize, base) + Long.BYTES);
                        } else {
                            frameEnd = base + 1;
                        }
                        base++;
                        WindowRing.dropBefore(ring, base);
                    }
                }
                final long value = value(batch.values, i);
                if (!WindowValues.isNull(inputTag, value)) {
                    final long record = WindowRing.append(ring, batch.heap, recordSize, end++);
                    Unsafe.putLong(record, timestamp);
                    WindowValues.copy(width, value, record + Long.BYTES);
                }
                Unsafe.putLong(state + END, end);
                if (lo != Long.MIN_VALUE) {
                    for (; frameEnd < end; frameEnd++) {
                        final long record = WindowRing.addressOf(ring, recordSize, frameEnd);
                        final long diff = Numbers.saturatedAbsDiff(Unsafe.getLong(record), timestamp);
                        if (diff > maxDiff || diff < minDiff) {
                            break;
                        }
                        if (!add(state, record + Long.BYTES)) {
                            return i;
                        }
                    }
                } else {
                    while (base < end) {
                        final long record = WindowRing.addressOf(ring, recordSize, base);
                        if (Numbers.saturatedAbsDiff(timestamp, Unsafe.getLong(record)) < minDiff) {
                            break;
                        }
                        if (!add(state, record + Long.BYTES)) {
                            return i;
                        }
                        base++;
                        WindowRing.dropBefore(ring, base);
                    }
                }
                Unsafe.putLong(state + FRAME_END, frameEnd);
                if (!write(state, output + ((long) i << outputShift))) {
                    return i;
                }
            }
            return batch.count;
        }

        /**
         * The ROWS frame of each row: the value entering it, the current one or the one -hi rows back, is added and
         * checked, the result written, then the value -lo rows back, which leaves the frame of the next row,
         * subtracted. A partition's ring keeps the values of its rows from the oldest one a next frame reads.
         */
        private int streamRows(Batch batch, long output) {
            for (int i = 0; i < batch.count; i++) {
                final long state = Unsafe.getLong(batch.states + ((long) i << 3)) + batch.offset;
                final long ring = state + RING;
                final long row = Unsafe.getLong(state + ROW);
                final long value = value(batch.values, i);
                if (hi == 0 && !add(state, value) || hi != 0 && row + hi >= 0 && !add(state, WindowRing.addressOf(ring, width, row + hi))
                        || !write(state, output + ((long) i << outputShift))) {
                    return i;
                }
                if (lo != Long.MIN_VALUE && row + lo >= 0) {
                    subtract(state, WindowRing.addressOf(ring, width, row + lo));
                }
                WindowValues.copy(width, value, WindowRing.append(ring, batch.heap, width, row));
                Unsafe.putLong(state + ROW, row + 1);
                WindowRing.dropBefore(ring, row + 1 + (lo != Long.MIN_VALUE ? lo : hi));
            }
            return batch.count;
        }

        /**
         * Subtracts the value at {@code value}, unless it is NULL, from the accumulator at {@code state}, unchecked as
         * legacy subtracts it.
         */
        private void subtract(long state, long value) {
            if (WindowValues.isNull(inputTag, value)) {
                return;
            }
            // the two's complement of the value, added
            switch (inputTag) {
                case ColumnType.DECIMAL8 -> addLong(state, ~(long) Unsafe.getByte(value), 1);
                case ColumnType.DECIMAL16 -> addLong(state, ~(long) Unsafe.getShort(value), 1);
                case ColumnType.DECIMAL32 -> addLong(state, ~(long) Unsafe.getInt(value), 1);
                case ColumnType.DECIMAL64 -> addLong(state, ~Unsafe.getLong(value), 1);
                case ColumnType.DECIMAL128 -> {
                    final long high = Unsafe.getLong(value);
                    final long sign = ~(high >> 63);
                    DecimalLimbs.add256(state, sign, sign, ~high, ~Unsafe.getLong(value + 8), 1);
                }
                default -> DecimalLimbs.add256(state, ~Unsafe.getLong(value), ~Unsafe.getLong(value + 8), ~Unsafe.getLong(value + 16),
                        ~Unsafe.getLong(value + 24), 1);
            }
            Unsafe.putLong(state + COUNT, Unsafe.getLong(state + COUNT) - 1);
        }

        /**
         * The failure of the result that failed last, which it hands out once.
         */
        CairoException takeFailure() {
            final CairoException e = failure;
            assert e != null;
            failure = null;
            return e;
        }

        private long readFollowingValue(Run run, int row) {
            if (run.readFollowingInput != null) {
                run.readFollowingInput.accept(row);
            }
            return value(run.values, row);
        }

        private long value(long values, int row) {
            return values + ((long) row << inputShift);
        }

        /**
         * Writes the result of the accumulator at {@code state} at {@code target}: NULL without values, otherwise the
         * sum, which a sum checks, or the average; false when it fails, see {@link #takeFailure}.
         */
        private boolean write(long state, long target) {
            final long count = Unsafe.getLong(state + COUNT);
            if (count == 0) {
                WindowValues.putNull(outputTag, target);
                return true;
            }
            switch (op) {
                case SUM -> {
                    if (digits > 0 && isOverflow(state, digits)) {
                        return fail(SUM_FAILURE, OVERFLOW);
                    }
                    put(target, Unsafe.getLong(state), Unsafe.getLong(state + 8), Unsafe.getLong(state + 16), Unsafe.getLong(state + 24));
                    return true;
                }
                case AVG -> {
                    return putAverage(state, count, target);
                }
                default -> {
                    decimal256.ofRaw(Unsafe.getLong(state), Unsafe.getLong(state + 8), Unsafe.getLong(state + 16), Unsafe.getLong(state + 24));
                    return putRescaled(decimal256, count, target);
                }
            }
        }

        /**
         * Writes the result of a frame of the current row alone, as legacy's class of that frame writes it: a sum
         * widens the value, avg() passes it on, and avg(x, scale) divides it into the target scale.
         */
        private boolean writeCurrent(long value, long target) {
            if (WindowValues.isNull(inputTag, value)) {
                WindowValues.putNull(outputTag, target);
                return true;
            }
            switch (op) {
                case SUM -> {
                    load(decimal256, value);
                    put(target, decimal256);
                    return true;
                }
                case AVG -> {
                    WindowValues.copy(width, value, target);
                    return true;
                }
                default -> {
                    load(decimal256, value);
                    return putRescaled(decimal256, 1, target);
                }
            }
        }
    }
}
