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

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.std.Interval;
import io.questdb.std.Long256;
import io.questdb.std.Long256Impl;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;

/**
 * The readers of the wide operands an expression reads, for each typed protocol one per {@link OperandSource}: a
 * column of the input, a row-independent value and the value of a function; a kernel operand is the kernel itself, see
 * {@link BatchExpressionCompiler#value128}. This class holds the UUID and LONG128, LONG256 and INTERVAL readers;
 * {@link BatchDecimalInput} and {@link BatchArrayOperand} hold the decimal and array readers.
 */
final class BatchWideInput {
    private BatchWideInput() {
    }

    /**
     * A column of the input, which {@link #bind} reads from each batch: flat, mapped through the view's rows, or absent.
     */
    abstract static class Column implements BatchKernel.Bound {
        private final int index;
        // the size of a value as a power of two, or -1 for a value of variable size
        private final int shift;
        private long data;
        private long flat;
        private ColumnView view;

        Column(int index, int shift) {
            this.index = index;
            this.shift = shift;
        }

        @Override
        public void bind(BatchView input) {
            // no reader of a column binds the rows of a deferred projection, see BatchExpression#bind
            assert input.deferredProjection == null;
            view = input.getColumn(index);
            data = shift >= 0 ? view.getDataAddress() : 0;
            flat = shift >= 0 ? view.contiguousAddress(shift) : 0;
        }

        @Override
        public void release() {
            data = 0;
            flat = 0;
            view = null;
        }

        /** The address of the value of {@code row}, 0 for an absent column. */
        final long address(int row) {
            if (flat != 0) {
                return flat + ((long) row << shift);
            }
            return data == 0 ? 0 : data + (view.physicalRow(row) << shift);
        }

        final ColumnView view() {
            return view;
        }
    }

    /** A UUID or LONG128 column of the input. */
    static final class Column128 extends Column implements Value128Kernel {
        Column128(int index) {
            super(index, 4);
        }

        @Override
        public long hi(int row) {
            final long address = address(row);
            return address != 0 ? Unsafe.getLong(address + Long.BYTES) : Numbers.LONG_NULL;
        }

        @Override
        public long lo(int row) {
            final long address = address(row);
            return address != 0 ? Unsafe.getLong(address) : Numbers.LONG_NULL;
        }
    }

    /** A LONG256 column of the input. */
    static final class Column256 extends Column implements Long256Kernel {
        private final Long256Impl a = new Long256Impl();
        private final Long256Impl b = new Long256Impl();

        Column256(int index) {
            super(index, 5);
        }

        @Override
        public Long256 long256(int row, boolean secondary) {
            final long address = address(row);
            if (address == 0) {
                return Long256Impl.NULL_LONG256;
            }
            final Long256Impl value = secondary ? b : a;
            value.setAll(Unsafe.getLong(address), Unsafe.getLong(address + 8), Unsafe.getLong(address + 16), Unsafe.getLong(address + 24));
            return value;
        }
    }

    /** An INTERVAL column of the input. */
    static final class ColumnInterval extends Column implements IntervalKernel {
        private final Interval value = new Interval();

        ColumnInterval(int index) {
            super(index, 4);
        }

        @Override
        public Interval interval(int row) {
            final long address = address(row);
            return address != 0 ? value.of(Unsafe.getLong(address), Unsafe.getLong(address + Long.BYTES))
                    : value.of(Numbers.LONG_NULL, Numbers.LONG_NULL);
        }
    }

    /** The UUID or LONG128 value of a function, read for each row. */
    static final class Call128 implements Value128Kernel {
        private final BatchOperands.FunctionInput input;

        Call128(BatchOperands.FunctionInput input) {
            this.input = input;
        }

        @Override
        public long hi(int row) {
            return input.function.getLong128Hi(input.record(row));
        }

        @Override
        public long lo(int row) {
            return input.function.getLong128Lo(input.record(row));
        }
    }

    /** The LONG256 value of a function, read for each row. */
    static final class Call256 implements Long256Kernel {
        private final BatchOperands.FunctionInput input;

        Call256(BatchOperands.FunctionInput input) {
            this.input = input;
        }

        @Override
        public Long256 long256(int row, boolean secondary) {
            final Record record = input.record(row);
            return secondary ? input.function.getLong256B(record) : input.function.getLong256A(record);
        }
    }

    /** The INTERVAL value of a function, read for each row. */
    static final class CallInterval implements IntervalKernel {
        private final BatchOperands.FunctionInput input;

        CallInterval(BatchOperands.FunctionInput input) {
            this.input = input;
        }

        @Override
        public Interval interval(int row) {
            return input.function.getInterval(input.record(row));
        }
    }

    /** A row-independent UUID or LONG128 value. */
    static final class Value128 implements Value128Kernel, RowIndependentValue {
        private long hi = Numbers.LONG_NULL;
        private long lo = Numbers.LONG_NULL;

        @Override
        public long hi(int row) {
            return hi;
        }

        @Override
        public long lo(int row) {
            return lo;
        }

        @Override
        public void read(Function value) {
            lo = value.getLong128Lo(null);
            hi = value.getLong128Hi(null);
        }
    }

    /** A row-independent LONG256 value. */
    static final class Value256 implements Long256Kernel, RowIndependentValue {
        private final Long256Impl value = new Long256Impl();

        Value256() {
            value.copyFrom(Long256Impl.NULL_LONG256);
        }

        @Override
        public Long256 long256(int row, boolean secondary) {
            return value;
        }

        @Override
        public void read(Function value) {
            this.value.copyFrom(value.getLong256A(null));
        }
    }

    /** A row-independent INTERVAL value. */
    static final class ValueInterval implements IntervalKernel, RowIndependentValue {
        private final Interval value = new Interval(Numbers.LONG_NULL, Numbers.LONG_NULL);

        @Override
        public Interval interval(int row) {
            return value;
        }

        @Override
        public void read(Function value) {
            final Interval interval = value.getInterval(null);
            this.value.of(interval.getLo(), interval.getHi());
        }
    }
}
