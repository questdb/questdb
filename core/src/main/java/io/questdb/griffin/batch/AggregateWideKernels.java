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
import io.questdb.cairo.TableUtils;
import io.questdb.griffin.batch.kernel.AggregateKernels;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimals;
import io.questdb.std.Long256;
import io.questdb.std.Long256Impl;
import io.questdb.std.Unsafe;
import io.questdb.std.Uuid;

/**
 * The kernels of count() over the types whose values are wider than a LONG, are text, are SYMBOL keys or are DECIMALs,
 * and of sum() over LONG256. A count's state is a LONG: a group starts at 1 or 0 by whether its first value is NULL, adds
 * 1 per value that is not, and merges by adding, as legacy's {@code AbstractCountGroupByFunction} does. A value of a
 * 16 or 32 byte type lies in the batch as its column stores it: DECIMAL128 high then low, DECIMAL256 from its highest
 * limb, UUID low then high, LONG256 from its lowest limb.
 */
public enum AggregateWideKernels implements AggregateKernel {
    CountDecimal8(ColumnType.DECIMAL8) {
        @Override
        public void first(long states, long offset, long values, long rows, int count) {
            for (int i = 0; i < count; i++) {
                final int row = Unsafe.getInt(rows + ((long) i << 2));
                start(states, offset, row, Unsafe.getByte(values + row) != Decimals.DECIMAL8_NULL);
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                if (Unsafe.getByte(values + row) != Decimals.DECIMAL8_NULL) {
                    increment(states, offset, row);
                }
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            long count = Unsafe.getLong(state);
            for (int row = lo; row < hi; row++) {
                if (Unsafe.getByte(values + row) != Decimals.DECIMAL8_NULL) {
                    count++;
                }
            }
            Unsafe.putLong(state, count);
        }
    },
    CountDecimal16(ColumnType.DECIMAL16) {
        @Override
        public void first(long states, long offset, long values, long rows, int count) {
            for (int i = 0; i < count; i++) {
                final int row = Unsafe.getInt(rows + ((long) i << 2));
                start(states, offset, row, Unsafe.getShort(values + ((long) row << 1)) != Decimals.DECIMAL16_NULL);
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                if (Unsafe.getShort(values + ((long) row << 1)) != Decimals.DECIMAL16_NULL) {
                    increment(states, offset, row);
                }
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            long count = Unsafe.getLong(state);
            for (int row = lo; row < hi; row++) {
                if (Unsafe.getShort(values + ((long) row << 1)) != Decimals.DECIMAL16_NULL) {
                    count++;
                }
            }
            Unsafe.putLong(state, count);
        }
    },
    // DECIMAL32's NULL is INT's: the values count as count(INT) counts them
    CountDecimal32(ColumnType.DECIMAL32) {
        @Override
        public void first(long states, long offset, long values, long rows, int count) {
            AggregateKernels.CountInt.first(states, offset, values, rows, count);
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            AggregateKernels.CountInt.next(states, offset, values, count);
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            AggregateKernels.CountInt.reduce(state, values, lo, hi);
        }
    },
    // DECIMAL64's NULL is LONG's: the values count as count(LONG) counts them
    CountDecimal64(ColumnType.DECIMAL64) {
        @Override
        public void first(long states, long offset, long values, long rows, int count) {
            AggregateKernels.CountLong.first(states, offset, values, rows, count);
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            AggregateKernels.CountLong.next(states, offset, values, count);
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            AggregateKernels.CountLong.reduce(state, values, lo, hi);
        }
    },
    CountDecimal128(ColumnType.DECIMAL128) {
        @Override
        public void first(long states, long offset, long values, long rows, int count) {
            for (int i = 0; i < count; i++) {
                final int row = Unsafe.getInt(rows + ((long) i << 2));
                start(states, offset, row, isDecimal128(values, row));
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                if (isDecimal128(values, row)) {
                    increment(states, offset, row);
                }
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            long count = Unsafe.getLong(state);
            for (int row = lo; row < hi; row++) {
                if (isDecimal128(values, row)) {
                    count++;
                }
            }
            Unsafe.putLong(state, count);
        }
    },
    CountDecimal256(ColumnType.DECIMAL256) {
        @Override
        public void first(long states, long offset, long values, long rows, int count) {
            for (int i = 0; i < count; i++) {
                final int row = Unsafe.getInt(rows + ((long) i << 2));
                start(states, offset, row, isDecimal256(values, row));
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                if (isDecimal256(values, row)) {
                    increment(states, offset, row);
                }
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            long count = Unsafe.getLong(state);
            for (int row = lo; row < hi; row++) {
                if (isDecimal256(values, row)) {
                    count++;
                }
            }
            Unsafe.putLong(state, count);
        }
    },
    CountLong256(ColumnType.LONG256) {
        @Override
        public void first(long states, long offset, long values, long rows, int count) {
            for (int i = 0; i < count; i++) {
                final int row = Unsafe.getInt(rows + ((long) i << 2));
                start(states, offset, row, isLong256(values, row));
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                if (isLong256(values, row)) {
                    increment(states, offset, row);
                }
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            long count = Unsafe.getLong(state);
            for (int row = lo; row < hi; row++) {
                if (isLong256(values, row)) {
                    count++;
                }
            }
            Unsafe.putLong(state, count);
        }
    },
    CountString(ColumnType.STRING) {
        @Override
        public void first(long states, long offset, long values, long rows, int count) {
            firstSize(states, offset, values, rows, count, false);
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            nextSize(states, offset, values, count, false);
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            reduceSize(state, values, lo, hi, false);
        }
    },
    // a SYMBOL value is its key, whose NULL, SymbolTable.VALUE_IS_NULL, is INT's: the keys count as count(INT) counts them
    CountSymbol(ColumnType.SYMBOL) {
        @Override
        public void first(long states, long offset, long values, long rows, int count) {
            AggregateKernels.CountInt.first(states, offset, values, rows, count);
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            AggregateKernels.CountInt.next(states, offset, values, count);
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            AggregateKernels.CountInt.reduce(state, values, lo, hi);
        }
    },
    CountUuid(ColumnType.UUID) {
        @Override
        public void first(long states, long offset, long values, long rows, int count) {
            for (int i = 0; i < count; i++) {
                final int row = Unsafe.getInt(rows + ((long) i << 2));
                start(states, offset, row, isUuid(values, row));
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                if (isUuid(values, row)) {
                    increment(states, offset, row);
                }
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            long count = Unsafe.getLong(state);
            for (int row = lo; row < hi; row++) {
                if (isUuid(values, row)) {
                    count++;
                }
            }
            Unsafe.putLong(state, count);
        }
    },
    CountVarchar(ColumnType.VARCHAR) {
        @Override
        public void first(long states, long offset, long values, long rows, int count) {
            firstSize(states, offset, values, rows, count, true);
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            nextSize(states, offset, values, count, true);
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            reduceSize(state, values, lo, hi, true);
        }
    },
    /**
     * sum(LONG256): the sum wraps modulo 2^256 and starts at the first value that is not NULL, as legacy's
     * {@code SumLong256GroupByFunction} adds through {@code Long256Util.add}; a sum that wraps onto NULL reads NULL and
     * restarts at the next value.
     */
    SumLong256(ColumnType.LONG256, ColumnType.LONG256, Long256.BYTES) {
        @Override
        public void empty(long state) {
            Long256Impl.putNull(state);
        }

        @Override
        public void finish(long states, long offset, int count, long output) {
            for (int i = 0; i < count; i++) {
                ColumnBuffer.copyValue(Unsafe.getLong(states + ((long) i << 3)) + offset, output + ((long) i << 5), 5);
            }
        }

        @Override
        public void first(long states, long offset, long values, long rows, int count) {
            for (int i = 0; i < count; i++) {
                final int row = Unsafe.getInt(rows + ((long) i << 2));
                ColumnBuffer.copyValue(values + ((long) row << 5), Unsafe.getLong(states + ((long) row << 3)) + offset, 5);
            }
        }

        @Override
        public void merge(long destinations, long sources, long offset, int count) {
            for (int i = 0; i < count; i++) {
                final long source = Unsafe.getLong(sources + ((long) i << 3)) + offset;
                if (isLong256(source)) {
                    addLong256(Unsafe.getLong(destinations + ((long) i << 3)) + offset, source);
                }
            }
        }

        @Override
        public void next(long states, long offset, long values, int count) {
            for (int row = 0; row < count; row++) {
                final long value = values + ((long) row << 5);
                if (isLong256(value)) {
                    addLong256(Unsafe.getLong(states + ((long) row << 3)) + offset, value);
                }
            }
        }

        @Override
        public void reduce(long state, long values, int lo, int hi) {
            for (int row = lo; row < hi; row++) {
                final long value = values + ((long) row << 5);
                if (isLong256(value)) {
                    addLong256(state, value);
                }
            }
        }
    };

    private final int argumentType;
    private final int resultType;
    private final int stateSize;

    AggregateWideKernels(int argumentType) {
        this(argumentType, ColumnType.LONG, Long.BYTES);
    }

    AggregateWideKernels(int argumentType, int resultType, int stateSize) {
        this.argumentType = argumentType;
        this.resultType = resultType;
        this.stateSize = stateSize;
    }

    @Override
    public void addRows(long state, long rows) {
        throw new UnsupportedOperationException(name() + " reads its argument");
    }

    @Override
    public int argumentType() {
        return argumentType;
    }

    /**
     * The empty state of a count, 0; {@link #SumLong256} has its own.
     */
    @Override
    public void empty(long state) {
        Unsafe.putLong(state, 0);
    }

    /**
     * The result of a count, its state; {@link #SumLong256} has its own.
     */
    @Override
    public void finish(long states, long offset, int count, long output) {
        for (int i = 0; i < count; i++) {
            Unsafe.putLong(output + ((long) i << 3), Unsafe.getLong(Unsafe.getLong(states + ((long) i << 3)) + offset));
        }
    }

    /**
     * The merge of two counts; {@link #SumLong256} has its own.
     */
    @Override
    public void merge(long destinations, long sources, long offset, int count) {
        for (int i = 0; i < count; i++) {
            final long source = Unsafe.getLong(Unsafe.getLong(sources + ((long) i << 3)) + offset);
            if (source > 0) {
                final long destination = Unsafe.getLong(destinations + ((long) i << 3)) + offset;
                final long current = Unsafe.getLong(destination);
                Unsafe.putLong(destination, current > 0 ? current + source : source);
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
     * Adds the LONG256 at {@code value} to the sum at {@code state}, which a NULL sum takes as it is.
     */
    private static void addLong256(long state, long value) {
        if (!isLong256(state)) {
            ColumnBuffer.copyValue(value, state, 5);
            return;
        }
        // the carries of Long256Util.add
        final long v0 = Unsafe.getLong(value);
        final long v1 = Unsafe.getLong(value + 8);
        final long v2 = Unsafe.getLong(value + 16);
        final long v3 = Unsafe.getLong(value + 24);
        final long s0 = Unsafe.getLong(state);
        final long s1 = Unsafe.getLong(state + 8);
        final long s2 = Unsafe.getLong(state + 16);
        final long s3 = Unsafe.getLong(state + 24);
        final long l0 = v0 + s0;
        long carry = ((v0 & s0) | ((v0 | s0) & ~l0)) >>> 63;
        final long l1 = v1 + s1 + carry;
        carry = ((v1 & s1) | ((v1 | s1) & ~l1)) >>> 63;
        final long l2 = v2 + s2 + carry;
        carry = ((v2 & s2) | ((v2 | s2) & ~l2)) >>> 63;
        Unsafe.putLong(state, l0);
        Unsafe.putLong(state + 8, l1);
        Unsafe.putLong(state + 16, l2);
        Unsafe.putLong(state + 24, v3 + s3 + carry);
    }

    private static void firstSize(long states, long offset, long values, long rows, int count, boolean isVarchar) {
        for (int i = 0; i < count; i++) {
            final int row = Unsafe.getInt(rows + ((long) i << 2));
            start(states, offset, row, AggregateArguments.sizeAt(values, row, isVarchar) != TableUtils.NULL_LEN);
        }
    }

    private static void increment(long states, long offset, int row) {
        final long state = Unsafe.getLong(states + ((long) row << 3)) + offset;
        Unsafe.putLong(state, Unsafe.getLong(state) + 1);
    }

    private static boolean isDecimal128(long values, int row) {
        final long value = values + ((long) row << 4);
        return !Decimal128.isNull(Unsafe.getLong(value), Unsafe.getLong(value + 8));
    }

    private static boolean isDecimal256(long values, int row) {
        final long value = values + ((long) row << 5);
        return !Decimal256.isNull(Unsafe.getLong(value), Unsafe.getLong(value + 8), Unsafe.getLong(value + 16), Unsafe.getLong(value + 24));
    }

    private static boolean isLong256(long values, int row) {
        return isLong256(values + ((long) row << 5));
    }

    /**
     * Whether the LONG256 at {@code value} is not NULL.
     */
    private static boolean isLong256(long value) {
        return !Long256Impl.isNull(Unsafe.getLong(value), Unsafe.getLong(value + 8), Unsafe.getLong(value + 16), Unsafe.getLong(value + 24));
    }

    private static boolean isUuid(long values, int row) {
        final long value = values + ((long) row << 4);
        return !Uuid.isNull(Unsafe.getLong(value), Unsafe.getLong(value + 8));
    }

    private static void nextSize(long states, long offset, long values, int count, boolean isVarchar) {
        for (int row = 0; row < count; row++) {
            if (AggregateArguments.sizeAt(values, row, isVarchar) != TableUtils.NULL_LEN) {
                increment(states, offset, row);
            }
        }
    }

    private static void reduceSize(long state, long values, int lo, int hi, boolean isVarchar) {
        long count = Unsafe.getLong(state);
        for (int row = lo; row < hi; row++) {
            if (AggregateArguments.sizeAt(values, row, isVarchar) != TableUtils.NULL_LEN) {
                count++;
            }
        }
        Unsafe.putLong(state, count);
    }

    private static void start(long states, long offset, int row, boolean isValue) {
        Unsafe.putLong(Unsafe.getLong(states + ((long) row << 3)) + offset, isValue ? 1 : 0);
    }
}
