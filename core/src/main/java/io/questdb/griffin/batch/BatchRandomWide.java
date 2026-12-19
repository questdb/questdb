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
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.DirectArray;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.constants.NullConstant;
import io.questdb.griffin.engine.functions.rnd.RndFunctionFactory;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Interval;
import io.questdb.std.Long256;
import io.questdb.std.Misc;
import io.questdb.std.Rnd;

/**
 * The random values of a GEOHASH, a DECIMAL, a UUID, a LONG256, an INTERVAL or an array, which the generator a random
 * function prepares draws from the execution's random source, one draw for each value a legacy getter reads.
 */
abstract class BatchRandomWide implements BatchKernel.State {
    final RndFunctionFactory.Generator generator;
    Rnd random;

    private BatchRandomWide(RndFunctionFactory.Generator generator) {
        this.generator = generator;
    }

    static BatchKernel compile(Function function, FunctionExpression call, BatchExpressionCompiler owner) {
        final int type = call.getDataType();
        if (function == NullConstant.NULL) {
            // a NULL of no type, which no value is written for
            return (row, output) -> {
            };
        }
        final RndFunctionFactory.Generator generator = (RndFunctionFactory.Generator) function;
        return owner.register(switch (ColumnType.tagOf(type)) {
            case ColumnType.ARRAY -> new RandomArray(generator, type);
            case ColumnType.DECIMAL128 -> new RandomDecimal128(generator);
            case ColumnType.DECIMAL256 -> new RandomDecimal256(generator);
            case ColumnType.INTERVAL -> new RandomInterval(generator);
            case ColumnType.LONG256 -> new Random256(generator);
            case ColumnType.UUID -> new Random128(generator);
            default -> new RandomBits(generator);
        });
    }

    @Override
    public void cursorClosed() {
        generator.cursorClosed();
    }

    @Override
    public void open(SymbolTableSource input, SqlExecutionContext context) throws SqlException {
        generator.init(input, context);
        random = context.getRandom();
    }

    private static final class Random128 extends BatchRandomWide implements Value128Kernel {
        private Random128(RndFunctionFactory.Generator generator) {
            super(generator);
        }

        @Override
        public long hi(int row) {
            return ((RndFunctionFactory.Uuids) generator).nextHigh(random);
        }

        @Override
        public long lo(int row) {
            return ((RndFunctionFactory.Uuids) generator).nextLow(random);
        }
    }

    private static final class Random256 extends BatchRandomWide implements Long256Kernel {
        private Random256(RndFunctionFactory.Generator generator) {
            super(generator);
        }

        @Override
        public Long256 long256(int row, boolean secondary) {
            return ((RndFunctionFactory.Long256s) generator).nextLong256(random, secondary);
        }
    }

    private static final class RandomArray extends BatchRandomWide implements ArrayKernel {
        private final int type;
        private DirectArray array;

        private RandomArray(RndFunctionFactory.Generator generator, int type) {
            super(generator);
            this.type = type;
        }

        @Override
        public ArrayView array(int row) {
            ((RndFunctionFactory.Arrays) generator).fill(random, array);
            return array;
        }

        @Override
        public void cursorClosed() {
            Throwable failure = Misc.freeBestEffort(null, array);
            array = null;
            failure = Function.cursorClosed(failure, generator);
            CairoException.rethrowCleanupFailure(failure);
        }

        @Override
        public void open(SymbolTableSource input, SqlExecutionContext context) throws SqlException {
            super.open(input, context);
            try {
                array = new DirectArray(context.getCairoEngine().getConfiguration(), context.getMemoryTracker());
                array.setType(type);
            } catch (Throwable th) {
                Misc.free(array, th);
                array = null;
                Function.cursorClosed(th, generator);
                throw th;
            }
        }

        @Override
        public int type() {
            return type;
        }
    }

    /** A GEOHASH, or a DECIMAL of up to 64 bits. */
    private static final class RandomBits extends BatchRandomWide implements FixedWidthKernel {
        private RandomBits(RndFunctionFactory.Generator generator) {
            super(generator);
        }

        @Override
        public long get(int row) {
            return ((RndFunctionFactory.Primitive) generator).nextBits(random);
        }
    }

    private static final class RandomDecimal128 extends BatchRandomWide implements DecimalKernel {
        private final Decimal128 value = new Decimal128();

        private RandomDecimal128(RndFunctionFactory.Generator generator) {
            super(generator);
        }

        @Override
        public void append(int row, ColumnBuffer output) {
            ((RndFunctionFactory.Decimals128) generator).nextDecimal128(random, value);
            output.append128(value.getHigh(), value.getLow());
        }

        @Override
        public void load(int row, Decimal256 sink) {
            ((RndFunctionFactory.Decimals128) generator).nextDecimal128(random, value);
            if (value.isNull()) {
                sink.ofRawNull();
            } else {
                sink.ofRaw(value.getHigh(), value.getLow());
            }
        }
    }

    private static final class RandomDecimal256 extends BatchRandomWide implements DecimalKernel {
        private RandomDecimal256(RndFunctionFactory.Generator generator) {
            super(generator);
        }

        @Override
        public void load(int row, Decimal256 sink) {
            ((RndFunctionFactory.Decimals256) generator).nextDecimal256(random, sink);
        }
    }

    private static final class RandomInterval extends BatchRandomWide implements IntervalKernel {
        private RandomInterval(RndFunctionFactory.Generator generator) {
            super(generator);
        }

        @Override
        public Interval interval(int row) {
            return ((RndFunctionFactory.Intervals) generator).nextInterval(random);
        }
    }
}
