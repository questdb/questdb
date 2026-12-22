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
abstract class BatchRandomWide<T extends RndFunctionFactory.Generator> implements BatchKernel.State {
    final BatchRandomSource<T> source;
    Rnd random;

    private BatchRandomWide(BatchRandomSource<T> source) {
        this.source = source;
    }

    static BatchKernel compile(FunctionExpression call, BatchExpressionCompiler owner) {
        final int type = call.getDataType();
        return owner.register(switch (ColumnType.tagOf(type)) {
            case ColumnType.ARRAY -> new RandomArray(owner.random(call), type);
            case ColumnType.DECIMAL128 -> new RandomDecimal128(owner.random(call));
            case ColumnType.DECIMAL256 -> new RandomDecimal256(owner.random(call));
            case ColumnType.INTERVAL -> new RandomInterval(owner.random(call));
            case ColumnType.LONG256 -> new Random256(owner.random(call));
            case ColumnType.UUID -> new Random128(owner.random(call));
            default -> new RandomBits(owner.random(call));
        });
    }

    @Override
    public void cursorClosed() {
        source.generator.cursorClosed();
    }

    @Override
    public void open(SymbolTableSource input, SqlExecutionContext context) throws SqlException {
        source.generator.init(input, context);
        random = context.getRandom();
    }

    private static final class Random128 extends BatchRandomWide<RndFunctionFactory.Uuids> implements Value128Kernel {
        private Random128(BatchRandomSource<RndFunctionFactory.Uuids> source) {
            super(source);
        }

        @Override
        public long hi(int row) {
            return source.generator.nextHigh(random);
        }

        @Override
        public long lo(int row) {
            return source.generator.nextLow(random);
        }
    }

    private static final class Random256 extends BatchRandomWide<RndFunctionFactory.Long256s> implements Long256Kernel {
        private Random256(BatchRandomSource<RndFunctionFactory.Long256s> source) {
            super(source);
        }

        @Override
        public Long256 long256(int row, boolean secondary) {
            return source.generator.nextLong256(random, secondary);
        }
    }

    private static final class RandomArray extends BatchRandomWide<RndFunctionFactory.Arrays> implements ArrayKernel {
        private final int type;
        private DirectArray array;

        private RandomArray(BatchRandomSource<RndFunctionFactory.Arrays> source, int type) {
            super(source);
            this.type = type;
        }

        @Override
        public ArrayView array(int row) {
            source.generator.fill(random, array);
            return array;
        }

        @Override
        public void cursorClosed() {
            Throwable failure = Misc.freeBestEffort(null, array);
            array = null;
            failure = Function.cursorClosed(failure, source.generator);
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
                Function.cursorClosed(th, source.generator);
                throw th;
            }
        }

        @Override
        public int type() {
            return type;
        }
    }

    /** A GEOHASH, or a DECIMAL of up to 64 bits. */
    private static final class RandomBits extends BatchRandomWide<RndFunctionFactory.Primitive> implements FixedWidthKernel {
        private RandomBits(BatchRandomSource<RndFunctionFactory.Primitive> source) {
            super(source);
        }

        @Override
        public long get(int row) {
            return source.generator.nextBits(random);
        }
    }

    private static final class RandomDecimal128 extends BatchRandomWide<RndFunctionFactory.Decimals128> implements DecimalKernel {
        private final Decimal128 value = new Decimal128();

        private RandomDecimal128(BatchRandomSource<RndFunctionFactory.Decimals128> source) {
            super(source);
        }

        @Override
        public void append(int row, ColumnBuffer output) {
            source.generator.nextDecimal128(random, value);
            output.append128(value.getHigh(), value.getLow());
        }

        @Override
        public void load(int row, Decimal256 sink) {
            source.generator.nextDecimal128(random, value);
            if (value.isNull()) {
                sink.ofRawNull();
            } else {
                sink.ofRaw(value.getHigh(), value.getLow());
            }
        }
    }

    private static final class RandomDecimal256 extends BatchRandomWide<RndFunctionFactory.Decimals256> implements DecimalKernel {
        private RandomDecimal256(BatchRandomSource<RndFunctionFactory.Decimals256> source) {
            super(source);
        }

        @Override
        public void load(int row, Decimal256 sink) {
            source.generator.nextDecimal256(random, sink);
        }
    }

    private static final class RandomInterval extends BatchRandomWide<RndFunctionFactory.Intervals> implements IntervalKernel {
        private RandomInterval(BatchRandomSource<RndFunctionFactory.Intervals> source) {
            super(source);
        }

        @Override
        public Interval interval(int row) {
            return source.generator.nextInterval(random);
        }
    }
}
