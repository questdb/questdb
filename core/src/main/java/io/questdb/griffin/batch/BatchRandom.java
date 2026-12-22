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
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.rnd.RndFunctionFactory;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.std.BinarySequence;
import io.questdb.std.Rnd;
import io.questdb.std.str.Utf8Sequence;

/**
 * The random values of the fixed-width and the text types, which the generator of a random function draws from the
 * execution's random source.
 */
final class BatchRandom implements FixedWidthKernel, BatchKernel.State {
    private final BatchRandomSource<RndFunctionFactory.Primitive> source;
    private Rnd random;

    private BatchRandom(BatchRandomSource<RndFunctionFactory.Primitive> source) {
        this.source = source;
    }

    /** The kernel that draws the values of {@code call}, a call of a primitive type. */
    static FixedWidthKernel compile(FunctionExpression call, BatchExpressionCompiler owner) {
        return owner.register(new BatchRandom(owner.random(call)));
    }

    /** The kernel that draws the values of {@code call}, a call of a STRING, a VARCHAR, a SYMBOL or a BINARY type. */
    static TextKernel text(FunctionExpression call, BatchExpressionCompiler owner) {
        final TextKernel text = switch (ColumnType.tagOf(call.getDataType())) {
            case ColumnType.STRING -> new Utf16Text(owner.random(call));
            case ColumnType.VARCHAR -> new Utf8Text(owner.random(call));
            case ColumnType.SYMBOL -> new Symbol(owner.random(call));
            case ColumnType.BINARY -> new Bytes(owner.random(call));
            default -> throw new AssertionError("not a random text: " + call.getSignature());
        };
        owner.register(text);
        return text;
    }

    @Override
    public long get(int row) {
        final RndFunctionFactory.Primitive generator = source.generator;
        return generator != null ? generator.nextBits(random) : 0;
    }

    @Override
    public void open(SymbolTableSource input, SqlExecutionContext context) throws SqlException {
        if (source.generator != null) {
            source.generator.init(input, context);
        }
        random = context.getRandom();
    }

    private static final class Bytes extends BinaryResult implements BatchKernel.State {
        private final Generation<RndFunctionFactory.Binary> generation;

        private Bytes(BatchRandomSource<RndFunctionFactory.Binary> source) {
            generation = new Generation<>(source);
        }

        @Override
        public BinarySequence binary(int row) {
            return generation.source.generator.nextBinary(generation.random);
        }

        @Override
        public void cursorClosed() {
            generation.close();
        }

        @Override
        public void open(SymbolTableSource input, SqlExecutionContext context) {
            generation.open(context);
        }
    }

    /** A random text generator, which each execution prepares with its random and closes when it ends. */
    private static final class Generation<T extends RndFunctionFactory.Generator> {
        private final BatchRandomSource<T> source;
        private Rnd random;

        private Generation(BatchRandomSource<T> source) {
            this.source = source;
        }

        private void close() {
            if (random != null) {
                random = null;
                source.generator.close();
            }
        }

        private void open(SqlExecutionContext context) {
            random = context.getRandom();
            source.generator.prepare(random, context.getMemoryTracker());
        }
    }

    private static final class Symbol extends Utf16Result implements BatchSymbolKeys, BatchKernel.State {
        private final Generation<RndFunctionFactory.Symbol> generation;

        private Symbol(BatchRandomSource<RndFunctionFactory.Symbol> source) {
            generation = new Generation<>(source);
        }

        @Override
        public void append(int row, ColumnBuffer buffer) {
            buffer.appendSymbolKey(keyAt(row));
        }

        @Override
        public void cursorClosed() {
            generation.close();
        }

        @Override
        public RndFunctionFactory.Symbol dictionary() {
            return generation.source.generator;
        }

        @Override
        public int keyAt(int row) {
            return generation.source.generator.nextKey(generation.random);
        }

        @Override
        public void open(SymbolTableSource input, SqlExecutionContext context) {
            generation.open(context);
        }

        @Override
        public CharSequence string(int row, boolean secondary) {
            final int key = keyAt(row);
            return secondary ? generation.source.generator.valueBOf(key) : generation.source.generator.valueOf(key);
        }
    }

    private static final class Utf16Text extends Utf16Result implements BatchKernel.State {
        private final Generation<RndFunctionFactory.Utf16> generation;

        private Utf16Text(BatchRandomSource<RndFunctionFactory.Utf16> source) {
            generation = new Generation<>(source);
        }

        @Override
        public void cursorClosed() {
            generation.close();
        }

        @Override
        public void open(SymbolTableSource input, SqlExecutionContext context) {
            generation.open(context);
        }

        @Override
        public CharSequence string(int row, boolean secondary) {
            return generation.source.generator.nextString(generation.random, secondary);
        }
    }

    private static final class Utf8Text extends Utf8Result implements BatchKernel.State {
        private final Generation<RndFunctionFactory.Utf8> generation;

        private Utf8Text(BatchRandomSource<RndFunctionFactory.Utf8> source) {
            generation = new Generation<>(source);
        }

        @Override
        public void cursorClosed() {
            generation.close();
        }

        @Override
        public void open(SymbolTableSource input, SqlExecutionContext context) {
            generation.open(context);
        }

        @Override
        public Utf8Sequence varchar(int row, boolean secondary) {
            return generation.source.generator.nextVarchar(generation.random, secondary);
        }
    }
}
