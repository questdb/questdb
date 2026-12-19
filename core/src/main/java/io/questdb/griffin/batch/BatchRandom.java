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
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.engine.functions.rnd.RndFunctionFactory;
import io.questdb.std.BinarySequence;
import io.questdb.std.Rnd;
import io.questdb.std.str.Utf8Sequence;

final class BatchRandom implements FixedWidthKernel, BatchKernel.State {
    private final RndFunctionFactory.Primitive generator;
    private Rnd random;

    private BatchRandom(RndFunctionFactory.Primitive generator) {
        this.generator = generator;
    }

    static FixedWidthKernel compile(Function generator, BatchExpressionCompiler owner) {
        if (generator == BooleanConstant.FALSE) {
            return row -> 0;
        }
        // the generator of each random fixed-width value draws its bits
        if (!(generator instanceof RndFunctionFactory.Primitive primitive)) {
            throw new AssertionError("not a generator of fixed-width values: " + generator);
        }
        return owner.register(new BatchRandom(primitive));
    }

    static TextKernel text(Function generator, BatchExpressionCompiler owner) {
        final TextKernel text;
        if (generator instanceof RndFunctionFactory.Utf16 utf16) {
            text = new Utf16Text(utf16);
        } else if (generator instanceof RndFunctionFactory.Utf8 utf8) {
            text = new Utf8Text(utf8);
        } else if (generator instanceof RndFunctionFactory.Symbol symbols) {
            text = new Symbol(symbols);
        } else if (generator instanceof RndFunctionFactory.Binary binary) {
            text = new Bytes(binary);
        } else {
            throw new AssertionError(generator);
        }
        owner.register(text);
        return text;
    }

    @Override
    public long get(int row) {
        return generator.nextBits(random);
    }

    @Override
    public void open(SymbolTableSource source, SqlExecutionContext context) throws SqlException {
        generator.init(source, context);
        random = context.getRandom();
    }

    private static final class Bytes extends BinaryResult implements BatchKernel.State {
        private final Generation<RndFunctionFactory.Binary> generation;

        private Bytes(RndFunctionFactory.Binary source) {
            generation = new Generation<>(source);
        }

        @Override
        public BinarySequence binary(int row) {
            return generation.source.nextBinary(generation.random);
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
        private final T source;
        private Rnd random;

        private Generation(T source) {
            this.source = source;
        }

        private void close() {
            if (random != null) {
                random = null;
                source.close();
            }
        }

        private void open(SqlExecutionContext context) {
            random = context.getRandom();
            source.prepare(random, context.getMemoryTracker());
        }
    }

    private static final class Symbol extends Utf16Result implements BatchSymbolKeys, BatchKernel.State {
        private final Generation<RndFunctionFactory.Symbol> generation;

        private Symbol(RndFunctionFactory.Symbol source) {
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
            return generation.source;
        }

        @Override
        public int keyAt(int row) {
            return generation.source.nextKey(generation.random);
        }

        @Override
        public void open(SymbolTableSource input, SqlExecutionContext context) {
            generation.open(context);
        }

        @Override
        public CharSequence string(int row, boolean secondary) {
            final int key = keyAt(row);
            return secondary ? generation.source.valueBOf(key) : generation.source.valueOf(key);
        }
    }

    private static final class Utf16Text extends Utf16Result implements BatchKernel.State {
        private final Generation<RndFunctionFactory.Utf16> generation;

        private Utf16Text(RndFunctionFactory.Utf16 source) {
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
            return generation.source.nextString(generation.random, secondary);
        }
    }

    private static final class Utf8Text extends Utf8Result implements BatchKernel.State {
        private final Generation<RndFunctionFactory.Utf8> generation;

        private Utf8Text(RndFunctionFactory.Utf8 source) {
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
            return generation.source.nextVarchar(generation.random, secondary);
        }
    }
}
