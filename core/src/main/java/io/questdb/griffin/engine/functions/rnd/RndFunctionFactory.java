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

package io.questdb.griffin.engine.functions.rnd;

import io.questdb.cairo.arr.DirectArray;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.std.BinarySequence;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Interval;
import io.questdb.std.Long256;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Rnd;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.Nullable;

public interface RndFunctionFactory extends FunctionFactory {
    interface Generator extends Function {
        @Override
        default boolean isNonDeterministic() {
            return true;
        }

        @Override
        default boolean isRandom() {
            return true;
        }

        default void prepare(Rnd random, @Nullable MemoryTracker tracker) {
        }
    }

    interface Binary extends Generator {
        BinarySequence nextBinary(Rnd random);
    }

    interface Arrays extends Generator {
        void fill(Rnd random, DirectArray array);
    }

    interface Decimals128 extends Generator {
        void nextDecimal128(Rnd random, Decimal128 sink);
    }

    interface Decimals256 extends Generator {
        void nextDecimal256(Rnd random, Decimal256 sink);
    }

    interface Intervals extends Generator {
        Interval nextInterval(Rnd random);
    }

    interface Long256s extends Generator {
        Long256 nextLong256(Rnd random, boolean secondary);
    }

    interface Uuids extends Generator {
        long nextHigh(Rnd random);

        long nextLow(Rnd random);
    }

    interface Primitive extends Generator {
        long nextBits(Rnd random);
    }

    abstract class Symbol extends SymbolFunction implements Generator {
        protected Rnd rnd;

        @Override
        public final int getInt(Record rec) {
            return nextKey(rnd);
        }

        @Override
        public final CharSequence getSymbol(Record rec) {
            return valueOf(nextKey(rnd));
        }

        @Override
        public final CharSequence getSymbolB(Record rec) {
            return valueBOf(nextKey(rnd));
        }

        @Override
        public final void init(SymbolTableSource input, SqlExecutionContext context) {
            prepare(context.getRandom(), null);
        }

        @Override
        public final boolean isSymbolTableStatic() {
            return false;
        }

        public abstract int nextKey(Rnd random);

        @Override
        public void prepare(Rnd random, @Nullable MemoryTracker tracker) {
            rnd = random;
        }

        @Override
        public final boolean shouldMemoize() {
            return true;
        }

        @Override
        public final boolean supportsKeyValueAccess() {
            return true;
        }
    }

    interface Utf16 extends Generator {
        CharSequence nextString(Rnd random, boolean secondary);
    }

    interface Utf8 extends Generator {
        Utf8Sequence nextVarchar(Rnd random, boolean secondary);
    }
}
