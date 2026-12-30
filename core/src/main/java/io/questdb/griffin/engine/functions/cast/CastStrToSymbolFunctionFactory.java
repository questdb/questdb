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

package io.questdb.griffin.engine.functions.cast;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionResource;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.constants.SymbolConstant;
import io.questdb.std.DirectIntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.DirectString;
import org.jetbrains.annotations.Nullable;

public class CastStrToSymbolFunctionFactory implements FunctionFactory {
    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.SYMBOL;
    }

    @Override
    public String getSignature() {
        return "cast(Sk)";
    }

    @Override
    public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
        final Function arg = args.getQuick(0);
        if (arg.isConstant()) {
            final Function result = SymbolConstant.fromValue(arg.getStrA(null));
            Misc.freeObjList(args);
            return result;
        }
        Misc.free(args.getQuick(1));
        return new Func(arg, position);
    }

    public static class Func extends SymbolFunction implements UnaryFunction {
        private static final int MEMORY_TAG = MemoryTag.NATIVE_FUNC_RSS;
        private final Function arg;
        private final CastToSymbolDictionary dictionary = new CastToSymbolDictionary(false);
        private final int position;
        private final DirectString symbolA = new DirectString();
        private final DirectString symbolB = new DirectString();
        @Nullable
        private MemoryTracker memoryTracker;
        // the dictionary translate() reads, null before the first translation and after the translations are forgotten
        private @Nullable SymbolTable translatedSource;
        // per key of translatedSource that translate() met, its key here
        private DirectIntIntHashMap translations;
        private final SqlExecutionResource translationsResource = new SqlExecutionResource() {
            @Override
            public void clear() {
                releaseTranslations();
            }
        };

        public Func(Function arg) {
            this(arg, null, 0);
        }

        /**
         * A SQL cast: {@code position} is its position in the SQL text, where the errors of its dictionary point.
         */
        public Func(Function arg, int position) {
            this(arg, null, position);
        }

        public Func(Function arg, @Nullable MemoryTracker memoryTracker) {
            this(arg, memoryTracker, 0);
        }

        private Func(Function arg, @Nullable MemoryTracker memoryTracker, int position) {
            this.arg = arg;
            this.memoryTracker = memoryTracker;
            this.position = position;
            this.dictionary.setMemoryTracker(memoryTracker);
        }

        @Override
        public void close() {
            try {
                releaseDictionary();
            } finally {
                arg.close();
            }
        }

        @Override
        public Function getArg() {
            return arg;
        }

        /**
         * Forgets the keys {@link #translate} assigned, for a source that can assign its keys anew while it keeps its
         * identity, as a cached cursor's dictionary does the next time it opens.
         */
        public void forgetTranslations() {
            translatedSource = null;
            if (translations != null) {
                translations.clear();
            }
        }

        public long getDictionarySize() {
            return dictionary.getAllocatedSize()
                    + (translations != null && translations.isOpen() ? (long) translations.capacity() * 2 * Integer.BYTES : 0);
        }

        @Override
        public int getInt(Record rec) {
            return intern(arg.getStrA(rec));
        }

        @Override
        public CharSequence getSymbol(Record rec) {
            // Pass-through: getSymbol never needs the dictionary (it returns the string
            // directly). Only getInt/valueOf build one. Interning here would grow an
            // unnecessary cardinality-dependent dictionary for values no key consumer uses.
            return arg.getStrA(rec);
        }

        @Override
        public CharSequence getSymbolB(Record rec) {
            return arg.getStrB(rec);
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            // A parent can initialize this function again within the same execution.
            releaseDictionary();
            arg.init(symbolTableSource, executionContext);
            dictionary.init(executionContext);
            memoryTracker = translationsResource.registerWith(executionContext) ? executionContext.getMemoryTracker() : null;
        }

        public int intern(@Nullable CharSequence value) {
            if (value == null) {
                return SymbolTable.VALUE_IS_NULL;
            }
            try {
                return dictionary.intern(value);
            } catch (CairoException e) {
                throw e.position(position);
            }
        }

        @Override
        public boolean isSymbolTableStatic() {
            return false;
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }

        @Override
        public @Nullable SymbolTable newSymbolTable() {
            return new CastToSymbolTable(dictionary);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(arg).val("::symbol");
        }

        /**
         * Interns the value {@code key} has in {@code source}: translates each key of {@code source} once while the keys
         * come from it, and every key again once they come from another dictionary. A NULL key, and a key outside
         * {@code source}, is NULL.
         */
        public int translate(SymbolTable source, int key) {
            if (key == SymbolTable.VALUE_IS_NULL) {
                return SymbolTable.VALUE_IS_NULL;
            }
            try {
                if (source != translatedSource) {
                    forgetTranslations();
                    translatedSource = source;
                }
                if (translations == null) {
                    translations = new DirectIntIntHashMap(16, 0.5, -1, SymbolTable.VALUE_NOT_FOUND, MEMORY_TAG, false);
                }
                if (!translations.isOpen()) {
                    translations.setMemoryTracker(memoryTracker);
                    translations.reopen();
                }
                final long index = translations.keyIndex(key);
                if (index < 0) {
                    return translations.valueAt(index);
                }
                final int translated = intern(source.valueOf(key));
                translations.putAt(index, key, translated);
                return translated;
            } catch (CairoException e) {
                throw e.position(position);
            }
        }

        /**
         * Discards unpublished keys after a failed materialization, without allocating during rollback.
         */
        public void truncateDictionary(int count) {
            assert count >= 0 && count <= dictionary.size();
            forgetTranslations();
            symbolA.clear();
            symbolB.clear();
            if (count == 0) {
                final MemoryTracker tracker = memoryTracker;
                releaseDictionary();
                memoryTracker = tracker;
                dictionary.setMemoryTracker(tracker);
            } else {
                dictionary.truncate(count);
            }
        }

        @Override
        public CharSequence valueBOf(int key) {
            return dictionary.valueOf(key, symbolB);
        }

        @Override
        public CharSequence valueOf(int symbolKey) {
            return dictionary.valueOf(symbolKey, symbolA);
        }

        private void releaseDictionary() {
            dictionary.clear();
            releaseTranslations();
            symbolA.clear();
            symbolB.clear();
        }

        private void releaseTranslations() {
            if (translations != null) {
                translations.close();
            }
            translatedSource = null;
            memoryTracker = null;
        }
    }
}
