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

package io.questdb.griffin.engine.functions.bool;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.std.CharSequenceHashSet;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.TestOnly;

public class InSymbolFunctionFactory implements FunctionFactory {

    @Override
    public String getSignature() {
        return "in(Kv)";
    }

    @Override
    public Function newInstance(
            int position,
            @Transient ObjList<Function> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        int n = args.size();
        if (n == 1) {
            return BooleanConstant.FALSE;
        }

        final CharSequenceHashSet set = new CharSequenceHashSet();
        ObjList<Function> deferredValues = null;
        IntList deferredValuePositions = null;
        for (int i = 1; i < n; i++) {
            Function func = args.getQuick(i);
            int tag = ColumnType.tagOf(func.getType());
            switch (tag) {
                case ColumnType.STRING:
                case ColumnType.VARCHAR:
                case ColumnType.UNDEFINED:
                case ColumnType.SYMBOL:
                case ColumnType.NULL:
                case ColumnType.CHAR:
                    break;
                default:
                    throw SqlException.$(argPositions.getQuick(i), "STRING constant expected");
            }
            // Defer runtime-constants (bind variables and runtime-constant
            // function chains over them) to init() regardless of whether the
            // type is STRING/VARCHAR or SYMBOL/CHAR. Reading the value here
            // hits NamedParameterLinkFunction.getBase() before the variable
            // is bound and trips its assertion.
            if (!func.isConstant() && func.isRuntimeConstant()) {
                if (deferredValues == null) {
                    deferredValues = new ObjList<>();
                    deferredValuePositions = new IntList();
                }
                deferredValues.add(func);
                deferredValuePositions.add(argPositions.getQuick(i));
                continue;
            }
            if (tag == ColumnType.CHAR) {
                char c = func.getChar(null);
                if (c != 0) {
                    set.add(String.valueOf(c));
                } else {
                    set.add((CharSequence) null);
                }
            } else {
                CharSequence value = func.getStrA(null);
                if (value != null) {
                    set.add(Chars.toString(value));
                } else {
                    set.add((CharSequence) null);
                }
            }
        }

        SymbolFunction var = (SymbolFunction) args.getQuick(0);
        if (var.isConstant() && deferredValues == null) {
            // Fast path for all constants case.
            return BooleanConstant.of(set.contains(var.getSymbol(null)));
        }
        return new Func(
                var,
                set,
                deferredValues,
                deferredValuePositions,
                configuration.isSqlSymbolInBitsetEnabled() ? configuration.getSqlSymbolInBitsetMaxKeys() : -1
        );
    }

    /**
     * Whether {@code function} is this factory's non-constant IN function and its last
     * {@code init()} chose the membership bitset over the hash set.
     */
    @TestOnly
    public static boolean isBitSetInUse(Function function) {
        return function instanceof Func func && func.testFunc == func.bitSetTest;
    }

    @Override
    public boolean variadicTypeSupportUndefinedBindVariables(ObjList<Function> args) {
        return args.size() > 2;
    }

    @FunctionalInterface
    interface TestFunc {
        boolean test(Record rec);
    }

    private static class Func extends BooleanFunction implements UnaryFunction {
        private final SymbolFunction arg;
        private final TestFunc bitSetTest = this::testAsBitSet;
        // The bitset cap, see SymbolKeyBitSet.fitsCap(), or -1 when the bitset is disabled.
        private final int bitSetMaxKeys;
        private final CharSequenceHashSet deferredSet;
        private final IntList deferredValuePositions;
        private final ObjList<Function> deferredValues;
        private final TestFunc intTest = this::testAsInt;
        private final StaticSymbolKeys keys = new StaticSymbolKeys();
        private final CharSequenceHashSet set;
        private final TestFunc strTest = this::testAsString;
        // the bitset testAsBitSet() reads: ownBitSet, or the owner's, lent by offerStateTo()
        private SymbolKeyBitSet bitSet;
        // keys.getKeysVersion() that ownBitSet was last built for, or -1
        private long bitSetKeysVersion = -1;
        // whether the keys of bitSetKeysVersion fit the bitset cap, and so ownBitSet holds them
        private boolean isBitSetFit;
        // whether offerStateTo() lent this per-worker copy the owner's keys and test until the next init()
        private boolean isKeyTestLent;
        // the owner's bitset offerStateTo() lent, or null when the owner tests its keys by the hash set
        private SymbolKeyBitSet lentBitSet;
        private SymbolKeyBitSet ownBitSet;
        private TestFunc testFunc;

        public Func(
                SymbolFunction arg,
                CharSequenceHashSet set,
                ObjList<Function> deferredValues,
                IntList deferredValuePositions,
                int bitSetMaxKeys
        ) {
            this.arg = arg;
            this.bitSetMaxKeys = bitSetMaxKeys;
            this.set = set;
            this.deferredValues = deferredValues;
            this.deferredSet = deferredValues != null ? new CharSequenceHashSet() : null;
            this.deferredValuePositions = deferredValuePositions;
        }

        @Override
        public void close() {
            UnaryFunction.super.close();
            Misc.freeObjList(deferredValues);
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public boolean getBool(Record rec) {
            return testFunc.test(rec);
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            arg.init(symbolTableSource, executionContext);
            if (deferredValues != null) {
                for (int i = 0, n = deferredValues.size(); i < n; i++) {
                    deferredValues.getQuick(i).init(symbolTableSource, executionContext);

                    // validate types of bind variables we support
                    final Function func = deferredValues.getQuick(i);
                    switch (ColumnType.tagOf(func.getType())) {
                        case ColumnType.VARCHAR:
                        case ColumnType.STRING:
                        case ColumnType.SYMBOL:
                        case ColumnType.CHAR:
                        case ColumnType.NULL:
                            continue;
                        default:
                            throw SqlException.inconvertibleTypes(
                                    deferredValuePositions.getQuick(i),
                                    func.getType(),
                                    ColumnType.nameOf(func.getType()),
                                    ColumnType.SYMBOL,
                                    ColumnType.nameOf(ColumnType.SYMBOL)
                            );
                    }
                }
            }

            final StaticSymbolTable symbolTable = arg.getStaticSymbolTable();
            final boolean isKeyTestLent = this.isKeyTestLent;
            final SymbolKeyBitSet lentBitSet = this.lentBitSet;
            this.isKeyTestLent = false;
            this.lentBitSet = null;
            final boolean isResolved = keys.of(symbolTable, set);
            if (symbolTable != null) {
                if (isResolved && deferredValues != null) {
                    for (int i = 0, n = deferredValues.size(); i < n; i++) {
                        keys.add(symbolTable.keyOf(deferredValueToString(deferredValues.getQuick(i))));
                    }
                }
                if (isKeyTestLent) {
                    // a per-worker copy tests the owner's keys as the owner does, see offerStateTo()
                    if (lentBitSet != null) {
                        bitSet = lentBitSet;
                        testFunc = bitSetTest;
                    } else {
                        testFunc = intTest;
                    }
                } else {
                    chooseKeyTest();
                }
            } else {
                if (deferredValues != null) {
                    deferredSet.clear();
                    for (int i = 0, n = deferredValues.size(); i < n; i++) {
                        final Function func = deferredValues.getQuick(i);
                        deferredSet.add(deferredValueToString(func));
                    }
                }
                testFunc = strTest;
            }
        }

        // Override required: UnaryFunction's default delegates to
        // arg.isConstant(), which is true when the LHS is a literal (e.g.
        // "'A'::SYMBOL IN (:b0)"). FunctionParser would then fold the
        // function via getBool(null) before init() set testFunc, tripping
        // an NPE.
        @Override
        public boolean isConstant() {
            if (!arg.isConstant()) {
                return false;
            }
            if (deferredValues != null) {
                for (int i = 0, n = deferredValues.size(); i < n; i++) {
                    if (!deferredValues.getQuick(i).isConstant()) {
                        return false;
                    }
                }
            }
            return true;
        }

        @Override
        public void offerStateTo(Function that) {
            if ((testFunc == intTest || testFunc == bitSetTest) && that instanceof Func thatFunc) {
                keys.offerTo(thatFunc.keys);
                // The copy tests by this function's bitset, which stays unchanged until this function's next
                // init(), as the keys do.
                thatFunc.isKeyTestLent = true;
                thatFunc.lentBitSet = testFunc == bitSetTest ? bitSet : null;
            }
            UnaryFunction.super.offerStateTo(that);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(arg);
            boolean hasLiterals = set != null && set.size() > 0;
            if (hasLiterals) {
                sink.val(" in ").val(set);
            }
            if (deferredValues != null && deferredValues.size() > 0) {
                if (hasLiterals) {
                    sink.val(" or ").val(arg);
                }
                sink.val(" in ").val(deferredValues);
            }
        }

        // Tests the keys by the bitset when it is enabled and every key fits its cap, otherwise by the hash set
        // of the keys. The bitset is built again only when the keys changed since it was last built.
        private void chooseKeyTest() {
            if (bitSetMaxKeys >= 0) {
                final long keysVersion = keys.getKeysVersion();
                if (keysVersion != bitSetKeysVersion) {
                    bitSetKeysVersion = keysVersion;
                    int maxKey = -1;
                    for (int i = 0, n = keys.size(); i < n; i++) {
                        maxKey = Math.max(maxKey, keys.getKey(i));
                    }
                    isBitSetFit = SymbolKeyBitSet.fitsCap(maxKey, bitSetMaxKeys);
                    if (isBitSetFit) {
                        if (ownBitSet == null) {
                            ownBitSet = new SymbolKeyBitSet();
                        }
                        ownBitSet.reset(maxKey);
                        for (int i = 0, n = keys.size(); i < n; i++) {
                            ownBitSet.add(keys.getKey(i));
                        }
                    }
                }
                if (isBitSetFit) {
                    bitSet = ownBitSet;
                    testFunc = bitSetTest;
                    return;
                }
            }
            testFunc = intTest;
        }

        private boolean testAsBitSet(Record rec) {
            return bitSet.contains(arg.getInt(rec));
        }

        private boolean testAsInt(Record rec) {
            return keys.contains(arg.getInt(rec));
        }

        private boolean testAsString(Record rec) {
            final CharSequence symbol = arg.getSymbol(rec);
            if (set.contains(symbol)) {
                return true;
            }
            if (deferredSet != null) {
                return deferredSet.contains(symbol);
            }
            return false;
        }

        private static CharSequence deferredValueToString(Function func) {
            // CHAR-typed bind variables don't expose getStrA; route them through
            // getChar instead so the deferred set still receives a String key.
            if (ColumnType.tagOf(func.getType()) == ColumnType.CHAR) {
                char c = func.getChar(null);
                return c != 0 ? String.valueOf(c) : null;
            }
            return func.getStrA(null);
        }
    }
}
