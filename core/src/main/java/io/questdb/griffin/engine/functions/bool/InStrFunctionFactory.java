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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.MultiArgFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.conditional.CaseCommon;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.CharSequenceHashSet;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;

public class InStrFunctionFactory implements FunctionFactory {

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        final int n = args.size();
        if (n == 1) {
            return bindContext.nextConstant().ofBoolean(false, position);
        }
        for (int i = 1; i < n; i++) {
            final BoundExpression arg = args.getQuick(i);
            final int type = arg.getDataType();
            switch (ColumnType.tagOf(type)) {
                case ColumnType.NULL:
                case ColumnType.STRING:
                case ColumnType.VARCHAR:
                case ColumnType.SYMBOL:
                case ColumnType.CHAR:
                case ColumnType.UNDEFINED:
                    break;
                default:
                    throw SqlException.position(argPositions.getQuick(i)).put("cannot compare STRING with type ").put(ColumnType.nameOf(type));
            }
            if (!arg.isConstantOrRuntimeConstant()) {
                throw SqlException.position(argPositions.getQuick(i)).put("unsupported expression");
            }
        }
        return null;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.BOOLEAN;
    }

    @Override
    public String getSignature() {
        return "in(Sv)";
    }

    @Override
    public boolean isConstructionDeferrable(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration) throws SqlException {
        if (args.size() == 1) {
            return false;
        }
        isConstantList(args, argPositions);
        return true;
    }

    @Override
    public boolean isMembershipTest() {
        return true;
    }

    @Override
    public Function newInstance(
            int position,
            @Transient ObjList<Function> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        final int n = args.size();
        if (n == 1) {
            CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(null, args));
            return BooleanConstant.FALSE;
        }

        final boolean isAllConstant = isConstantList(args, argPositions);
        // try to append cast to STR for first argument, after the checks above: the cast can replace
        // the argument with a constant and close it
        args.setQuick(
                0,
                CaseCommon.getCastFunction(
                        args.getQuick(0),
                        argPositions.getQuick(0),
                        ColumnType.STRING,
                        configuration,
                        sqlExecutionContext
                )
        );
        if (isAllConstant) {
            final CharSequenceHashSet set = new CharSequenceHashSet();
            parseToString(args, argPositions, set);

            final Function arg = args.getQuick(0);
            if (arg.isConstant()) {
                final boolean isContained = set.contains(arg.getStrA(null));
                Misc.freeObjList(args);
                return BooleanConstant.of(isContained);
            }
            for (int i = 1; i < n; i++) {
                Misc.free(args.getQuick(i));
            }
            return new ConstFunc(arg, set);
        }
        final IntList positions = new IntList();
        positions.addAll(argPositions);
        return new RuntimeConstFunc(new ObjList<>(args), positions);
    }

    @Override
    public boolean variadicTypeSupportUndefinedBindVariables(int argCount) {
        return argCount > 2;
    }

    /**
     * Whether every IN-list element is a constant rather than a runtime constant; raises the error for an element
     * that does not compare with STRING or is neither.
     */
    private static boolean isConstantList(ObjList<Function> args, IntList argPositions) throws SqlException {
        boolean allConst = true;
        for (int i = 1, n = args.size(); i < n; i++) {
            Function func = args.getQuick(i);
            switch (ColumnType.tagOf(func.getType())) {
                case ColumnType.NULL:
                case ColumnType.STRING:
                case ColumnType.VARCHAR:
                case ColumnType.SYMBOL:
                case ColumnType.CHAR:
                case ColumnType.UNDEFINED:
                    break;
                default:
                    throw SqlException.position(argPositions.getQuick(i)).put("cannot compare STRING with type ").put(ColumnType.nameOf(func.getType()));
            }

            if (!func.isConstant()) {
                allConst = false;

                if (!func.isRuntimeConstant()) {
                    // we should never get here because
                    // FunctionParser rejects the SQL if the expression is not constant or runtime constant
                    throw SqlException.position(argPositions.getQuick(i)).put("unsupported expression");
                }
            }
        }
        return allConst;
    }

    private static void parseToString(ObjList<Function> args, IntList argPositions, CharSequenceHashSet set) throws SqlException {
        set.clear();
        final int n = args.size();
        for (int i = 1; i < n; i++) {
            Function func = args.getQuick(i);
            switch (ColumnType.tagOf(func.getType())) {
                case ColumnType.NULL:
                case ColumnType.STRING:
                case ColumnType.VARCHAR:
                case ColumnType.SYMBOL:
                    set.add(Chars.toString(func.getStrA(null)));
                    break;
                case ColumnType.CHAR:
                    char c = func.getChar(null);
                    set.add(c != 0 ? String.valueOf(c) : null);
                    break;
                default:
                    throw SqlException.position(argPositions.getQuick(i)).put("cannot compare STRING with type ").put(ColumnType.nameOf(func.getType()));
            }
        }
    }

    private static class ConstFunc extends BooleanFunction implements UnaryFunction {
        private final Function arg;
        private final CharSequenceHashSet set;

        public ConstFunc(Function arg, CharSequenceHashSet set) {
            this.arg = arg;
            this.set = set;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public boolean getBool(Record rec) {
            final CharSequence val = arg.getStrA(rec);
            return set.contains(val);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(arg).val(" in ").val(set);
        }
    }

    private static class RuntimeConstFunc extends BooleanFunction implements MultiArgFunction {
        private final IntList argPositions;
        private final ObjList<Function> args;
        private final CharSequenceHashSet set = new CharSequenceHashSet();

        public RuntimeConstFunc(ObjList<Function> args, IntList argPositions) {
            this.args = args;
            this.argPositions = argPositions;
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public boolean getBool(Record rec) {
            final CharSequence val = args.getQuick(0).getStrA(rec);
            return set.contains(val);
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            MultiArgFunction.super.init(symbolTableSource, executionContext);
            parseToString(args, argPositions, set);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(args.getQuick(0)).val(" in ").val(args, 1);
        }
    }
}
