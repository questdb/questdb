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
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.MembershipFunctionFactory;
import io.questdb.griffin.engine.functions.MultiArgFunction;
import io.questdb.griffin.engine.functions.NegatableBooleanFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.DoubleList;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

public class InDoubleFunctionFactory implements MembershipFunctionFactory {
    public static double tryParseDouble(CharSequence seq, int position) throws SqlException {
        try {
            return Numbers.parseDouble(seq);
        } catch (NumericException e) {
            throw SqlException.position(position).put("invalid DOUBLE value [").put(seq).put(']');
        }
    }

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        int constCount = 0;
        for (int i = 1, n = args.size(); i < n; i++) {
            final BoundExpression arg = args.getQuick(i);
            final int type = arg.getDataType();
            switch (ColumnType.tagOf(type)) {
                case ColumnType.NULL:
                case ColumnType.BYTE:
                case ColumnType.SHORT:
                case ColumnType.INT:
                case ColumnType.LONG:
                case ColumnType.FLOAT:
                case ColumnType.DOUBLE:
                case ColumnType.STRING:
                case ColumnType.SYMBOL:
                case ColumnType.VARCHAR:
                case ColumnType.UNDEFINED:
                    break;
                default:
                    throw SqlException.position(argPositions.getQuick(i)).put("cannot compare DOUBLE with type ").put(ColumnType.nameOf(type));
            }
            if (arg instanceof ConstantExpression) {
                constCount++;
            }
        }
        if (constCount == args.size() - 1) {
            for (int i = 1, n = args.size(); i < n; i++) {
                final ConstantExpression constant = (ConstantExpression) args.getQuick(i);
                switch (ColumnType.tagOf(constant.getDataType())) {
                    case ColumnType.STRING, ColumnType.SYMBOL, ColumnType.VARCHAR -> {
                        final CharSequence text = constant.getText();
                        if (text != null) {
                            tryParseDouble(text, argPositions.getQuick(i));
                        }
                    }
                    default -> {
                    }
                }
            }
        }
        return null;
    }

    @Override
    public short getComparedType() {
        return ColumnType.DOUBLE;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.BOOLEAN;
    }

    @Override
    public String getSignature() {
        return "in(DV)";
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
        final int argCount = args.size() - 1;
        final int constCount = constantElementCount(args, argPositions);
        if (constCount == argCount) {
            // bind variable will not be constant
            DoubleList values = new DoubleList(args.size() - 1);
            final boolean hasNull = parseToDouble(args, argPositions, values);
            for (int i = 1, n = args.size(); i < n; i++) {
                Misc.free(args.getQuick(i));
            }
            return new InDoubleConstFunction(args.getQuick(0), values, hasNull);
        }

        int runtimeConstCount = 0;
        for (int i = 1, n = args.size(); i < n; i++) {
            if (args.getQuick(i).isRuntimeConstant()) {
                runtimeConstCount++;
            }
        }
        if (runtimeConstCount == argCount || runtimeConstCount + constCount == argCount) {
            final IntList positions = new IntList();
            positions.addAll(argPositions);
            return new InDoubleRuntimeConstFunction(args.getQuick(0), new ObjList<>(args), positions);
        }

        // have to copy, args is mutable
        return new InDoubleVarFunction(new ObjList<>(args));
    }

    /**
     * Whether {@code key} is one of the values {@link #parseToDouble} sorted, one of which is NULL when
     * {@code hasNull} is set.
     * <p>
     * Numbers.isNull() reads NaN and both infinities as NULL, and Numbers.compare() calls any two of them
     * equal, but the sort orders them as IEEE 754 does: -Infinity first, then the finite values, then
     * +Infinity and NaN. The search for a NULL key could stop at a finite value before it reaches a NULL
     * of the list, so a NULL key reads hasNull instead. For a finite key the order agrees with
     * Numbers.compare(), which puts -Infinity below it and +Infinity and NaN above it.
     */
    public static boolean isIn(DoubleList sortedValues, boolean hasNull, double key) {
        return Numbers.isNull(key) ? hasNull : sortedValues.binarySearch(key, Vect.BIN_SEARCH_SCAN_UP) >= 0;
    }

    /**
     * Fills the list with the sorted IN values and tells whether one of them is NULL, see {@link #isIn}.
     */
    public static boolean parseToDouble(
            ObjList<Function> args,
            IntList argPositions,
            DoubleList outDoubleList
    ) throws SqlException {
        boolean hasNull = false;
        for (int i = 1, n = args.size(); i < n; i++) {
            final double value = parseValue(argPositions, args.getQuick(i), i);
            hasNull |= Numbers.isNull(value);
            outDoubleList.add(value);
        }
        outDoubleList.sort();
        return hasNull;
    }

    /**
     * The number of constant IN-list elements; raises the error for an element that does not compare with DOUBLE.
     */
    private static int constantElementCount(ObjList<Function> args, IntList argPositions) throws SqlException {
        int constCount = 0;
        for (int i = 1, n = args.size(); i < n; i++) {
            Function func = args.getQuick(i);
            switch (ColumnType.tagOf(func.getType())) {
                case ColumnType.NULL:
                case ColumnType.BYTE:
                case ColumnType.SHORT:
                case ColumnType.INT:
                case ColumnType.LONG:
                case ColumnType.FLOAT:
                case ColumnType.DOUBLE:
                case ColumnType.STRING:
                case ColumnType.SYMBOL:
                case ColumnType.VARCHAR:
                    // allow undefined bind variables to be defined at the cursor creation time
                case ColumnType.UNDEFINED:
                    break;
                default:
                    throw SqlException.position(argPositions.getQuick(i)).put("cannot compare DOUBLE with type ").put(ColumnType.nameOf(func.getType()));
            }

            if (func.isConstant()) {
                constCount++;
            }
        }
        return constCount;
    }

    private static double parseValue(IntList argPositions, Function func, int i) throws SqlException {
        double val;
        switch (ColumnType.tagOf(func.getType())) {
            case ColumnType.BYTE:
            case ColumnType.SHORT:
            case ColumnType.INT:
            case ColumnType.LONG:
            case ColumnType.FLOAT:
            case ColumnType.DOUBLE:
                val = func.getDouble(null);
                break;
            case ColumnType.STRING:
            case ColumnType.SYMBOL:
            case ColumnType.VARCHAR:
            case ColumnType.NULL:
                CharSequence tsValue = func.getStrA(null);
                val = (tsValue != null) ? tryParseDouble(tsValue, argPositions.getQuick(i)) : Double.NaN;
                break;
            default:
                throw SqlException.inconvertibleTypes(
                        argPositions.getQuick(i),
                        func.getType(),
                        ColumnType.nameOf(func.getType()),
                        ColumnType.DOUBLE,
                        ColumnType.nameOf(ColumnType.DOUBLE)
                );
        }
        return val;
    }

    private static class InDoubleConstFunction extends NegatableBooleanFunction implements UnaryFunction {
        private final Function func;
        private final boolean hasNull;
        private final DoubleList inList;

        public InDoubleConstFunction(Function func, DoubleList doubleList, boolean hasNull) {
            this.func = func;
            this.inList = doubleList;
            this.hasNull = hasNull;
        }

        @Override
        public Function getArg() {
            return func;
        }

        @Override
        public boolean getBool(Record rec) {
            return negated != isIn(inList, hasNull, func.getDouble(rec));
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(func);
            if (negated) {
                sink.val(" not");
            }
            sink.val(" in ").val(inList);
        }
    }

    private static class InDoubleRuntimeConstFunction extends NegatableBooleanFunction implements MultiArgFunction {
        private final DoubleList inList;
        private final Function keyFunction;
        private final IntList valueFunctionPositions;
        private final ObjList<Function> valueFunctions;
        private boolean hasNull;

        public InDoubleRuntimeConstFunction(Function keyFunction, ObjList<Function> valueFunctions, IntList valueFunctionPositions) {
            this.keyFunction = keyFunction;
            // value functions also contain key function at 0 index.
            this.valueFunctions = valueFunctions;
            this.valueFunctionPositions = valueFunctionPositions;
            this.inList = new DoubleList(valueFunctions.size() - 1);
        }

        @Override
        public ObjList<Function> args() {
            return valueFunctions;
        }

        @Override
        public boolean getBool(Record rec) {
            return negated != isIn(inList, hasNull, keyFunction.getDouble(rec));
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            MultiArgFunction.super.init(symbolTableSource, executionContext);
            inList.clear();
            hasNull = parseToDouble(valueFunctions, valueFunctionPositions, inList);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(keyFunction);
            if (negated) {
                sink.val(" not");
            }
            sink.val(" in ").val(inList);
        }
    }

    private static class InDoubleVarFunction extends NegatableBooleanFunction implements MultiArgFunction {
        private final ObjList<Function> args;

        public InDoubleVarFunction(ObjList<Function> args) {
            this.args = args;
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public boolean getBool(Record rec) {
            double argVal = args.getQuick(0).getDouble(rec);

            for (int i = 1, n = args.size(); i < n; i++) {
                Function func = args.getQuick(i);
                double val = Double.NaN;
                switch (ColumnType.tagOf(func.getType())) {
                    case ColumnType.BYTE:
                    case ColumnType.SHORT:
                    case ColumnType.INT:
                    case ColumnType.LONG:
                    case ColumnType.FLOAT:
                    case ColumnType.DOUBLE:
                        val = func.getDouble(rec);
                        break;
                    case ColumnType.STRING:
                    case ColumnType.SYMBOL:
                    case ColumnType.VARCHAR:
                        val = Numbers.parseDoubleQuiet(func.getStrA(rec));
                        break;
                }
                if (Numbers.equals(val, argVal)) {
                    return !negated;
                }
            }
            return negated;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(args.getQuick(0));
            if (negated) {
                sink.val(" not");
            }
            sink.val(" in ");
            sink.val(args, 1);
        }
    }
}
