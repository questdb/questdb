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
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.MembershipFunctionFactory;
import io.questdb.griffin.engine.functions.MultiArgFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.FiberLocal;
import io.questdb.std.IntList;
import io.questdb.std.LongLongHashSet;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import io.questdb.std.Uuid;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

public final class InUuidFunctionFactory implements MembershipFunctionFactory {
    private static final FiberLocal<Uuid> PARSED = new FiberLocal<>(Uuid::new);

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        final int n = args.size();
        int constCount = 0;
        for (int i = 1; i < n; i++) {
            final BoundExpression arg = args.getQuick(i);
            final int type = arg.getDataType();
            switch (type) {
                case ColumnType.NULL:
                case ColumnType.VARCHAR:
                case ColumnType.STRING:
                case ColumnType.SYMBOL:
                case ColumnType.UUID:
                case ColumnType.UNDEFINED:
                    break;
                default:
                    throw SqlException.position(argPositions.getQuick(i)).put("cannot compare UUID with type ").put(ColumnType.nameOf(type));
            }
            if (arg instanceof ConstantExpression) {
                constCount++;
            }
            if (!arg.isConstantOrRuntimeConstant()) {
                throw SqlException.$(argPositions.getQuick(i), "constant or bind variable expected");
            }
        }
        if (constCount == n - 1) {
            for (int i = 1; i < n; i++) {
                final ConstantExpression constant = (ConstantExpression) args.getQuick(i);
                final int argPosition = argPositions.getQuick(i);
                switch (ColumnType.tagOf(constant.getDataType())) {
                    case ColumnType.VARCHAR -> {
                        final Utf8Sequence value = constant.getVarcharValue();
                        if (value != null) {
                            try {
                                Uuid.checkDashesAndLength(value);
                                Uuid.parseLo(value, 0);
                                Uuid.parseHi(value, 0);
                            } catch (NumericException e) {
                                throw SqlException.$(argPosition, "invalid UUID value [").put(value).put(']');
                            }
                        }
                    }
                    case ColumnType.STRING, ColumnType.SYMBOL -> {
                        final CharSequence value = constant.getText();
                        if (value != null) {
                            try {
                                Uuid.checkDashesAndLength(value);
                                Uuid.parseLo(value);
                                Uuid.parseHi(value);
                            } catch (NumericException e) {
                                throw SqlException.$(argPosition, "invalid UUID value [").put(value).put(']');
                            }
                        }
                    }
                    case ColumnType.UUID -> {
                        if (constant.getLong128Hi() == Numbers.LONG_NULL && constant.getLong128Lo() == Numbers.LONG_NULL) {
                            throw SqlException.$(argPosition, "NULL is not allowed in IN list");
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
        return ColumnType.UUID;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.BOOLEAN;
    }

    @Override
    public String getSignature() {
        return "in(Zv)";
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
        int n = args.size();

        int constCount = 0;
        for (int i = 1; i < n; i++) {
            Function func = args.getQuick(i);
            switch (func.getType()) {
                case ColumnType.NULL:
                case ColumnType.VARCHAR:
                case ColumnType.STRING:
                case ColumnType.SYMBOL:
                case ColumnType.UUID:
                case ColumnType.UNDEFINED: // bind variable
                    break;
                default:
                    throw SqlException.position(argPositions.getQuick(i)).put("cannot compare UUID with type ").put(ColumnType.nameOf(func.getType()));
            }

            if (func.isConstant()) {
                constCount++;
            }

            if (!func.isRuntimeConstant() && !func.isConstant()) {
                throw SqlException.$(argPositions.getQuick(i), "constant or bind variable expected");
            }
        }

        if (constCount == argCount) {
            LongLongHashSet set = makeUUIDHashSet(argCount);
            for (int i = 1; i < n; i++) {
                addUUIDToSet(args.getQuick(i), argPositions.getQuick(i), set);
            }

            // eliminate outright constant expressions
            Function keyFunc = args.getQuick(0);
            if (keyFunc.isConstant()) {
                long lo = keyFunc.getLong128Lo(null);
                long hi = keyFunc.getLong128Hi(null);
                Misc.freeObjList(args);
                return BooleanConstant.of(Uuid.isNull(lo, hi) ? set.hasNull() : set.contains(lo, hi));
            }
            for (int i = 1; i < n; i++) {
                Misc.free(args.getQuick(i));
            }
            return new InUUIDConstFunction(keyFunc, set);
        }

        final IntList positions = new IntList();
        positions.addAll(argPositions);
        return new InUUIDRuntimeConstFunction(args.getQuick(0), new ObjList<>(args), positions, makeUUIDHashSet(argCount));
    }

    public static void addUUIDToSet(Function func, int argPosition, LongLongHashSet set) throws SqlException {
        final Uuid parsed = PARSED.get();
        parseElement(func, argPosition, parsed);
        if (Uuid.isNull(parsed.getLo(), parsed.getHi())) {
            set.addNull();
        } else {
            set.add(parsed.getLo(), parsed.getHi());
        }
    }

    public static @NotNull LongLongHashSet makeUUIDHashSet(int argCount) {
        return new LongLongHashSet(argCount, 0.6, Numbers.LONG_NULL, LongLongHashSet.UUID_STRATEGY);
    }

    /**
     * Reads an element of the list into {@code parsed}. A NULL of the type UUID is not allowed, unlike one of any other
     * type.
     */
    public static void parseElement(Function func, int argPosition, Uuid parsed) throws SqlException {
        switch (ColumnType.tagOf(func.getType())) {
            case ColumnType.VARCHAR:
                final Utf8Sequence utf8 = func.getVarcharA(null);
                if (utf8 == null) {
                    parsed.ofNull();
                } else {
                    try {
                        parsed.of(utf8);
                    } catch (NumericException e) {
                        throw SqlException.$(argPosition, "invalid UUID value [").put(utf8).put(']');
                    }
                }
                break;
            case ColumnType.NULL:
            case ColumnType.STRING:
            case ColumnType.SYMBOL:
                final CharSequence text = func.getStrA(null);
                if (text == null) {
                    parsed.ofNull();
                } else {
                    try {
                        parsed.of(text);
                    } catch (NumericException e) {
                        throw SqlException.$(argPosition, "invalid UUID value [").put(text).put(']');
                    }
                }
                break;
            case ColumnType.UUID:
                final long lo = func.getLong128Lo(null);
                final long hi = func.getLong128Hi(null);
                if (hi == Numbers.LONG_NULL && lo == Numbers.LONG_NULL) {
                    throw SqlException.$(argPosition, "NULL is not allowed in IN list");
                }
                parsed.of(lo, hi);
                break;
            default:
                throw SqlException.inconvertibleTypes(
                        argPosition,
                        func.getType(),
                        ColumnType.nameOf(func.getType()),
                        ColumnType.UUID,
                        ColumnType.nameOf(ColumnType.UUID)
                );
        }
    }

    private static class InUUIDConstFunction extends BooleanFunction implements UnaryFunction {
        private final Function arg;
        private final LongLongHashSet set;

        public InUUIDConstFunction(Function arg, LongLongHashSet set) {
            this.arg = arg;
            this.set = set;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public boolean getBool(Record rec) {
            long lo = arg.getLong128Lo(rec);
            long hi = arg.getLong128Hi(rec);
            if (Uuid.isNull(lo, hi)) {
                return set.hasNull();
            }
            return set.contains(lo, hi);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(arg).val(" in ").val(set);
        }
    }

    private static class InUUIDRuntimeConstFunction extends BooleanFunction implements MultiArgFunction {
        private final Function keyFunc;
        private final LongLongHashSet set;
        private final IntList valueFunctionPositions;
        private final ObjList<Function> valueFunctions;

        public InUUIDRuntimeConstFunction(
                Function keyFunc,
                ObjList<Function> valueFunctions,
                IntList valueFunctionPositions,
                LongLongHashSet set
        ) {
            this.keyFunc = keyFunc;
            this.valueFunctions = valueFunctions;
            this.valueFunctionPositions = valueFunctionPositions;
            this.set = set;
        }

        @Override
        public ObjList<Function> args() {
            return valueFunctions;
        }

        @Override
        public boolean getBool(Record rec) {
            long lo = keyFunc.getLong128Lo(rec);
            long hi = keyFunc.getLong128Hi(rec);
            if (Uuid.isNull(lo, hi)) {
                return set.hasNull();
            }
            return set.contains(lo, hi);
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            MultiArgFunction.super.init(symbolTableSource, executionContext);
            set.clear();
            for (int i = 1, n = valueFunctions.size(); i < n; i++) {
                addUUIDToSet(valueFunctions.getQuick(i), valueFunctionPositions.getQuick(i), set);
            }
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(keyFunc).val(" in ").val(set);
        }
    }
}
