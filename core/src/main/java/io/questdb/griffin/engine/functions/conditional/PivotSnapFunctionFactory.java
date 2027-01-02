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

package io.questdb.griffin.engine.functions.conditional;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.DoubleFunction;
import io.questdb.griffin.engine.functions.FloatFunction;
import io.questdb.griffin.engine.functions.MultiArgFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.FiberLocal;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The FOR key of a PIVOT over a FLOAT or DOUBLE key, read as the first IN value that = finds equal to it, or as itself
 * where it equals none: {@code __pivot_snap(key, value, ...)} compares the key with each IN value as a DOUBLE, as =
 * compares them, and a key equal to one reads as the IN value at the key's type. The cell of an IN value then reads the
 * rows of all the keys equal to it as one group, see {@link DoubleKeyIndex}.
 * <p>
 * An IN value equal to an earlier one never matches a key first, so it stays out. = is not transitive, so a key can
 * equal two IN values that = tells apart, and the snap would leave the rows of the key out of the cell of the second:
 * the snap rejects such IN values. It indexes constant IN values when it is built and IN values that are constant
 * within an execution when it initialises, so either fails with the same error.
 */
public class PivotSnapFunctionFactory implements FunctionFactory {
    private static final FiberLocal<DoubleKeyIndex> tlIndex = new FiberLocal<>(DoubleKeyIndex::new);

    /**
     * Populates {@code index} with the IN values in {@code args} starting at index 1, checking for values that are too
     * close to distinguish at the key's precision.
     */
    public static void populateIndex(DoubleKeyIndex index, ObjList<Function> args, IntList positions, boolean isFloat) throws SqlException {
        index.clear();
        for (int i = 1, n = args.size(); i < n; i++) {
            final double value = args.getQuick(i).getDouble(null);
            if (Numbers.isNull(value) || index.indexOf(value) > -1) {
                continue;
            }
            final int indistinct = index.indexOfIndistinct(value, isFloat);
            if (indistinct > -1) {
                throw SqlException.$(positions.getQuick(i), "PIVOT IN values ").put(index.getKey(indistinct)).put(" and ").put(value)
                        .put(" are too close to tell apart");
            }
            index.add(value);
        }
    }

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        if (args == null || args.size() < 2) {
            throw SqlException.$(position, "__pivot_snap expects a key and IN values");
        }
        final int keyType = ColumnType.tagOf(args.getQuick(0).getDataType());
        if (keyType != ColumnType.DOUBLE && keyType != ColumnType.FLOAT) {
            throw SqlException.$(argPositions.getQuick(0), "FLOAT or DOUBLE key expected");
        }
        boolean isConstant = true;
        for (int i = 1, n = args.size(); i < n; i++) {
            final BoundExpression value = args.getQuick(i);
            final int valueType = ColumnType.tagOf(value.getDataType());
            if (valueType != ColumnType.DOUBLE && valueType != ColumnType.FLOAT) {
                throw SqlException.$(argPositions.getQuick(i), "FLOAT or DOUBLE IN value expected");
            }
            if (!value.isConstantOrRuntimeConstant()) {
                throw SqlException.$(argPositions.getQuick(i), "constant expected");
            }
            isConstant &= value.isConstant();
        }
        if (isConstant) {
            final boolean isFloat = keyType == ColumnType.FLOAT;
            final DoubleKeyIndex index = tlIndex.get();
            index.clear();
            for (int i = 1, n = args.size(); i < n; i++) {
                final ConstantExpression c = (ConstantExpression) args.getQuick(i);
                final double value = c.getDouble();
                if (Numbers.isNull(value) || index.indexOf(value) > -1) {
                    continue;
                }
                final int indistinct = index.indexOfIndistinct(value, isFloat);
                if (indistinct > -1) {
                    throw SqlException.$(argPositions.getQuick(i), "PIVOT IN values ").put(index.getKey(indistinct)).put(" and ").put(value)
                            .put(" are too close to tell apart");
                }
                index.add(value);
            }
        }
        return null;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return argTypes.size() == 0 ? ColumnType.UNDEFINED : argTypes.getQuick(0);
    }

    @Override
    public String getSignature() {
        return "__pivot_snap(V)";
    }

    @Override
    public int resolveResultType(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        if (args == null || args.size() < 2) {
            throw SqlException.$(position, "__pivot_snap expects a key and IN values");
        }
        final int keyType = args.getQuick(0).getDataType();
        final int keyTag = ColumnType.tagOf(keyType);
        if (keyTag != ColumnType.DOUBLE && keyTag != ColumnType.FLOAT) {
            throw SqlException.$(argPositions.getQuick(0), "FLOAT or DOUBLE key expected");
        }
        return keyType;
    }

    @Override
    public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration,
                                SqlExecutionContext sqlExecutionContext) throws SqlException {
        if (args == null || args.size() < 2) {
            throw SqlException.$(position, "__pivot_snap expects a key and IN values");
        }
        final int keyType = ColumnType.tagOf(args.getQuick(0).getType());
        if (keyType != ColumnType.DOUBLE && keyType != ColumnType.FLOAT) {
            throw SqlException.$(argPositions.getQuick(0), "FLOAT or DOUBLE key expected");
        }
        boolean isConstant = true;
        for (int i = 1, n = args.size(); i < n; i++) {
            final Function value = args.getQuick(i);
            final int valueType = ColumnType.tagOf(value.getType());
            if (valueType != ColumnType.DOUBLE && valueType != ColumnType.FLOAT) {
                throw SqlException.$(argPositions.getQuick(i), "FLOAT or DOUBLE IN value expected");
            }
            if (!value.isConstant() && !value.isRuntimeConstant()) {
                throw SqlException.$(argPositions.getQuick(i), "constant expected");
            }
            isConstant &= value.isConstant();
        }
        final InValues inValues = new InValues(new ObjList<>(args), new IntList(argPositions), keyType == ColumnType.FLOAT);
        final Function snap = keyType == ColumnType.FLOAT ? new FloatSnapFunction(inValues) : new DoubleSnapFunction(inValues);
        if (isConstant) {
            inValues.index();
            inValues.isRuntimeIndex = false;
        }
        return snap;
    }

    /**
     * The key and IN values of a snap, and the index of the IN values that a key can match.
     */
    private static final class InValues {
        private final ObjList<Function> args;
        private final DoubleKeyIndex index = new DoubleKeyIndex();
        private final boolean isFloat;
        private final IntList positions;
        // whether an IN value is constant only within an execution, so the snap indexes the IN values on init()
        private boolean isRuntimeIndex = true;

        private InValues(ObjList<Function> args, IntList positions, boolean isFloat) {
            this.args = args;
            this.positions = positions;
            this.isFloat = isFloat;
        }

        private void index() throws SqlException {
            populateIndex(index, args, positions, isFloat);
        }

        private void init(MultiArgFunction snap, SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            Function.init(snap.args(), symbolTableSource, executionContext, null);
            if (isRuntimeIndex) {
                index();
            }
        }

        private double snap(double key) {
            final int matched = index.indexOf(key);
            return matched > -1 ? index.getKey(matched) : key;
        }
    }

    private static final class DoubleSnapFunction extends DoubleFunction implements MultiArgFunction {
        private final InValues inValues;

        private DoubleSnapFunction(InValues inValues) {
            this.inValues = inValues;
        }

        @Override
        public ObjList<Function> args() {
            return inValues.args;
        }

        @Override
        public double getDouble(Record rec) {
            return inValues.snap(inValues.args.getQuick(0).getDouble(rec));
        }

        @Override
        public String getName() {
            return "__pivot_snap";
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            inValues.init(this, symbolTableSource, executionContext);
        }

    }

    private static final class FloatSnapFunction extends FloatFunction implements MultiArgFunction {
        private final InValues inValues;

        private FloatSnapFunction(InValues inValues) {
            this.inValues = inValues;
        }

        @Override
        public ObjList<Function> args() {
            return inValues.args;
        }

        @Override
        public float getFloat(Record rec) {
            return (float) inValues.snap(inValues.args.getQuick(0).getFloat(rec));
        }

        @Override
        public String getName() {
            return "__pivot_snap";
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            inValues.init(this, symbolTableSource, executionContext);
        }

    }
}
