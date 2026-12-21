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

package io.questdb.griffin.engine.functions.eq;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.NegatableBooleanFunction;
import io.questdb.griffin.engine.functions.ScalarSubQueryUtils;
import io.questdb.griffin.model.ComparedInstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.Nullable;

public class EqTimestampCursorFunctionFactory implements FunctionFactory {

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        final OutputSchema output = args.getQuick(1).getCursorOutput();
        if (output == null) {
            return null;
        }
        if (output.getColumnCount() != 1) {
            throw SqlException.$(argPositions.getQuick(1), "select must provide exactly one column");
        }
        final int arg0ColType = args.getQuick(0).getDataType();
        final int metadataType = output.getColumnType(0);
        if (ColumnType.tagOf(arg0ColType) != ColumnType.TIMESTAMP
                && !(ColumnType.tagOf(arg0ColType) == ColumnType.NULL && ColumnType.isTimestamp(metadataType))) {
            throw ScalarSubQueryUtils.unsupportedOperand(argPositions.getQuick(0), arg0ColType);
        }
        switch (ColumnType.tagOf(metadataType)) {
            case ColumnType.TIMESTAMP, ColumnType.NULL, ColumnType.STRING, ColumnType.VARCHAR -> {
                return null;
            }
            default ->
                    throw SqlException.$(argPositions.getQuick(1), "cannot compare TIMESTAMP and ").put(ColumnType.nameOf(metadataType));
        }
    }

    @Override
    public String getSignature() {
        return "=(NC)";
    }

    @Override
    public boolean isBoolean() {
        return true;
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        final RecordCursorFactory factory = args.getQuick(1).getRecordCursorFactory();

        // verify that the factory has metadata we can support:
        // 1. the factory must provide only one field
        // 2. the following data types are supported
        //    a. timestamp
        //    b. string - will be parsing this
        //    c. varchar - will be parsing this
        final RecordMetadata metadata = factory.getMetadata();
        if (metadata.getColumnCount() != 1) {
            throw SqlException.$(argPositions.getQuick(1), "select must provide exactly one column");
        }
        Function arg0 = args.getQuick(0);
        int arg0ColType = arg0.getType();
        int metadataType = metadata.getColumnType(0);
        final int arg0Type;
        if (ColumnType.tagOf(arg0ColType) == ColumnType.TIMESTAMP) {
            arg0Type = ColumnType.getTimestampType(arg0ColType);
        } else if (ColumnType.tagOf(arg0ColType) == ColumnType.NULL && ColumnType.isTimestamp(metadataType)) {
            arg0Type = ColumnType.getTimestampType(metadataType);
        } else {
            throw ScalarSubQueryUtils.unsupportedOperand(argPositions.getQuick(0), args.getQuick(0).getType());
        }
        switch (ColumnType.tagOf(metadataType)) {
            case ColumnType.TIMESTAMP:
            case ColumnType.NULL:
                int timestampType = arg0Type;
                if (ColumnType.isTimestamp(metadataType)) {
                    timestampType = ColumnType.getHigherPrecisionTimestampType(arg0Type, metadataType);
                }
                boolean leftNeedsConvert = arg0Type != timestampType;
                TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
                if (leftNeedsConvert) {
                    return new LeftConvertTimestampCursorFunc(factory, arg0, args.getQuick(1), driver, argPositions.getQuick(1), arg0Type);
                } else {
                    return new TimestampCursorFunc(factory, arg0, args.getQuick(1), driver, argPositions.getQuick(1));
                }
            case ColumnType.STRING:
                return new StrCursorFunc(factory, arg0, args.getQuick(1), ColumnType.getTimestampDriver(arg0Type), argPositions.getQuick(1));
            case ColumnType.VARCHAR:
                return new VarcharCursorFunc(factory, arg0, args.getQuick(1), ColumnType.getTimestampDriver(arg0Type), argPositions.getQuick(1));
            default:
                throw SqlException.$(argPositions.getQuick(1), "cannot compare TIMESTAMP and ").put(ColumnType.nameOf(metadataType));
        }
    }

    private static class LeftConvertTimestampCursorFunc extends TimestampCursorFunc {
        private final int leftType;

        private LeftConvertTimestampCursorFunc(RecordCursorFactory factory, Function leftFunc, Function rightFunc, TimestampDriver driver, int rightPos, int leftType) {
            super(factory, leftFunc, rightFunc, driver, rightPos);
            this.leftType = leftType;
        }

        @Override
        public boolean getBool(Record rec) {
            return negated != (driver.from(leftFunc.getTimestamp(rec), leftType) == epoch);
        }
    }

    private static class StrCursorFunc extends NegatableBooleanFunction implements BinaryFunction {
        private final TimestampDriver driver;
        private final ComparedInstant instant = new ComparedInstant();
        private final RecordCursorFactory factory;
        private final Function leftFunc;
        private final Function rightFunc;
        private final int rightPos;
        private long epoch;
        private boolean isEpochExact = true;
        private boolean stateInherited = false;
        private boolean stateShared = false;

        public StrCursorFunc(RecordCursorFactory factory, Function leftFunc, Function rightFunc, TimestampDriver driver, int rightPos) {
            this.factory = factory;
            this.leftFunc = leftFunc;
            this.rightFunc = rightFunc;
            this.rightPos = rightPos;
            this.driver = driver;
            rightFunc.markShareableWithWorkers();
        }

        @Override
        public boolean getBool(Record rec) {
            return negated != (isEpochExact && leftFunc.getTimestamp(rec) == epoch);
        }

        @Override
        public Function getLeft() {
            return leftFunc;
        }

        @Override
        public Function getRight() {
            return rightFunc;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            BinaryFunction.super.init(symbolTableSource, executionContext);
            if (stateInherited) {
                return;
            }
            this.stateShared = false;
            try (RecordCursor cursor = factory.getCursor(executionContext)) {
                if (cursor.hasNext()) {
                    final CharSequence value = cursor.getRecord().getStrA(0);
                    try {
                        instant.ofText(driver, value);
                        epoch = instant.getCeil(driver);
                        isEpochExact = epoch == instant.getFloor(driver);
                    } catch (NumericException e) {
                        throw SqlException.$(rightPos, "the cursor selected invalid timestamp value: ").put(value);
                    }
                    ScalarSubQueryUtils.assertNoMoreRows(cursor, rightPos);
                } else {
                    epoch = Numbers.LONG_NULL;
                    isEpochExact = true;
                }
            }
        }

        @Override
        public boolean isThreadSafe() {
            return leftFunc.isThreadSafe();
        }

        @Override
        public void offerStateTo(Function that) {
            if (that instanceof StrCursorFunc thatF) {
                thatF.epoch = epoch;
                thatF.isEpochExact = isEpochExact;
                thatF.stateInherited = this.stateShared = true;
            }
            BinaryFunction.super.offerStateTo(that);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(leftFunc);
            if (negated) {
                sink.val('!');
            }
            sink.val('=').val(rightFunc);
            if (stateShared) {
                sink.val(" [state-shared]");
            }
        }
    }

    private static class TimestampCursorFunc extends NegatableBooleanFunction implements BinaryFunction {
        protected final TimestampDriver driver;
        protected final Function leftFunc;
        private final RecordCursorFactory factory;
        private final Function rightFunc;
        private final int rightPos;
        protected long epoch;
        private boolean stateInherited = false;
        private boolean stateShared = false;

        public TimestampCursorFunc(RecordCursorFactory factory, Function leftFunc, Function rightFunc, TimestampDriver driver, int rightPos) {
            this.factory = factory;
            this.leftFunc = leftFunc;
            this.rightFunc = rightFunc;
            this.rightPos = rightPos;
            this.driver = driver;
            rightFunc.markShareableWithWorkers();
        }

        @Override
        public boolean getBool(Record rec) {
            return negated != (leftFunc.getTimestamp(rec) == epoch);
        }

        @Override
        public Function getLeft() {
            return leftFunc;
        }

        @Override
        public Function getRight() {
            return rightFunc;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            BinaryFunction.super.init(symbolTableSource, executionContext);
            if (stateInherited) {
                return;
            }
            this.stateShared = false;
            try (RecordCursor cursor = factory.getCursor(executionContext)) {
                if (cursor.hasNext()) {
                    epoch = driver.from(cursor.getRecord().getTimestamp(0), ColumnType.getTimestampType(factory.getMetadata().getColumnType(0)));
                    ScalarSubQueryUtils.assertNoMoreRows(cursor, rightPos);
                } else {
                    epoch = Numbers.LONG_NULL;
                }
            }
        }

        @Override
        public boolean isThreadSafe() {
            return leftFunc.isThreadSafe();
        }

        @Override
        public void offerStateTo(Function that) {
            if (that instanceof TimestampCursorFunc thatF) {
                thatF.epoch = epoch;
                thatF.stateInherited = this.stateShared = true;
            }
            BinaryFunction.super.offerStateTo(that);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(leftFunc);
            if (negated) {
                sink.val('!');
            }
            sink.val('=').val(rightFunc);
            if (stateShared) {
                sink.val(" [state-shared]");
            }
        }
    }

    private static class VarcharCursorFunc extends NegatableBooleanFunction implements BinaryFunction {
        private final TimestampDriver driver;
        private final ComparedInstant instant = new ComparedInstant();
        private final RecordCursorFactory factory;
        private final Function leftFunc;
        private final Function rightFunc;
        private final int rightPos;
        private long epoch;
        private boolean isEpochExact = true;
        private boolean stateInherited = false;
        private boolean stateShared = false;

        public VarcharCursorFunc(RecordCursorFactory factory, Function leftFunc, Function rightFunc, TimestampDriver driver, int rightPos) {
            this.factory = factory;
            this.leftFunc = leftFunc;
            this.rightFunc = rightFunc;
            this.rightPos = rightPos;
            this.driver = driver;
            rightFunc.markShareableWithWorkers();
        }

        @Override
        public boolean getBool(Record rec) {
            return negated != (isEpochExact && leftFunc.getTimestamp(rec) == epoch);
        }

        @Override
        public Function getLeft() {
            return leftFunc;
        }

        @Override
        public Function getRight() {
            return rightFunc;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            BinaryFunction.super.init(symbolTableSource, executionContext);
            if (stateInherited) {
                return;
            }
            this.stateShared = false;
            try (RecordCursor cursor = factory.getCursor(executionContext)) {
                if (cursor.hasNext()) {
                    final Utf8Sequence value = cursor.getRecord().getVarcharA(0);
                    try {
                        instant.ofText(driver, value);
                        epoch = instant.getCeil(driver);
                        isEpochExact = epoch == instant.getFloor(driver);
                    } catch (NumericException e) {
                        throw SqlException.$(rightPos, "the cursor selected invalid timestamp value: ").put(value);
                    }
                    ScalarSubQueryUtils.assertNoMoreRows(cursor, rightPos);
                } else {
                    epoch = Numbers.LONG_NULL;
                    isEpochExact = true;
                }
            }
        }

        @Override
        public boolean isThreadSafe() {
            return leftFunc.isThreadSafe();
        }

        @Override
        public void offerStateTo(Function that) {
            if (that instanceof VarcharCursorFunc thatF) {
                thatF.epoch = epoch;
                thatF.isEpochExact = isEpochExact;
                thatF.stateInherited = this.stateShared = true;
            }
            BinaryFunction.super.offerStateTo(that);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(leftFunc);
            if (negated) {
                sink.val('!');
            }
            sink.val('=').val(rightFunc);
            if (stateShared) {
                sink.val(" [state-shared]");
            }
        }
    }
}
