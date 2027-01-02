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

package io.questdb.griffin.engine.functions.lt;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.OrderingFunctionFactory;
import io.questdb.griffin.engine.functions.ScalarSubQueryUtils;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;

public class GtTimestampCursorFunctionFactory implements OrderingFunctionFactory {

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
        if (ColumnType.tagOf(arg0ColType) != ColumnType.TIMESTAMP) {
            throw ScalarSubQueryUtils.unsupportedOperand(argPositions.getQuick(0), arg0ColType);
        }
        final int metadataType = output.getColumnType(0);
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
        return ">(NC)";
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
        if (ColumnType.tagOf(arg0ColType) != ColumnType.TIMESTAMP) {
            throw ScalarSubQueryUtils.unsupportedOperand(argPositions.getQuick(0), arg0ColType);
        }
        int arg0Type = ColumnType.getTimestampType(arg0ColType);
        int metadataType = metadata.getColumnType(0);
        final Function cursor = args.getQuick(1);
        final int cursorPosition = argPositions.getQuick(1);
        return switch (ColumnType.tagOf(metadataType)) {
            case ColumnType.TIMESTAMP, ColumnType.NULL -> {
                final int timestampType = ColumnType.isTimestamp(metadataType)
                        ? ColumnType.getHigherPrecisionTimestampType(arg0Type, metadataType) : arg0Type;
                final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
                yield arg0Type != timestampType ? new LeftConvertTimestampCursorFunc(factory, arg0, cursor, driver, cursorPosition, arg0Type)
                        : new TimestampCursorFunc(factory, arg0, cursor, driver, cursorPosition);
            }
            case ColumnType.STRING, ColumnType.VARCHAR ->
                    new TimestampCursorFunc(factory, arg0, cursor, ColumnType.getTimestampDriver(arg0Type), cursorPosition);
            default ->
                    throw SqlException.$(cursorPosition, "cannot compare TIMESTAMP and ").put(ColumnType.nameOf(metadataType));
        };
    }

    private static class LeftConvertTimestampCursorFunc extends TimestampCursorFunc {
        private final int leftTimestampType;

        public LeftConvertTimestampCursorFunc(RecordCursorFactory factory, Function leftFunc, Function rightFunc, TimestampDriver driver, int rightPos, int leftTimestampType) {
            super(factory, leftFunc, rightFunc, driver, rightPos);
            this.leftTimestampType = leftTimestampType;
        }

        @Override
        public boolean getBool(Record rec) {
            return isComplemented != Numbers.lessThan(epoch, driver.from(leftFunc.getTimestamp(rec), leftTimestampType), negated);
        }
    }

    private static class TimestampCursorFunc extends AbstractTimestampCursorFunction {

        public TimestampCursorFunc(RecordCursorFactory factory, Function leftFunc, Function rightFunc, TimestampDriver driver, int rightPos) {
            super(factory, leftFunc, rightFunc, driver, rightPos, false);
        }

        @Override
        public boolean getBool(Record rec) {
            return isComplemented != Numbers.lessThan(epoch, leftFunc.getTimestamp(rec), negated);
        }

        @Override
        protected String negatedOperator() {
            return " <= ";
        }

        @Override
        protected String operator() {
            return " > ";
        }
    }
}
