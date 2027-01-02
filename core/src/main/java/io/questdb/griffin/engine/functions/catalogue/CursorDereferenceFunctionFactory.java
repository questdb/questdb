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

package io.questdb.griffin.engine.functions.catalogue;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.IntFunction;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;

import java.util.function.IntUnaryOperator;

public class CursorDereferenceFunctionFactory implements FunctionFactory {
    /**
     * Returns {@code index}, that of the INT field {@code name} of a record whose fields have {@code types}; raises the
     * error at {@code position} for -1, a field the record does not have, or for a field of another type.
     */
    public static int checkField(int index, IntUnaryOperator types, CharSequence name, int position) throws SqlException {
        if (index == -1) {
            throw SqlException.invalidColumn(position, name);
        }
        final int type = types.applyAsInt(index);
        if (!ColumnType.isInt(type)) {
            throw SqlException.$(position, "unsupported column type: ").put(ColumnType.nameOf(type));
        }
        return index;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.INT;
    }

    @Override
    public String getSignature() {
        return ".(Rs)";
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        Function cursorFunction = args.getQuick(0);
        Function columnNameFunction = args.getQuick(1);
        final RecordMetadata metadata = cursorFunction.getMetadata();
        // name is always constant
        final CharSequence columnName = columnNameFunction.getStrA(null);
        return new IntColumnFunction(
                cursorFunction,
                columnNameFunction,
                checkField(metadata.getColumnIndexQuiet(columnName), metadata::getColumnType, columnName, argPositions.getQuick(1))
        );
    }

    private static class IntColumnFunction extends IntFunction implements BinaryFunction {
        private final int columnIndex;
        private final Function columnNameFunction;
        private final Function cursorFunction;

        public IntColumnFunction(
                Function cursorFunction,
                Function columnNameFunction,
                int columnIndex
        ) {
            super();
            this.cursorFunction = cursorFunction;
            this.columnNameFunction = columnNameFunction;
            this.columnIndex = columnIndex;
        }

        @Override
        public int getInt(Record rec) {
            return cursorFunction.extendedOps().getRecord(rec).getInt(columnIndex);
        }

        @Override
        public Function getLeft() {
            return cursorFunction;
        }

        @Override
        public String getName() {
            return ".";
        }

        @Override
        public Function getRight() {
            return columnNameFunction;
        }

        @Override
        public boolean isOperator() {
            return true;
        }
    }
}
