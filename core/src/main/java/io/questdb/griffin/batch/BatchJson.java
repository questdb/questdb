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

package io.questdb.griffin.batch;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.json.JsonExtractEvaluator;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Misc;
import io.questdb.std.str.Utf8Sequence;

/** json_extract(): its path, a constant or a bind variable, binds when the expression opens, as the function's does. */
final class BatchJson implements BatchKernel.State {
    private final TextKernel json;
    private final TextKernel path;
    private final int type;
    private JsonExtractEvaluator evaluator;

    private BatchJson(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        json = owner.text(call.argumentAt(0), input);
        path = owner.text(call.argumentAt(1), input);
        type = call.getDataType();
        owner.register(this);
    }

    static FixedWidthKernel number(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final BatchJson extraction = new BatchJson(call, input, owner);
        return switch (ColumnType.tagOf(extraction.type)) {
            case ColumnType.BOOLEAN -> row -> extraction.evaluator.readBool(extraction.json.varchar(row, false)) ? 1 : 0;
            case ColumnType.DATE -> row -> extraction.evaluator.readDate(extraction.json.varchar(row, false));
            case ColumnType.DOUBLE -> row -> Double.doubleToRawLongBits(extraction.evaluator.readDouble(extraction.json.varchar(row, false)));
            case ColumnType.FLOAT -> row -> Float.floatToRawIntBits((float) extraction.evaluator.readDouble(extraction.json.varchar(row, false)));
            case ColumnType.IPv4 -> row -> extraction.evaluator.readIPv4(extraction.json.varchar(row, false));
            case ColumnType.INT -> row -> extraction.evaluator.readInt(extraction.json.varchar(row, false));
            case ColumnType.LONG -> row -> extraction.evaluator.readLong(extraction.json.varchar(row, false));
            case ColumnType.SHORT -> row -> extraction.evaluator.readShort(extraction.json.varchar(row, false));
            case ColumnType.TIMESTAMP -> row -> extraction.evaluator.readTimestamp(extraction.json.varchar(row, false));
            default -> throw new AssertionError(extraction.type);
        };
    }

    static TextKernel text(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final BatchJson extraction = new BatchJson(call, input, owner);
        return new Utf8Result() {
            @Override
            public Utf8Sequence varchar(int row, boolean secondary) {
                return extraction.evaluator.readVarchar(extraction.json.varchar(row, secondary), secondary);
            }
        };
    }

    @Override
    public void cursorClosed() {
        evaluator = Misc.free(evaluator);
    }

    @Override
    public void open(SymbolTableSource input, SqlExecutionContext context) {
        if (evaluator == null) {
            evaluator = new JsonExtractEvaluator(type, context.getCairoEngine().getConfiguration().getStrFunctionMaxBufferLength());
        }
        evaluator.bindPath(path.varchar(0, false), context);
    }
}
