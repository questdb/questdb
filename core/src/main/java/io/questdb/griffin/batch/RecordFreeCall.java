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
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.RecordFreeFunctionFactory;
import io.questdb.griffin.engine.functions.table.WaitWalFunction;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Chars;
import io.questdb.std.Misc;

/**
 * The call of a {@link RecordFreeFunctionFactory} function, which computes its value, a number or a text, without a
 * record: the compile instantiates the call's own function as it completes, see {@link #prepare}.
 */
final class RecordFreeCall implements BatchKernel.Preparable, BatchKernel.State {
    private FunctionExpression call;
    private Function function;
    private FixedWidthKernel number;
    private RecordFreeFunctionFactory.Text text;

    RecordFreeCall(FunctionExpression call) {
        this.call = call;
    }

    @Override
    public void close() {
        function = Misc.free(function);
    }

    @Override
    public void cursorClosed() {
        function.cursorClosed();
    }

    @Override
    public void toTop() {
        function.toTop();
    }

    long get(int row) {
        return number.get(row);
    }

    @Override
    public void open(SymbolTableSource source, SqlExecutionContext context) throws SqlException {
        function.init(source, context);
    }

    @Override
    public void prepare(BatchExpressionCompiler compiler) throws SqlException {
        final FunctionInstantiator instantiator = compiler.getInstantiator();
        final OutputSchema input = compiler.getInput();
        final RecordMetadata metadata = compiler.getMetadata();
        final SqlExecutionContext context = compiler.getExecutionContext();
        final Function operation = instantiator.instantiateWithArguments(call, input, metadata, context, null,
                child -> BatchExpression.recordArgument(child, input, metadata, instantiator, context, null));
        function = operation;
        if (operation instanceof WaitWalFunction wait && compiler.hasSavedWaits()) {
            instantiator.bindWalWait(call, wait);
        }
        if (operation.isConstant()) {
            if (call.getDataType() == ColumnType.STRING) {
                final String result = Chars.toString(operation.getStrA(null));
                text = secondary -> result;
            } else {
                number = new BatchOperands.Constant(FixedBits.read(operation, null, call.getDataType()));
            }
        } else if (call.getDataType() == ColumnType.STRING) {
            text = (RecordFreeFunctionFactory.Text) operation;
        } else if (call.getDataType() == ColumnType.BOOLEAN) {
            final var action = (RecordFreeFunctionFactory.Bool) operation;
            number = row -> action.getBool() ? 1 : 0;
        } else {
            final var action = (RecordFreeFunctionFactory.Num) operation;
            number = row -> action.getLong();
        }
        call = null;
    }

    TextKernel text() {
        return new Utf16Result() {
            @Override
            public CharSequence string(int row, boolean secondary) {
                return text.getText(secondary);
            }
        };
    }
}
