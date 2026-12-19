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

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.BindVariableExpression;

/**
 * A bind variable an expression reads when it opens: a named variable ({@code :name}) or an indexed one ({@code $n}).
 */
final class BindParameter {
    // -1 for a named variable
    private final int index;
    private final String name;
    private final int position;

    private BindParameter(String name, int index, int position) {
        this.name = name;
        this.index = index;
        this.position = position;
    }

    static BindParameter of(BindVariableExpression variable) throws SqlException {
        final String name = variable.getName().toString();
        final int position = variable.getPosition();
        return new BindParameter(name, name.charAt(0) == ':' ? -1 : FunctionResolver.bindVariableIndex(position, name), position);
    }

    /** The function bound to the variable for the execution that opens, initialized; it reads no record. */
    Function open(SymbolTableSource input, SqlExecutionContext context) throws SqlException {
        final Function parameter = index < 0 ? context.getBindVariableService().getFunction(name) : context.getBindVariableService().getFunction(index);
        if (parameter == null) {
            if (index < 0) {
                throw SqlException.position(0).put("undefined bind variable: ").put(name);
            }
            throw SqlException.position(position).put("undefined bind variable: ").put(index);
        }
        parameter.init(input, context);
        return parameter;
    }
}
