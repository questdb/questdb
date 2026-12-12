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

package io.questdb.griffin.engine.functions.table;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.griffin.engine.table.ShowColumnsRecordCursorFactory;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

public class TableColumnsFunctionFactory implements FunctionFactory {

    @Override
    public int getExecutionRequirements() {
        // resolves the table against the caller or its enclosing view, see SqlExecutionRequirements
        return SqlExecutionRequirements.DISCLOSES_OBJECTS;
    }

    @Override
    public String getSignature() {
        return "table_columns(s)";
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.CURSOR;
    }

    @Override
    public boolean isTableNameFunction() {
        return true;
    }

    @Override
    public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) throws SqlException {
        final CharSequence tableName = SqlUtil.getTableName(args.getQuick(0), argPositions.getQuick(0));
        final SqlExecutionContext.TableFunctionView view = sqlExecutionContext.getTableFunctionView();
        final TableToken token = sqlExecutionContext.getCairoEngine().getTableTokenIfExists(tableName);
        // Outside a view, or when the view's definition does not name the table, an invisible table
        // fails like a missing one.
        if (token == null || !sqlExecutionContext.isTableFunctionVisibleAtCompile(token, view)) {
            throw SqlException.$(argPositions.getQuick(0), "table does not exist [table=").put(tableName).put(']');
        }
        final Function result = new CursorFunction(new ShowColumnsRecordCursorFactory(token, argPositions.get(0), view));
        Misc.free(args.getQuick(0));
        return result;
    }
}
