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
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.constants.StringArrayConstant;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

public class CurrentSchemasFunctionFactory implements FunctionFactory {

    @Override
    public Constness getConstness() {
        return Constness.CONSTANT;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.ARRAY_STRING;
    }

    @Override
    public String getSignature() {
        return "current_schemas(T)";
    }

    @Override
    public boolean isArgumentIgnoring() {
        return true;
    }

    @Override
    public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
        Misc.freeObjList(args);
        return CurrentSchemaFunction.INSTANCE;
    }

    private static class CurrentSchemaFunction extends StringArrayConstant {
        private static final CurrentSchemaFunction INSTANCE = new CurrentSchemaFunction();

        @Override
        public CharSequence item(int index) {
            return Constants.PUBLIC_SCHEMA;
        }

        @Override
        public int size() {
            return 1;
        }

        @Override
        public CharSequence text() {
            return "{public}";
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("current_schemas()");
        }
    }
}
