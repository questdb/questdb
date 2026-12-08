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
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.StrFunction;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8StringSink;

public class CurrentUserFunctionFactory implements FunctionFactory {

    private static final String SIGNATURE = "current_user()";

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.STRING;
    }

    @Override
    public String getSignature() {
        return SIGNATURE;
    }

    @Override
    public boolean isRuntimeConstant() {
        return true;
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) {
        return new CurrentUserFunction();
    }

    static class CurrentUserFunction extends StrFunction {
        private CharSequence principal;
        // init() fills the sink before execution starts. The getters only read it, so parallel
        // workers can share this instance and the query resolves the identity once.
        private final Utf8StringSink utf8Principal = new Utf8StringSink();

        @Override
        public CharSequence getStrA(Record rec) {
            return principal;
        }

        @Override
        public CharSequence getStrB(Record rec) {
            return principal;
        }

        @Override
        public Utf8Sequence getVarcharA(Record rec) {
            return principal != null ? utf8Principal : null;
        }

        @Override
        public Utf8Sequence getVarcharB(Record rec) {
            return principal != null ? utf8Principal : null;
        }

        @Override
        public int getVarcharSize(Record rec) {
            return principal != null ? utf8Principal.size() : TableUtils.NULL_LEN;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            super.init(symbolTableSource, executionContext);
            // Resolve once per cursor rather than once per row. The principal does not depend on the record,
            // which is what isRuntimeConstant() asserts and what licenses evaluating it here (see
            // Function#isRuntimeConstant); now() is the same shape. Reading it per row is not free: on the
            // enterprise dispatching proxy getPrincipal() routes to a cached delegate, so every row paid an
            // atomic load, a volatile load and a virtual call for a value that cannot change mid-traversal.
            principal = executionContext.getSecurityContext().getPrincipal();
            utf8Principal.clear();
            if (principal != null) {
                utf8Principal.put(principal);
            }
        }

        @Override
        public boolean isRuntimeConstant() {
            // The factory has always declared this; the function did not, so nothing downstream could act on
            // it -- and the value was re-read on every row.
            return true;
        }

        @Override
        public boolean isThreadSafe() {
            return true;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(SIGNATURE);
        }
    }
}
