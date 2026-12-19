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
import io.questdb.cairo.CairoError;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.engine.functions.RecordFreeFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

public class SimulateCrashFunctionFactory implements RecordFreeFunctionFactory {

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) {
        return configuration.isDevModeEnabled() ? null : bindContext.nextConstant().ofBoolean(false, position);
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.BOOLEAN;
    }

    @Override
    public Constness getConstness() {
        return Constness.ROW;
    }

    @Override
    public boolean isNonDeterministic() {
        return true;
    }

    @Override
    public String getSignature() {
        return "simulate_crash(a)";
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) {
        if (configuration.isDevModeEnabled()) {
            final char crashType = args.getQuick(0).getChar(null);
            final Function result = switch (crashType) {
                case 'C' -> SimulateCrashFunction.INSTANCE;
                case 'M' -> OutOfMemoryFunction.INSTANCE;
                case 'E' -> CairoErrorFunction.INSTANCE;
                case '0' -> new CairoExceptionFunction(0, false);
                case '1' -> new CairoExceptionFunction(1, false);
                case '2' -> new CairoExceptionFunction(2, false);
                case 'P' -> new CairoExceptionFunction(1100, false);
                case 'A' -> new CairoExceptionFunction(0, true);
                default -> throw new UnsupportedOperationException("Unsupported crash type: " + crashType);
            };
            Misc.freeObjList(args);
            return result;
        }
        Misc.freeObjList(args);
        return BooleanConstant.FALSE;
    }

    private static class CairoErrorFunction extends BooleanFunction implements RecordFreeFunctionFactory.Bool {
        private static final CairoErrorFunction INSTANCE = new CairoErrorFunction();

        @Override
        public boolean getBool(Record rec) {
            return getBool();
        }

        @Override
        public boolean getBool() {
            throw new CairoError("simulated cairo error");
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            executionContext.getSecurityContext().authorizeSystemAdmin();
            super.init(symbolTableSource, executionContext);
        }

        @Override
        public boolean isNonDeterministic() {
            return true;
        }

        @Override
        public boolean isThreadSafe() {
            return true;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("simulate_crash(jvm)");
        }
    }

    private static class CairoExceptionFunction extends BooleanFunction implements RecordFreeFunctionFactory.Bool {
        private final boolean authorizationException;
        private final int numOfRecordsBeforeException;
        private int current;

        public CairoExceptionFunction(int numOfRecordsBeforeException, boolean authorizationException) {
            this.authorizationException = authorizationException;
            this.numOfRecordsBeforeException = numOfRecordsBeforeException;
        }

        @Override
        public boolean getBool(Record rec) {
            return getBool();
        }

        @Override
        public boolean getBool() {
            if (current < numOfRecordsBeforeException) {
                return current++ % 2 == 0;
            }
            if (authorizationException) {
                throw CairoException.authorization().put("simulated authorization exception");
            }
            throw CairoException.critical(1).position(222).put("simulated cairo exception");
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            executionContext.getSecurityContext().authorizeSystemAdmin();
            super.init(symbolTableSource, executionContext);
            current = 0;
        }

        @Override
        public boolean isNonDeterministic() {
            return true;
        }

        @Override
        public boolean isThreadSafe() {
            return numOfRecordsBeforeException == 0;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("simulate_crash(cairoException)");
        }
    }

    private static class OutOfMemoryFunction extends BooleanFunction implements RecordFreeFunctionFactory.Bool {
        private static final OutOfMemoryFunction INSTANCE = new OutOfMemoryFunction();

        @Override
        public boolean getBool(Record rec) {
            return getBool();
        }

        @Override
        public boolean getBool() {
            throw new OutOfMemoryError("simulated OOM");
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            executionContext.getSecurityContext().authorizeSystemAdmin();
            super.init(symbolTableSource, executionContext);
        }

        @Override
        public boolean isNonDeterministic() {
            return true;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("simulate_crash(oom)");
        }
    }

    private static class SimulateCrashFunction extends BooleanFunction implements RecordFreeFunctionFactory.Bool {
        private static final SimulateCrashFunction INSTANCE = new SimulateCrashFunction();

        @Override
        public boolean getBool(Record rec) {
            return getBool();
        }

        @Override
        public boolean getBool() {
            Unsafe.getLong(0L);
            return true;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            executionContext.getSecurityContext().authorizeSystemAdmin();
            super.init(symbolTableSource, executionContext);
        }

        @Override
        public boolean isNonDeterministic() {
            return true;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("simulate_crash(crash)");
        }
    }
}
